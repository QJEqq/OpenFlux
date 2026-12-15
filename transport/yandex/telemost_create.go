package yandex

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// telemostLink is the link a node and the apps take for a Telemost channel.
var telemostLink = regexp.MustCompile(`^https://telemost\.yandex\.ru/j/[0-9]{6,32}$`)

// How a new meeting is tried as a guest: telemostGuestChecks times,
// telemostGuestWait apart (variables so tests can shorten the wait).
var (
	telemostGuestChecks = 3
	telemostGuestWait   = 2 * time.Second
)

// CreateTelemost makes a new Telemost meeting on the operator's account and
// returns its link (https://telemost.yandex.ru/j/<digits>), ready for the
// telemost transport: what "Создать видеовстречу" on telemost.yandex.ru does.
// A panel calls it (over --node-wizard) with a pooled account's cookies, so
// that a channel gets a meeting without a person opening the site.
//
// One meeting serves one channel: the lanes of the node and of the phone all
// join it by this link, as guests. The account is needed here only, and its
// sign-in goes neither to the node nor into the channel's link.
//
// A meeting that takes no guests would be a dead carrier, so the link is tried
// the way a lane joins before it is returned. Nobody enters the meeting by
// that: a participant appears only once its socket to the media server opens.
func CreateTelemost(ctx context.Context, cookies map[string]string) (string, error) {
	return createTelemost(ctx, telemostAPIClient(carrierTransport("")), cookies)
}

// telemostAPIClient makes the calls of createTelemost. The API does not
// redirect; a captcha or a sign-in page does, and the account's cookies have
// no business there, so a redirect is an answer like any other.
func telemostAPIClient(rt http.RoundTripper) *http.Client {
	return &http.Client{
		Transport:     rt,
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func createTelemost(ctx context.Context, client *http.Client, cookies map[string]string) (string, error) {
	if len(cookies) == 0 {
		return "", errors.New("нет cookies Яндекса")
	}
	pairs := make([]string, 0, len(cookies))
	for name, value := range cookies {
		pairs = append(pairs, name+"="+value)
	}
	sort.Strings(pairs)

	owner := NewTelemostTransport(strings.Join(pairs, "; "), "", true, transport.DefaultConfig())
	owner.httpClient = client
	err := owner.connectionInfo(ctx)
	link := strings.TrimRight(owner.conferenceURL, "/")
	if link == "" {
		var status *telemostStatusError
		switch {
		case errors.As(err, &status) && status.status == http.StatusUnauthorized:
			return "", fmt.Errorf("Телемост не видит вход в аккаунт: %w", err)
		case err == nil:
			return "", errors.New("в ответе нет ссылки на встречу")
		}
		return "", err
	}
	if !telemostLink.MatchString(link) {
		return "", fmt.Errorf("встреча создана, но ссылка на неё незнакомого вида: %q", shortStr(link, 100))
	}

	for i := 0; i < telemostGuestChecks; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return "", fmt.Errorf("встреча создана, но проверка гостем прервана: %w", ctx.Err())
			case <-time.After(telemostGuestWait):
			}
		}
		guest := NewTelemostTransport("", link, false, transport.DefaultConfig())
		guest.httpClient = client
		if err = guest.connectionInfo(ctx); err == nil {
			return link, nil
		}
	}
	return "", fmt.Errorf("встреча создана, но гостя в неё не пускает: %w", err)
}
