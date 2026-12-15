package yandex

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// telemostAPI is the conferences API as far as a new meeting needs it. create
// and join answer a status and a body; the join gets its number, from 1.
type telemostAPI struct {
	t               *testing.T
	create          func() (int, string)
	join            func(n int) (int, string)
	creates, guests int
}

func (a *telemostAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || req.URL.Host != "cloud-api.yandex.ru" {
		a.t.Errorf("request to %s", req.URL)
	}
	if req.Header.Get("X-Uid") != "" {
		a.t.Error("X-Uid sent: the API takes the account from the cookies")
	}
	var status int
	var body string
	switch req.Method {
	case http.MethodPost:
		a.creates++
		if got := req.Header.Get("Cookie"); got != "Session_id=s1; sessionid2=s2" {
			a.t.Errorf("creation must carry the account's cookies, got %q", got)
		}
		if req.Header.Get("Idempotency-Key") == "" {
			a.t.Error("creation without an idempotency key")
		}
		status, body = a.create()
	case http.MethodGet:
		a.guests++
		if c := req.Header.Get("Cookie"); c != "" {
			a.t.Errorf("a guest must not carry the account's cookies, got %q", c)
		}
		if !strings.Contains(req.URL.Path, testMeeting) {
			a.t.Errorf("the guest joins another meeting: %s", req.URL.Path)
		}
		status, body = a.join(a.guests)
	default:
		a.t.Errorf("unexpected %s", req.Method)
	}
	h := make(http.Header)
	if status == http.StatusFound {
		h.Set("Location", "https://passport.example.test/auth")
	}
	return &http.Response{StatusCode: status, Header: h, Request: req, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func accountCookies() map[string]string {
	return map[string]string{"sessionid2": "s2", "Session_id": "s1"}
}

const joined = `{"room_id":"r","peer_id":"p","credentials":"c","client_configuration":{"media_server_url":"wss://media.example.test"}}`

func createdMeeting() (int, string) {
	return http.StatusCreated, `{"uri":"` + testMeeting + `",` + joined[1:]
}

func quickGuestChecks(t *testing.T) {
	old := telemostGuestWait
	telemostGuestWait = time.Millisecond
	t.Cleanup(func() { telemostGuestWait = old })
}

func TestCreateTelemostReturnsALinkGuestsCanJoin(t *testing.T) {
	quickGuestChecks(t)
	api := &telemostAPI{t: t, create: createdMeeting, join: func(n int) (int, string) {
		if n == 1 { // the meeting is not known everywhere at once
			return http.StatusNotFound, `{"error":"ConferenceNotFound"}`
		}
		return http.StatusOK, joined
	}}
	link, err := createTelemost(context.Background(), telemostAPIClient(api), accountCookies())
	if err != nil || link != testMeeting {
		t.Fatalf("got %q, %v", link, err)
	}
	if api.creates != 1 || api.guests != 2 {
		t.Fatalf("%d meetings made and %d guest checks, want 1 and 2", api.creates, api.guests)
	}
}

func TestCreateTelemostFailures(t *testing.T) {
	quickGuestChecks(t)
	for _, c := range []struct {
		name    string
		cookies map[string]string
		create  func() (int, string)
		join    func(int) (int, string)
		want    []string
		creates int
		guests  int
	}{
		{name: "no cookies", want: []string{"нет cookies"}},
		{name: "signed out", cookies: accountCookies(), creates: 1,
			create: func() (int, string) { return http.StatusUnauthorized, `{"error":"UnauthorizedError"}` },
			want:   []string{"не видит вход", "status 401", "UnauthorizedError"}},
		{name: "refused", cookies: accountCookies(), creates: 1,
			create: func() (int, string) { return http.StatusForbidden, `{"error":"Forbidden"}` },
			want:   []string{"status 403", "Forbidden"}},
		{name: "a redirect is an answer", cookies: accountCookies(), creates: 1,
			create: func() (int, string) { return http.StatusFound, "" },
			want:   []string{"status 302"}},
		{name: "no link", cookies: accountCookies(), creates: 1,
			create: func() (int, string) { return http.StatusCreated, joined },
			want:   []string{"нет ссылки"}},
		{name: "a link the node would not take", cookies: accountCookies(), creates: 1,
			create: func() (int, string) {
				return http.StatusCreated, `{"uri":"https://telemost.example.test/j/12345678901234",` + joined[1:]
			},
			want: []string{"незнакомого вида"}},
		{name: "no guests", cookies: accountCookies(), creates: 1, guests: 3, create: createdMeeting,
			join: func(int) (int, string) { return http.StatusForbidden, `{"error":"GuestsNotAllowed"}` },
			want: []string{"гостя в неё не пускает", "status 403", "GuestsNotAllowed"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := &telemostAPI{t: t, create: c.create, join: c.join}
			link, err := createTelemost(context.Background(), telemostAPIClient(api), c.cookies)
			if err == nil || link != "" {
				t.Fatalf("got %q, %v", link, err)
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not say %q", err, w)
				}
			}
			if api.creates != c.creates || api.guests != c.guests {
				t.Errorf("%d meetings made and %d guest checks, want %d and %d", api.creates, api.guests, c.creates, c.guests)
			}
		})
	}
}

func TestCreateTelemostStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	api := &telemostAPI{t: t, create: createdMeeting, join: func(int) (int, string) {
		cancel()
		return http.StatusNotFound, "{}"
	}}
	started := time.Now()
	if _, err := createTelemost(ctx, telemostAPIClient(api), accountCookies()); err == nil {
		t.Fatal("a cancelled creation returned a link")
	}
	if took := time.Since(started); took > time.Second || api.guests != 1 {
		t.Fatalf("%d guest checks in %v after the cancel", api.guests, took)
	}
}
