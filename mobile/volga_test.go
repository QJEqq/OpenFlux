package mobile

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/share"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/yandex"
)

// localVolga is as much of Yandex's document service as the Volga carrier talks to: a
// document behind a sign-in, the authorization, the relay that takes messages, and the
// socket that hands them out to everybody in the document. Nothing leaves this computer.
type localVolga struct {
	url string // by name: cookies for a bare address are not kept

	mu      sync.Mutex
	members map[string]bool // Session_id cookies it lets in
	asked   int             // how often the document was asked for
	users   int             // authorizations given, which are also the user ids
	readers map[*websocket.Conn]bool
}

func startLocalVolga(t *testing.T) *localVolga {
	t.Helper()
	v := &localVolga{members: map[string]bool{}, readers: map[*websocket.Conn]bool{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /edit/d/doc", v.document)
	mux.HandleFunc("POST /authorize", v.authorize)
	mux.HandleFunc("GET /document/", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("POST /session/main/doc/relay", v.relay)
	mux.HandleFunc("GET /push", v.push)
	web := httptest.NewServer(mux)
	v.url = strings.Replace(web.URL, "127.0.0.1", "localhost", 1)
	t.Cleanup(func() {
		v.dropSockets()
		web.Close()
	})

	// The app's own carriers come here too, in the profile an iPhone extension uses.
	real := newRawTransport
	newRawTransport = func(typ, url string, params map[string]interface{}, config transport.TransportConfig, exit bool) (transport.Transport, error) {
		if typ == "vyandex" {
			return v.carrier(config), nil
		}
		return real(typ, url, params, config, exit)
	}
	t.Cleanup(func() { newRawTransport = real })
	return v
}

func (v *localVolga) documentURL() string { return v.url + "/edit/d/doc" }

func (v *localVolga) carrier(config transport.TransportConfig) *yandex.YandexVolgaTransport {
	c := yandex.SlimVolgaConfig()
	c.RelayURL = v.url + "/session/main/"
	c.PushURL = "ws" + strings.TrimPrefix(v.url, "http") + "/push"
	return yandex.NewYandexVolgaTransportWithConfig(v.documentURL(), config, c)
}

func (v *localVolga) letIn(session string, in bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.members[session] = in
}

func (v *localVolga) timesAsked() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.asked
}

func (v *localVolga) dropSockets() {
	v.mu.Lock()
	defer v.mu.Unlock()
	for conn := range v.readers {
		conn.Close()
	}
}

func (v *localVolga) document(w http.ResponseWriter, r *http.Request) {
	session, err := r.Cookie("Session_id")
	v.mu.Lock()
	v.asked++
	member := err == nil && v.members[session.Value]
	v.mu.Unlock()
	if !member {
		http.Redirect(w, r, "/passport.yandex/auth?retpath=doc", http.StatusFound)
		return
	}
	fmt.Fprintf(w, `<script id="client-config">{"officeActionData":{"action_url":%q,"access_token":"a","access_token_ttl":1},`+
		`"editorParams":{"idDoc":"doc","action":"edit"}}</script>`, v.url+"/authorize")
}

func (v *localVolga) authorize(w http.ResponseWriter, _ *http.Request) {
	v.mu.Lock()
	v.users++
	user := v.users
	v.mu.Unlock()
	w.Header().Set("Location", v.url+"/document/?"+url.Values{
		"token":        {fmt.Sprint(user)},
		"request-path": {"doc"},
		"json":         {fmt.Sprintf(`{"sessionId":"s","userId":%d,"xiva":{"sign":"s","ts":"1","user":"u%d"}}`, user, user)},
	}.Encode())
	w.WriteHeader(http.StatusFound)
}

func (v *localVolga) relay(w http.ResponseWriter, r *http.Request) {
	var sent struct {
		Message json.RawMessage `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// The sender finds its own user id on the message and skips it.
	from := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	inner := fmt.Sprintf(`{"t":"relay","userId":%s,"message":%s}`, from, sent.Message)
	v.mu.Lock()
	for conn := range v.readers {
		_ = conn.WriteJSON(map[string]string{"operation": "SESSION", "message": inner})
	}
	v.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (v *localVolga) push(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	v.mu.Lock()
	v.readers[conn] = true
	v.mu.Unlock()
	for err == nil {
		_, _, err = conn.ReadMessage()
	}
	v.mu.Lock()
	delete(v.readers, conn)
	v.mu.Unlock()
	conn.Close()
}

// The document wants a sign-in. The start comes back so that the app can show the page,
// and says whose turn it is; the user's cookies bring the channel up at once and serve
// the next start as well, until the service forgets them.
func TestVolgaSignIn(t *testing.T) {
	t.Cleanup(Stop)
	volga, page, socksAddr := startLocalVolga(t), site(t), freeLoopbackAddr(t)
	if msg := SetCookieStorePath(filepath.Join(t.TempDir(), "cookies.json")); msg != "" {
		t.Fatal(msg)
	}
	t.Cleanup(func() {
		prompt.mu.Lock()
		prompt.store = nil
		prompt.mu.Unlock()
	})
	volga.letIn("node", true)
	volga.letIn("user", true)
	raw := volga.carrier(transport.DefaultConfig())
	if err := raw.ApplyCookies(map[string]string{"Session_id": "node"}); err != nil {
		t.Fatal(err)
	}
	startNode(t, "vyandex", raw)
	link := sessionLink(t, share.Transport{Type: "vyandex", URL: volga.documentURL()})

	askedToSignIn := func() {
		t.Helper()
		began := time.Now()
		if got := StartSocksLinkAuth(link, socksAddr, "user", "password"); got != "" {
			t.Fatalf("a start that waits for the user failed: %s", got)
		}
		if took := time.Since(began); took > 5*time.Second {
			t.Fatalf("the user had to wait %v for the page", took)
		}
		if IsConnected() || ConnectionState() != "login" {
			t.Fatalf("connected=%v state=%q before the sign-in", IsConnected(), ConnectionState())
		}
		if PendingPromptURL() != volga.url+"/passport.yandex/auth?retpath=doc" || PendingPromptReason() != "login" || PendingPromptTransport() != "vyandex" {
			t.Fatalf("the page is %q (%s) of %q", PendingPromptURL(), PendingPromptReason(), PendingPromptTransport())
		}
	}
	askedToSignIn()

	// The user types; the carrier's own next try is four seconds away by then.
	time.Sleep(500 * time.Millisecond)
	began, asked := time.Now(), volga.timesAsked()
	if msg := SubmitPromptCookies("yandexuid=1; Session_id=user"); msg != "" {
		t.Fatal(msg)
	}
	waitUntil(t, "the document to be asked for again", func() bool { return volga.timesAsked() > asked })
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("the sign-in lay for %v until the carrier's next try", took)
	}
	waitUntil(t, "the channel to come up after the sign-in", func() bool { return ConnectionState() == "connected" })
	if n := volga.timesAsked() - asked; n != 1 {
		t.Fatalf("the document was asked for %d times after the sign-in, want once: one owner of the carrier", n)
	}
	if PendingPromptURL() != "" || CurrentTransport() != "vyandex" {
		t.Fatalf("page %q and carrier %q after the sign-in", PendingPromptURL(), CurrentTransport())
	}
	browse(t, socksAddr, page)

	// The service drops everybody: both sides find their way back by themselves.
	volga.dropSockets()
	browse(t, socksAddr, page)

	Stop()
	switchOn(t, link, socksAddr, page) // with the cookies kept on the phone
	Stop()

	volga.letIn("user", false)
	askedToSignIn()
}
