package yandex

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// Cookies handed in from an out-of-band solve must reach every Yandex host
// the document fetch is redirected through, not just the link's own host.
func TestApplyCookiesCoversRedirectHosts(t *testing.T) {
	tr := NewYandexDocsTransport("https://disk.yandex.ru/i/abc", transport.DefaultConfig())
	if err := tr.ApplyCookies(map[string]string{"spravka": "s1"}); err != nil {
		t.Fatal(err)
	}
	docs, _ := url.Parse("https://docs.yandex.ru/docs/view?url=x")
	found := false
	for _, c := range tr.cookieJar.Cookies(docs) {
		if c.Name == "spravka" && c.Value == "s1" {
			found = true
		}
	}
	if !found {
		t.Fatal("spravka cookie not sent to docs.yandex.ru")
	}
}

// A sign-in given to a carrier that could not start is for its next start, and the
// carrier must not bring up links of its own beside it. One that is up renews them.
func TestVolgaApplyCookiesLeavesTheStartToItsOwner(t *testing.T) {
	var asked atomic.Int32
	wall := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/edit/d/doc" {
			asked.Add(1)
		}
		http.Redirect(w, r, "/passport.yandex/auth?retpath=x", http.StatusFound)
	}))
	defer wall.Close()
	signIn := map[string]string{"Session_id": "s1"}

	tr := NewYandexVolgaTransport(wall.URL+"/edit/d/doc", transport.DefaultConfig())
	if err := tr.Start(); !errors.Is(err, ErrLoginRequired) {
		t.Fatalf("Start behind a login wall = %v", err)
	}
	if err := tr.ApplyCookies(signIn); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := asked.Load(); n != 1 {
		t.Fatalf("the document was asked for %d times, want 1: the start's own", n)
	}

	tr.auth.Store(&volgaAuth{Token: "signed in before"})
	if err := tr.ApplyCookies(signIn); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); asked.Load() != 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a carrier that was up did not sign in again with the new cookies")
		}
	}
	_ = tr.Stop()
}
