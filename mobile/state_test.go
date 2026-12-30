package mobile

import (
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/share"
)

// silentNode accepts connections and never says a word: what a node that is off, or
// whose channel is paused, looks like to a carrier that still works.
func silentNode(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
		}
	}()
	return ln.Addr().String()
}

// The link's word that its exit speaks the Session reaches the profile an app keeps
// and hands back, and links without it stay as they were.
func TestSessionProfileKeepsNegotiate(t *testing.T) {
	c := share.Config{
		Secret:     testSecret,
		Transports: []share.Transport{{Type: "vyandex", URL: "https://docs.example/d"}},
	}
	for _, negotiate := range []bool{true, false} {
		c.Negotiate = negotiate
		link, err := share.MakeLink(c)
		if err != nil {
			t.Fatal(err)
		}
		specs, err := ShareSessionSpecs(link)
		if err != nil {
			t.Fatal(err)
		}
		if got := saysNegotiate(specs); got != negotiate {
			t.Fatalf("negotiate %v became %v in %s", negotiate, got, specs)
		}
		if strings.Contains(specs, "negotiate") != negotiate {
			t.Fatalf("the profile of a link with negotiate=%v: %s", negotiate, specs)
		}
		if _, _, _, err := parseSessionSpecs(specs); err != nil {
			t.Fatal(err)
		}
	}
	if saysNegotiate(`[{"type":"vyandex"}]`) || saysNegotiate("") {
		t.Fatal("a bare list of carriers says nothing about its exit")
	}
}

// One carrier and a silent node. With a link that says negotiate the start waits for
// the node like one with several carriers does, and shows the user's page when a
// carrier needs one; without it the old way stays: up after three seconds, classic.
func TestOneCarrierAndASilentNode(t *testing.T) {
	t.Cleanup(Stop)
	node := silentNode(t)
	profile := func(negotiate bool) string {
		b, _ := json.Marshal(map[string]any{
			"negotiate":  negotiate,
			"transports": []any{map[string]any{"type": "direct", "params": map[string]any{"dial": node}}},
		})
		return string(b)
	}
	start := func(negotiate bool) chan string {
		done := make(chan string, 1)
		addr := freeLoopbackAddr(t)
		go func() { done <- StartSocks(profile(negotiate), testSecret, addr) }()
		return done
	}

	done := start(true)
	select {
	case got := <-done:
		t.Fatalf("the start did not wait for the node: %q", got)
	case <-time.After(classicStart):
	}
	if IsConnected() || ConnectionMode() != "" || ConnectionState() != "connecting" {
		t.Fatalf("connected=%v mode=%q state=%q before the node answered", IsConnected(), ConnectionMode(), ConnectionState())
	}
	prompt.mu.Lock()
	prompt.url, prompt.reason = "https://passport.example/", "login"
	prompt.mu.Unlock()
	if got := within(t, time.Second, "a start with a page for the user", done); got != "" {
		t.Fatalf("a start with a page for the user failed: %q", got)
	}
	if got := ConnectionState(); got != "login" {
		t.Fatalf("state = %q, want login", got)
	}
	CancelPrompt()
	if got := ConnectionState(); got != "connecting" {
		t.Fatalf("state = %q once the page was closed, want connecting", got)
	}
	Stop()
	if got := ConnectionState(); got != "" {
		t.Fatalf("state = %q after Stop", got)
	}

	if got := within(t, 2*classicStart, "a start without negotiate", start(false)); got != "" {
		t.Fatalf("a start without negotiate failed: %q", got)
	}
	if !IsConnected() || ConnectionMode() != "classic" {
		t.Fatalf("connected=%v mode=%q without negotiate", IsConnected(), ConnectionMode())
	}
}

// classicStart is a little more than a start with the classic fallback takes.
const classicStart = 3300 * time.Millisecond

// A start that never got to a channel leaves no reason of an earlier one behind.
func TestConnectionStateOfABadLink(t *testing.T) {
	t.Cleanup(Stop)
	if got := StartSocksLinkAuth("openflux://nonsense", "", "user", "password"); got == "" {
		t.Fatal("a broken link started")
	}
	if got := ConnectionState(); got != "" {
		t.Fatalf("state = %q after a broken link", got)
	}
	if got := StartSocks(fmt.Sprintf(`[{"type":"direct","params":{"dial":%q}}]`, "127.0.0.1:1"), "short", ""); got == "" {
		t.Fatal("a short key was accepted")
	}
	if got := ConnectionState(); got != "" {
		t.Fatalf("state = %q after a refused key", got)
	}
}
