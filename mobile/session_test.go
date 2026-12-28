package mobile

import (
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/manager"
)

const testSecret = "mobile session test secret"

// The phone must derive the same encryption context as an exit started with
// --url=<doc> and reach it over direct.
func TestBuildSessionConnectsOverDirect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	const doc = "https://docs.example/d"
	exit, err := transport.NewSession(transport.PeerParameters{
		Capabilities:  transport.CapabilityIPv4 | transport.CapabilityTCP | transport.CapabilityUDP,
		MaxPacketSize: transport.MaxNegotiatedPacket,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	dcfg := transport.DefaultDirectConfig()
	dcfg.ListenAddr, dcfg.IsExit = addr, true
	if err := exit.AddTransport("direct", transport.NewDirectTransport(transport.DefaultConfig(), dcfg), testSecret, doc, 100); err != nil {
		t.Fatal(err)
	}
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	defer exit.Stop()

	// yandex never connects here (no such document); direct carries it.
	specs := fmt.Sprintf(`[
		{"name":"direct","type":"direct","priority":100,"params":{"dial":%q}},
		{"name":"yandex","type":"yandex","url":%q,"priority":50}
	]`, addr, doc)
	phone, err := buildSession(specs, testSecret, false)
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Stop()
	if err := phone.Start(); err != nil {
		t.Fatalf("handshake over direct: %v", err)
	}
	if got := CurrentTransport(); got != "direct" {
		t.Fatalf("CurrentTransport = %q, want direct", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !exit.IsConnected() {
		if time.Now().After(deadline) {
			t.Fatal("exit did not see the phone")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// checkContext checks that the phone derives the one fixed context for specs,
// and which one it tries first when the exit does not answer to that: older is
// what an exit from before the context was fixed derived from the same carriers.
func checkContext(t *testing.T, specs []sessionSpec, older string) {
	t.Helper()
	b, err := json.Marshal(specs)
	if err != nil {
		t.Fatal(err)
	}
	_, ctx, alts, err := parseSessionSpecs(string(b))
	if err != nil {
		t.Fatal(err)
	}
	if ctx != "http://#" {
		t.Errorf("context = %q, want the fixed placeholder (transport.KDFContexts)", ctx)
	}
	if older != ctx && (len(alts) == 0 || alts[0] != older) {
		t.Errorf("alternates = %q, want %q first", alts, older)
	}
}

// The documents do not decide the context, so the phone and the exit cannot
// disagree over it. An older exit took the document of the highest priority.
func TestSessionContextIsFixed(t *testing.T) {
	checkContext(t, []sessionSpec{
		{Name: "mailru", Type: "mailru", URL: "https://cloud.example/m", Priority: 10},
		{Name: "direct", Type: "direct", Priority: 100},
		{Name: "yandex", Type: "yandex", URL: "https://docs.example/d", Priority: 50},
	}, "https://docs.example/d")
	checkContext(t, []sessionSpec{{Name: "direct", Type: "direct"}}, "http://#")
}

// The exit creates the cupsonline room list only when it starts, so an older
// one left it out of its context.
func TestSessionContextSkipsCupsonline(t *testing.T) {
	specs := []sessionSpec{
		{Name: "cupsonline", Type: "cupsonline", URL: "room-list", Priority: 100},
		{Name: "yandex", Type: "yandex", URL: "https://docs.example/d", Priority: 50},
	}
	checkContext(t, specs, "https://docs.example/d")
	checkContext(t, specs[:1], "http://#")
}

// A link's explicit context wins, and the derived one stays an alternate.
func TestSessionContextFromLink(t *testing.T) {
	_, ctx, alts, err := parseSessionSpecs(`{"context":"https://x/ctx","transports":[{"name":"yandex","type":"yandex","url":"https://docs.example/d","priority":100}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if ctx != "https://x/ctx" {
		t.Fatalf("context = %q", ctx)
	}
	found := false
	for _, a := range alts {
		found = found || a == "https://docs.example/d"
	}
	if !found {
		t.Fatalf("derived context missing from alternates %q", alts)
	}
}

// A classic exit's link names the context the classic client derives: the
// fixed one, whatever the carrier.
func TestClassicShareContext(t *testing.T) {
	if c := exitShareClassic("mailru", "https://cloud.example/m", "0123456789abcdef", "batched"); c.Context != "http://#" {
		t.Fatalf("mailru context = %q", c.Context)
	}
	if c := exitShareClassic("cupsonline", "room-list", "0123456789abcdef", "batched"); c.Context != "http://#" {
		t.Fatalf("cupsonline context = %q", c.Context)
	}
}

func TestSessionSpecsNetwork(t *testing.T) {
	js := `{"bonding":true,"transports":[{"type":"mailru","url":"https://cloud.mail.ru/public/a/b","network":"cellular"},{"type":"direct","params":{"dial":"1.2.3.4:5"},"network":"wifi"}]}`
	specs, _, _, err := parseSessionSpecs(js)
	if err != nil {
		t.Fatal(err)
	}
	if specs[0].Network != "cellular" || specs[1].Network != "wifi" {
		t.Fatalf("networks %q %q", specs[0].Network, specs[1].Network)
	}
}

// A board's guest is the same person at every start of the VPN: the name and
// the browser come from the channel's key.
func TestBoardsGuestComesFromTheKey(t *testing.T) {
	const specs = `[{"name":"boards","type":"boards","priority":100,
		"url":"https://boards.yandex.ru/whiteboard/?hash=0123456789abcdef0123456789abcdef"}]`
	guest := func(secret string, exit bool) string {
		t.Helper()
		tr, _, err := buildSessionWith(specs, secret, exit, sessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer tr.Stop()
		m, _ := tr.(*manager.Manager)
		if !exit {
			clientSession.mu.Lock()
			m = clientSession.m
			clientSession.mu.Unlock()
		}
		return m.Raw("boards").(interface{ GuestName() string }).GuestName()
	}
	others := map[string]bool{}
	for _, exit := range []bool{false, true} {
		first := guest(testSecret, exit)
		if again := guest(testSecret, exit); again != first {
			t.Errorf("exit %v: %s, after a restart %s", exit, first, again)
		}
		for _, secret := range []string{testSecret + " 2", testSecret + " 3", testSecret + " 4"} {
			others[guest(secret, exit)] = true
		}
	}
	if len(others) < 4 {
		t.Errorf("the guests of three other channels: %v", others)
	}
}
