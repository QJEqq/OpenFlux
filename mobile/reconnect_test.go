package mobile

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/share"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/tunnel"
)

// startNode runs an l4 exit over raw, on this computer: a VPN node as the app meets
// it. The returned stop is its process going away.
func startNode(t *testing.T, name string, raw transport.Transport) (stop func()) {
	t.Helper()
	node, err := transport.NewSession(transport.PeerParameters{
		Capabilities:  transport.CapabilityIPv4 | transport.CapabilityTCP | transport.CapabilityUDP,
		MaxPacketSize: transport.MaxNegotiatedPacket,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.AddTransport(name, raw, testSecret, transport.ContextPlaceholder, 100); err != nil {
		t.Fatal(err)
	}
	tun := tunnel.NewTCPTunnelMode(node, true, tunnel.ExitModeL4)
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop = func() {
		once.Do(func() {
			tun.Close()
			_ = node.Stop()
		})
	}
	t.Cleanup(stop)
	return stop
}

// startDirectNode is startNode listening on addr.
func startDirectNode(t *testing.T, addr string) (stop func()) {
	t.Helper()
	c := transport.DefaultDirectConfig()
	c.ListenAddr, c.IsExit = addr, true
	return startNode(t, "direct", transport.NewDirectTransport(transport.DefaultConfig(), c))
}

// sessionLink is the link of a node with one carrier, as a panel hands it out.
func sessionLink(t *testing.T, carrier share.Transport) string {
	t.Helper()
	link, err := share.MakeLink(share.Config{Negotiate: true, Secret: testSecret, Transports: []share.Transport{carrier}})
	if err != nil {
		t.Fatal(err)
	}
	return link
}

// site is a page that only the node's network has to reach.
func site(t *testing.T) string {
	t.Helper()
	web := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "through the node")
	}))
	ln, err := net.Listen("tcp4", net.JoinHostPort(lanIPv4(t).String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	web.Listener = ln
	web.Start()
	t.Cleanup(web.Close)
	return web.URL
}

// browse opens page the way the app's traffic goes: through the local proxy, with the
// password only the app knows.
func browse(t *testing.T, socksAddr, page string) {
	t.Helper()
	proxy := &url.URL{Scheme: "socks5", User: url.UserPassword("user", "password"), Host: socksAddr}
	c := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(proxy), DisableKeepAlives: true},
		Timeout:   10 * time.Second,
	}
	resp, err := c.Get(page)
	if err != nil {
		t.Fatalf("no traffic through the node: %v", err)
	}
	defer resp.Body.Close()
	if body, _ := io.ReadAll(resp.Body); string(body) != "through the node" {
		t.Fatalf("the page says %q", body)
	}
}

// switchOn starts the app's client and leaves it connected, with traffic going through.
func switchOn(t *testing.T, link, socksAddr, page string) {
	t.Helper()
	if got := StartSocksLinkAuth(link, socksAddr, "user", "password"); got != "" {
		t.Fatalf("the start failed: %s", got)
	}
	if !IsConnected() || ConnectionState() != "connected" || ConnectionMode() != "session" {
		t.Fatalf("connected=%v state=%q mode=%q after the start", IsConnected(), ConnectionState(), ConnectionMode())
	}
	browse(t, socksAddr, page)
}

// The node goes away under a channel that is up, and comes back as a new process: the
// app's screen follows both, and the same local proxy carries traffic again without the
// app having done anything.
func TestTheChannelComesBackWithItsNode(t *testing.T) {
	t.Cleanup(Stop)
	page, nodeAddr, socksAddr := site(t), freeLoopbackAddr(t), freeLoopbackAddr(t)
	stopNode := startDirectNode(t, nodeAddr)
	switchOn(t, sessionLink(t, share.Transport{Type: "direct", Dial: nodeAddr}), socksAddr, page)

	for i := 0; i < 2; i++ {
		stopNode()
		waitUntil(t, "the loss of the node to be seen", func() bool { return !IsConnected() })
		if got := ConnectionState(); got != "connecting" {
			t.Fatalf("state = %q right after the loss: a short one is no reason to alarm the user", got)
		}
		time.Sleep(500 * time.Millisecond)

		stopNode = startDirectNode(t, nodeAddr)
		waitUntil(t, "the channel to come back", func() bool { return ConnectionState() == "connected" })
		browse(t, socksAddr, page)
	}
}

// Off and on again, as a user does when something seems stuck: the node takes the app
// back at once, every time, on the same local address.
func TestOffAndOnAgain(t *testing.T) {
	t.Cleanup(Stop)
	page, nodeAddr, socksAddr := site(t), freeLoopbackAddr(t), freeLoopbackAddr(t)
	startDirectNode(t, nodeAddr)
	link := sessionLink(t, share.Transport{Type: "direct", Dial: nodeAddr})

	for i := 0; i < 5; i++ {
		began := time.Now()
		switchOn(t, link, socksAddr, page)
		// A node that still holds on to the app's last connection answers after 25 s.
		if took := time.Since(began); took > 10*time.Second {
			t.Fatalf("start %d took %v", i, took)
		}
		Stop()
		if IsConnected() || ConnectionState() != "" || ConnectionMode() != "" {
			t.Fatalf("connected=%v state=%q mode=%q after Stop", IsConnected(), ConnectionState(), ConnectionMode())
		}
		if conn, err := net.DialTimeout("tcp", socksAddr, time.Second); err == nil {
			conn.Close()
			t.Fatal("the local proxy still answers after Stop")
		}
	}
}
