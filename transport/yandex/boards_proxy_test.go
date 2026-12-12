package yandex

import (
	"bufio"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport/viaproxy"
)

// boardsConnectProxy is an HTTP CONNECT proxy for the carrier's tests: it
// tunnels to whatever each CONNECT asks for and reports that address. auth,
// when set, is the Proxy-Authorization it requires.
func boardsConnectProxy(t *testing.T, auth string) (string, chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	seen := make(chan string, 64)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				if auth != "" && req.Header.Get("Proxy-Authorization") != auth {
					_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
					return
				}
				select {
				case seen <- req.Host:
				default:
				}
				up, err := net.Dial("tcp", req.Host)
				if err != nil {
					_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
					return
				}
				defer up.Close()
				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n")
				go func() { _, _ = io.Copy(up, br) }()
				_, _ = io.Copy(c, up)
			}()
		}
	}()
	return ln.Addr().String(), seen
}

// useBoardsProxy points every board connection at raw until the test ends.
// Call it before starting carriers: its cleanup then runs after theirs.
func useBoardsProxy(t *testing.T, raw string) {
	t.Helper()
	u, err := viaproxy.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	prev := boardsProxy
	boardsProxy = u
	t.Cleanup(func() { boardsProxy = prev })
}

// With OPENFLUX_BOARDS_PROXY set, each carrier's socket reaches the board
// through the proxy, TLS inside the tunnel, and packets still go through.
func TestBoardsSocketGoesThroughTheProxy(t *testing.T) {
	auth := "Basic " + base64.StdEncoding.EncodeToString([]byte("node:s3cret"))
	addr, seen := boardsConnectProxy(t, auth)
	useBoardsProxy(t, "http://node:s3cret@"+addr)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	waitFor(t, 5*time.Second, "both carriers up", func() bool { return a.IsConnected() && b.IsConnected() })
	got, _ := boardsCollect(b)
	if err := a.Send([]byte("hello through the proxy")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "packet delivered", func() bool { return len(got()) == 1 })
	if string(got()[0]) != "hello through the proxy" {
		t.Fatalf("got %q", got()[0])
	}
	tunnels := 0
	for len(seen) > 0 {
		if <-seen == host {
			tunnels++
		}
	}
	if tunnels < 2 {
		t.Fatalf("%d socket(s) reached the board through the proxy, want both", tunnels)
	}
}

// The guest sign-in (and the captcha, on the same client) goes through the
// proxy too, and no proxy from the environment wraps it.
func TestBoardsSignInGoesThroughTheProxy(t *testing.T) {
	addr, seen := boardsConnectProxy(t, "")
	useBoardsProxy(t, "http://"+addr)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	rt := boardsHTTPTransport("")
	if rt.Proxy != nil {
		t.Fatal("a proxy from the environment would wrap the board's proxy")
	}
	rt.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig
	resp, err := (&http.Client{Transport: rt, Timeout: 5 * time.Second}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "ok" {
		t.Fatalf("body %q", body)
	}
	if got := <-seen; got != strings.TrimPrefix(srv.URL, "https://") {
		t.Fatalf("the proxy was asked for %q", got)
	}
}

// Without the setting nothing changes: the default HTTP transport, proxy
// from the environment and all.
func TestBoardsWithoutProxyKeepTheirOwnDial(t *testing.T) {
	prev := boardsProxy
	boardsProxy = nil
	t.Cleanup(func() { boardsProxy = prev })
	if rt := boardsHTTPTransport(""); rt.Proxy == nil {
		t.Fatal("the default transport lost its environment proxy")
	}
}
