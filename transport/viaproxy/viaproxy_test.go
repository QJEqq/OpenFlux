package viaproxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

var plainDial DialFunc = (&net.Dialer{Timeout: 5 * time.Second}).DialContext

// echoServer answers every connection with what it reads.
func echoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); _, _ = io.Copy(c, c) }()
		}
	}()
	return ln.Addr().String()
}

// connectProxy is an HTTP CONNECT proxy that sends every tunnel to target and
// reports the address each CONNECT asked for. wantAuth, when set, is the
// Proxy-Authorization it requires; silent makes it read the request and
// never answer.
func connectProxy(t *testing.T, wantAuth, target string, silent bool) (string, chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	seen := make(chan string, 16)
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
				if err != nil {
					return
				}
				if silent {
					_, _ = io.Copy(io.Discard, br)
					return
				}
				if req.Method != http.MethodConnect {
					_, _ = io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
					return
				}
				if wantAuth != "" && req.Header.Get("Proxy-Authorization") != wantAuth {
					_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
					return
				}
				seen <- req.Host
				up, err := net.Dial("tcp", target)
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

// socks5Proxy is a SOCKS5 server taking only user/pass (RFC 1929) that sends
// every tunnel to target and reports the address each request asked for.
func socks5Proxy(t *testing.T, user, pass, target string) (string, chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	seen := make(chan string, 16)
	read := func(r io.Reader, n int) []byte {
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil
		}
		return b
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				br := bufio.NewReader(c)
				greet := read(br, 2)
				if greet == nil || greet[0] != 5 {
					return
				}
				if methods := read(br, int(greet[1])); !bytes.Contains(methods, []byte{2}) {
					_, _ = c.Write([]byte{5, 0xff})
					return
				}
				_, _ = c.Write([]byte{5, 2})
				ul := read(br, 2) // VER ULEN
				if ul == nil {
					return
				}
				name := read(br, int(ul[1]))
				pl := read(br, 1)
				if pl == nil {
					return
				}
				pw := read(br, int(pl[0]))
				if string(name) != user || string(pw) != pass {
					_, _ = c.Write([]byte{1, 1})
					return
				}
				_, _ = c.Write([]byte{1, 0})
				hdr := read(br, 4) // VER CMD RSV ATYP
				if hdr == nil || hdr[1] != 1 {
					return
				}
				var host string
				switch hdr[3] {
				case 1:
					host = net.IP(read(br, 4)).String()
				case 3:
					l := read(br, 1)
					host = string(read(br, int(l[0])))
				case 4:
					host = net.IP(read(br, 16)).String()
				}
				p := read(br, 2)
				seen <- net.JoinHostPort(host, strconv.Itoa(int(p[0])<<8|int(p[1])))
				up, err := net.Dial("tcp", target)
				if err != nil {
					_, _ = c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
					return
				}
				defer up.Close()
				_, _ = c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})
				go func() { _, _ = io.Copy(up, br) }()
				_, _ = io.Copy(c, up)
			}()
		}
	}()
	return ln.Addr().String(), seen
}

func mustDialer(t *testing.T, raw string) DialFunc {
	t.Helper()
	u, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	d, err := Dialer(u, plainDial)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func roundTrip(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "ping" {
		t.Fatalf("echo through the proxy: %q, %v", got, err)
	}
}

func TestConnectCarriesBytesWithTheCredentials(t *testing.T) {
	auth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:p w"))
	addr, seen := connectProxy(t, auth, echoServer(t), false)
	c, err := mustDialer(t, "http://user:p%20w@"+addr)(context.Background(), "tcp", "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	roundTrip(t, c)
	if got := <-seen; got != "example.test:443" {
		t.Fatalf("the proxy was asked for %q", got)
	}
}

func TestConnectRefusalNamesTheStatusNotThePassword(t *testing.T) {
	addr, _ := connectProxy(t, "Basic nope", echoServer(t), false)
	_, err := mustDialer(t, "http://user:s3cret@"+addr)(context.Background(), "tcp", "example.test:443")
	if err == nil || !strings.Contains(err.Error(), "407") {
		t.Fatalf("want a 407 error, got %v", err)
	}
	if strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("the error shows the password: %v", err)
	}
}

func TestConnectGivesUpWithTheDial(t *testing.T) {
	addr, _ := connectProxy(t, "", "", true)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := mustDialer(t, "http://"+addr)(ctx, "tcp", "example.test:443")
	if err == nil {
		t.Fatal("a proxy that never answers let the dial through")
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("the dial hung for %v after its deadline", d)
	}
}

func TestSocks5SendsTheHostNameAndTheCredentials(t *testing.T) {
	addr, seen := socks5Proxy(t, "user", "s3cret", echoServer(t))
	c, err := mustDialer(t, "socks5://user:s3cret@"+addr)(context.Background(), "tcp", "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	roundTrip(t, c)
	// The name, not an address: the proxy's network resolves it.
	if got := <-seen; got != "example.test:443" {
		t.Fatalf("the proxy was asked for %q", got)
	}
}

func TestSocks5WrongPasswordFailsWithoutShowingIt(t *testing.T) {
	addr, _ := socks5Proxy(t, "user", "right", echoServer(t))
	_, err := mustDialer(t, "socks5://user:wr0ng@"+addr)(context.Background(), "tcp", "example.test:443")
	if err == nil {
		t.Fatal("a wrong password got through")
	}
	if strings.Contains(err.Error(), "wr0ng") {
		t.Fatalf("the error shows the password: %v", err)
	}
}

func TestParse(t *testing.T) {
	for _, ok := range []string{"socks5://u:p@h:1080", "socks5h://h:1", "http://h:3128", " http://u:p@10.0.0.1:8080 "} {
		if _, err := Parse(ok); err != nil {
			t.Errorf("Parse(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{"https://u:s3cret@h:443", "socks5://u:s3cret@h", "h:1080", "http://u:s3cr%zzet@h:1", "ftp://h:21"} {
		_, err := Parse(bad)
		if err == nil {
			t.Errorf("Parse(%q) took it", bad)
			continue
		}
		if strings.Contains(err.Error(), "s3cr") {
			t.Errorf("Parse(%q) shows the password: %v", bad, err)
		}
	}
	u, _ := Parse("socks5://user:pass@host:1080")
	if got := Redacted(u); got != "socks5://host:1080" {
		t.Fatalf("Redacted: %q", got)
	}
}
