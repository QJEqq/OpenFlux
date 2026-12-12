// Package viaproxy sends a carrier's connections through a SOCKS5 or HTTP
// proxy, so the service the carrier rides on sees the proxy's address
// instead of the node's.
//
// A node in a data centre reaches Yandex from a hosting address. A guest
// that sits on a board for hours from such an address, moving megabytes, is
// one more sign that no person is there. A mobile proxy puts the node's side
// of the board behind an operator's address, among thousands of phones
// (CGNAT): the same kind of address the phone on the other end has.
//
// Only the dial changes. TLS still runs end to end, from the carrier to the
// service, inside the proxied connection, and the service's host name goes
// to the proxy unresolved, so the proxy's own network resolves it.
package viaproxy

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/proxy"
)

// DialFunc dials like net.Dialer.DialContext.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// Parse reads a proxy URL: socks5://[user:pass@]host:port (socks5h means the
// same here: the host name always goes to the proxy) or
// http://[user:pass@]host:port, which tunnels with CONNECT. The port is
// required. An error never repeats the password.
func Parse(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // url.Error quotes the whole URL, password included
		}
		return nil, fmt.Errorf("proxy: not a URL: %v", err)
	}
	switch u.Scheme {
	case "socks5", "socks5h", "http":
	default:
		return nil, fmt.Errorf("proxy %s: takes socks5://host:port or http://host:port", Redacted(u))
	}
	if u.Hostname() == "" || u.Port() == "" {
		return nil, fmt.Errorf("proxy %s: needs host:port", Redacted(u))
	}
	return u, nil
}

// Redacted names the proxy for logs and errors: scheme, host and port,
// never the user or the password.
func Redacted(u *url.URL) string {
	if u == nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// Dialer returns a DialFunc that reaches its address through the proxy u.
// forward dials the proxy itself, so a carrier bound to a network keeps its
// own interface on the way to the proxy.
func Dialer(u *url.URL, forward DialFunc) (DialFunc, error) {
	name := Redacted(u)
	switch u.Scheme {
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if u.User != nil {
			pass, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: pass}
		}
		d, err := proxy.SOCKS5("tcp", u.Host, auth, ctxDialer(forward))
		if err != nil {
			return nil, fmt.Errorf("proxy %s: %w", name, err)
		}
		cd, ok := d.(proxy.ContextDialer)
		if !ok {
			return nil, fmt.Errorf("proxy %s: the SOCKS5 dialer takes no context", name)
		}
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			c, err := cd.DialContext(ctx, network, address)
			if err != nil {
				return nil, fmt.Errorf("proxy %s: %w", name, err)
			}
			return c, nil
		}, nil
	case "http":
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			return connect(ctx, u, forward, network, address)
		}, nil
	}
	return nil, fmt.Errorf("proxy %s: takes socks5://host:port or http://host:port", name)
}

// ctxDialer lets x/net/proxy dial the SOCKS5 server through forward.
type ctxDialer DialFunc

func (f ctxDialer) Dial(network, address string) (net.Conn, error) {
	return f(context.Background(), network, address)
}

func (f ctxDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return f(ctx, network, address)
}

// connect opens a tunnel to address with an HTTP CONNECT through the proxy u.
func connect(ctx context.Context, u *url.URL, forward DialFunc, network, address string) (net.Conn, error) {
	name := Redacted(u)
	switch network {
	case "tcp", "tcp4", "tcp6":
	default:
		return nil, fmt.Errorf("proxy %s: %s %s: CONNECT carries TCP only", name, network, address)
	}
	conn, err := forward(ctx, "tcp", u.Host)
	if err != nil {
		return nil, fmt.Errorf("proxy %s: %w", name, err)
	}
	// The handshake keeps to the dial's deadline, and a cancelled dial
	// breaks it off.
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	fail := func(err error) (net.Conn, error) {
		stop()
		_ = conn.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, fmt.Errorf("proxy %s: CONNECT %s: %w", name, address, err)
	}

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: address},
		Host:   address,
		Header: http.Header{"User-Agent": {""}}, // an empty value: no Go-http-client header
	}
	if u.User != nil {
		pass, _ := u.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(u.User.Username() + ":" + pass))
		req.Header.Set("Proxy-Authorization", "Basic "+cred)
	}
	if err := req.Write(conn); err != nil {
		return fail(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return fail(err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return fail(errors.New(resp.Status))
	}
	if !stop() {
		return fail(context.Canceled) // the dial was cancelled as the answer came
	}
	_ = conn.SetDeadline(time.Time{})
	if br.Buffered() > 0 {
		return &readerConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

// readerConn hands out what the CONNECT answer's reader already holds before
// reading the connection again.
type readerConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *readerConn) Read(p []byte) (int, error) { return c.r.Read(p) }
