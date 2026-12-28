package oneme

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// answerDials has dial answer whatever the carrier dials while a test runs, so
// that no test ever talks to the real service.
func answerDials(t *testing.T, dial func(ctx context.Context) (net.Conn, error)) {
	t.Helper()
	saved := *websocket.DefaultDialer
	websocket.DefaultDialer.Proxy = nil
	websocket.DefaultDialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	websocket.DefaultDialer.NetDialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) }
	t.Cleanup(func() { *websocket.DefaultDialer = saved })
}

// fakeMAX stands in for ws-api.oneme.ru.
type fakeMAX struct {
	down   atomic.Bool  // there is no network at all
	refuse int          // the HTTP status given instead of a websocket, 0 - none
	signIn string       // the answer to a sign-in, "" - MAX hangs up instead
	dials  atomic.Int32 // connections asked for
	open   atomic.Int32 // connections the carrier has not closed yet
}

func (m *fakeMAX) install(t *testing.T) {
	t.Helper()
	srv := httptest.NewTLSServer(m)
	t.Cleanup(srv.Close)
	answerDials(t, func(ctx context.Context) (net.Conn, error) {
		m.dials.Add(1)
		if m.down.Load() {
			return nil, errors.New("no network")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	})
}

func (m *fakeMAX) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if m.refuse != 0 {
		http.Error(w, "refused", m.refuse)
		return
	}
	conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	m.open.Add(1)
	defer m.open.Add(-1)
	defer conn.Close()
	for {
		var req MaxPacket
		if conn.ReadJSON(&req) != nil {
			return
		}
		answer := "{}"
		switch req.Opcode {
		case 19: // the sign-in
			if answer = m.signIn; answer == "" {
				return
			}
		case 78: // a call: nobody picks up
			continue
		}
		if conn.WriteJSON(MaxPacket{Seq: req.Seq, Opcode: req.Opcode, Payload: json.RawMessage(answer)}) != nil {
			return
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// MAX out of reach, or not letting the carrier in, is an error of Start like
// with any other carrier. Without a connection it used to bring the whole
// program down, the node or the app; a refused token went unnoticed.
func TestStartFailsWithoutMAX(t *testing.T) {
	noNetwork := &fakeMAX{}
	noNetwork.down.Store(true)
	for _, c := range []struct {
		name string
		fake *fakeMAX
		want string
	}{
		{"no network", noNetwork, "no network"},
		{"connection refused", &fakeMAX{refuse: http.StatusForbidden}, "http 403"},
		{"token refused", &fakeMAX{signIn: `{"error":"login.token"}`}, "login.token"},
		{"MAX hangs up", &fakeMAX{}, "closed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.fake.install(t)
			for _, exit := range []bool{true, false} {
				m := NewOneMeTransport(exit, "token", 1, transport.DefaultConfig())
				for range 2 { // the session starts a failed carrier again
					began := time.Now()
					if err := m.Start(); err == nil || !strings.Contains(err.Error(), c.want) {
						t.Fatalf("exit %v: Start = %v, want an error with %q", exit, err, c.want)
					}
					if took := time.Since(began); took > 10*time.Second {
						t.Fatalf("exit %v: Start took %v", exit, took)
					}
				}
				if m.IsConnected() {
					t.Errorf("exit %v: connected without MAX", exit)
				}
			}
			if n := c.fake.dials.Load(); n != 4 {
				t.Errorf("MAX was dialled %d times, want 4", n)
			}
			eventually(t, "the failed starts to close their connections", func() bool { return c.fake.open.Load() == 0 })
		})
	}
}

// The other carriers of a session wait while this one starts, so a MAX that
// takes the connection and says nothing is given up as soon as any of them.
func TestStartGivesUpOnASilentMAX(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		answerDials(t, func(context.Context) (net.Conn, error) {
			conn, _ := net.Pipe()
			return conn, nil
		})
		began := time.Now()
		err := NewOneMeTransport(true, "token", 0, transport.DefaultConfig()).Start()
		if took := time.Since(began); err == nil || took != 15*time.Second {
			t.Errorf("Start = %v after %v, want an error after 15s", err, took)
		}
	})
}

func TestStartSignsInToMAX(t *testing.T) {
	(&fakeMAX{signIn: `{"contacts":[]}`}).install(t)
	m := NewOneMeTransport(true, "token", 0, transport.DefaultConfig())
	if m.IsConnected() {
		t.Error("connected before Start")
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	if !m.IsConnected() || !m.Stats().Connected {
		t.Error("signed in, but not connected")
	}
	if _ = m.Stop(); m.IsConnected() {
		t.Error("connected after Stop")
	}
}

// wire is a carrier between two sessions of one test.
type wire struct {
	mu   sync.Mutex
	cb   func([]byte)
	peer *wire
}

func (w *wire) Start() error                    { return nil }
func (w *wire) Stop() error                     { return nil }
func (w *wire) IsConnected() bool               { return true }
func (w *wire) Stats() transport.TransportStats { return transport.TransportStats{} }
func (w *wire) Receive(cb func([]byte))         { w.mu.Lock(); w.cb = cb; w.mu.Unlock() }
func (w *wire) Send(p []byte) error {
	w.peer.mu.Lock()
	cb := w.peer.cb
	w.peer.mu.Unlock()
	if cb != nil {
		cb(append([]byte(nil), p...))
	}
	return nil
}

// A channel with MAX works over its other carriers while MAX is out of reach,
// though MAX is the better one, and takes it in once it answers.
func TestSessionWorksWithoutMAX(t *testing.T) {
	fake := &fakeMAX{signIn: `{}`}
	fake.down.Store(true)
	fake.install(t)

	a, b := &wire{}, &wire{}
	a.peer, b.peer = b, a
	session := func(exit bool, other *wire) (*transport.Session, chan []byte) {
		s, err := transport.NewSession(transport.PeerParameters{
			Capabilities:  transport.CapabilityIPv4 | transport.CapabilityTCP,
			MaxPacketSize: 1500,
		}, exit)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Stop() })
		const secret = "a shared secret of 32 characters"
		if err := s.AddTransport("oneme", NewOneMeTransport(exit, "token", 1, transport.DefaultConfig()), secret, transport.ContextPlaceholder, 100); err != nil {
			t.Fatal(err)
		}
		if err := s.AddTransport("other", other, secret, transport.ContextPlaceholder, 50); err != nil {
			t.Fatal(err)
		}
		got := make(chan []byte, 16)
		s.Receive(func(p []byte) { got <- p })
		return s, got
	}
	client, toClient := session(false, a)
	exit, toExit := session(true, b)
	for _, s := range []*transport.Session{exit, client} {
		if err := s.Start(); err != nil {
			t.Fatalf("exit %v: MAX out of reach must not stop the session: %v", s.IsExit(), err)
		}
	}
	eventually(t, "the exit to see the client", exit.IsConnected)

	oneme := func(s *transport.Session) transport.CarrierState {
		for _, c := range s.CarrierStates() {
			if c.Name == "oneme" {
				return c
			}
		}
		t.Fatal("the session has no MAX carrier")
		return transport.CarrierState{}
	}
	packet := make([]byte, 40)
	packet[0], packet[3], packet[9] = 0x45, 40, 6
	carries := func(when string, up bool) {
		t.Helper()
		for _, way := range []struct {
			from *transport.Session
			to   chan []byte
		}{{client, toExit}, {exit, toClient}} {
			if err := way.from.Send(packet); err != nil {
				t.Fatalf("%s: exit %v: Send: %v", when, way.from.IsExit(), err)
			}
			select {
			case <-way.to:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s: the packet sent by exit %v did not arrive", when, way.from.IsExit())
			}
			if got := way.from.ActiveTransport(); got != "other" {
				t.Errorf("%s: exit %v sends over %q", when, way.from.IsExit(), got)
			}
			if c := oneme(way.from); c.Up != up {
				t.Errorf("%s: exit %v shows MAX up %v, want %v", when, way.from.IsExit(), c.Up, up)
			}
		}
	}
	carries("without MAX", false)

	fake.down.Store(false)
	eventually(t, "MAX to be started again", func() bool { return oneme(client).Up && oneme(exit).Up })
	carries("with MAX back", true) // signed in, but no call yet: the peer was not heard over it
}
