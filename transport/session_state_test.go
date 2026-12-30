package transport

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport/control"
)

// stateWire is a carrier whose link to its service and whose sign-in the test
// switches: down while offline is set, and unable to start until signedIn, when
// needsUser is.
type stateWire struct {
	*asyncWire
	offline   atomic.Bool
	needsUser atomic.Bool
	starts    atomic.Int32
}

func (w *stateWire) IsConnected() bool { return !w.offline.Load() }
func (w *stateWire) Start() error {
	w.starts.Add(1)
	if w.needsUser.Load() {
		return errors.New("login required")
	}
	return nil
}

// stateSessions is a client over a stateWire and its exit, with timers a test can
// wait for: 400 ms for the exit's answer, 300 ms of silence.
func stateSessions(t *testing.T) (*Session, *stateWire, *Session, *asyncWire) {
	t.Helper()
	a, b := asyncPair()
	wire := &stateWire{asyncWire: a}
	side := func(w Transport, exit bool) *Session {
		s, err := NewSession(PeerParameters{
			Capabilities:  control.CapabilityIPv4 | control.CapabilityTCP,
			MaxPacketSize: 1500,
		}, exit)
		if err != nil {
			t.Fatal(err)
		}
		s.handshakeTimeout = 400 * time.Millisecond
		s.helloInterval = 20 * time.Millisecond
		s.keepaliveInterval = 100 * time.Millisecond
		s.linkTimeout = 300 * time.Millisecond
		if err := s.AddTransport("carrier", w, testSessionSecret, testSessionCtx, 100); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Stop() })
		return s
	}
	return side(wire, false), wire, side(b, true), b
}

func waitState(t *testing.T, s *Session, want SessionState, limit time.Duration) time.Duration {
	t.Helper()
	began := time.Now()
	for s.State() != want {
		if time.Since(began) > limit {
			t.Fatalf("the state is %q after %v, want %q", s.State(), limit, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return time.Since(began)
}

// A start that failed says whose silence it was: the exit's, or that of the
// services this side could not reach.
func TestStateSaysWhyAStartFailed(t *testing.T) {
	for _, c := range []struct {
		name    string
		offline bool
		want    SessionState
	}{
		{"the exit is off", false, StateNoAnswer},
		{"no carrier came up", true, StateNoCarrier},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, wire, _, _ := stateSessions(t)
			wire.offline.Store(c.offline)
			if got := client.State(); got != StateConnecting {
				t.Fatalf("before the start the state is %q", got)
			}
			done := make(chan error, 1)
			go func() { done <- client.Start() }()
			time.Sleep(100 * time.Millisecond)
			if got := client.State(); got != StateConnecting {
				t.Fatalf("while the exit still may answer the state is %q", got)
			}
			if err := <-done; err == nil {
				t.Fatal("a start without the exit's answer succeeded")
			}
			if client.IsConnected() || client.Mode() != "" {
				t.Fatalf("connected=%v mode=%q after a failed start", client.IsConnected(), client.Mode())
			}
			if got := client.State(); got != c.want {
				t.Fatalf("after the failed start the state is %q, want %q", got, c.want)
			}
		})
	}
}

// While it runs the state follows the exit and this side's own carriers.
func TestStateFollowsARunningSession(t *testing.T) {
	client, wire, exit, far := stateSessions(t)
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	if got := client.State(); got != StateConnected {
		t.Fatalf("after the start the state is %q", got)
	}

	for answers := false; !answers; time.Sleep(time.Millisecond) {
		client.mu.Lock()
		answers = client.peerKeepalive
		client.mu.Unlock()
	}

	// The exit falls silent: its subscription is over, its channel is paused.
	far.down.Store(true)
	waitState(t, client, StateNoAnswer, 2*time.Second)
	if client.IsConnected() {
		t.Fatal("connected to a silent exit")
	}
	far.down.Store(false)
	waitState(t, client, StateConnected, 2*time.Second)

	// This side loses its network. A change of network is over in seconds and
	// is no reason to alarm the user, a longer one is.
	network := func(on bool) {
		wire.offline.Store(!on)
		wire.down.Store(!on)
		far.down.Store(!on)
	}
	network(false)
	time.Sleep(50 * time.Millisecond)
	if got := client.State(); got != StateConnecting {
		t.Fatalf("right after the network went the state is %q", got)
	}
	waitState(t, client, StateNoCarrier, 2*time.Second)
	network(true)
	for client.State() != StateConnected {
		if got := client.State(); got == StateNoAnswer {
			t.Fatal("the exit was blamed before it could answer over the carrier that came back")
		}
		time.Sleep(time.Millisecond)
	}

	_ = client.Stop()
	if got := client.State(); got != "" {
		t.Fatalf("after Stop the state is %q", got)
	}
}

// A carrier that waits for the user's sign-in: the start goes on, so that the app
// can show the page, and the carrier is up as soon as the user is through with it.
func TestStartGoesOnWhileACarrierWaitsForTheUser(t *testing.T) {
	client, wire, exit, _ := stateSessions(t)
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	wire.needsUser.Store(true)
	client.restartMin, client.restartMax = time.Hour, time.Hour
	client.SetAsksUser(wire.needsUser.Load)
	began := time.Now()
	if err := client.Start(); err != nil {
		t.Fatalf("the start failed with a page for the user: %v", err)
	}
	if took := time.Since(began); took > client.handshakeTimeout {
		t.Fatalf("the user had to wait %v for the page", took)
	}
	if client.IsConnected() {
		t.Fatal("connected before the sign-in")
	}
	waitState(t, client, StateNoCarrier, time.Second)

	wire.needsUser.Store(false)
	client.Retry("carrier")
	if got := client.State(); got != StateConnecting && got != StateConnected {
		t.Fatalf("right after the sign-in the state is %q", got)
	}
	t.Logf("connected %v after the sign-in", waitState(t, client, StateConnected, time.Second))
	if n := wire.starts.Load(); n != 2 {
		t.Fatalf("the carrier was started %d times, want 2", n)
	}
}

// Without a page for the user nothing changes: the start waits for the exit.
func TestStartWaitsForTheExitWhenNobodyIsAsked(t *testing.T) {
	client, _, _, _ := stateSessions(t)
	client.SetAsksUser(func() bool { return false })
	began := time.Now()
	if err := client.Start(); err == nil {
		t.Fatal("a start without the exit's answer succeeded")
	}
	if took := time.Since(began); took < client.handshakeTimeout {
		t.Fatalf("gave the exit %v, want %v", took, client.handshakeTimeout)
	}
}

// With the classic fallback a carrier that is up counts as a connection, since a
// classic exit answers no handshake. The state still tells a silent exit from one
// that has said something.
func TestStateOfTheClassicFallback(t *testing.T) {
	a, b := asyncPair()
	client := compatSession(t, a, "ctx", nil, false, true, CodecBatched)
	client.handshakeTimeout = 300 * time.Millisecond
	client.keepaliveInterval = 100 * time.Millisecond
	t.Cleanup(func() { _ = client.Stop() })
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	if !client.IsConnected() || client.Mode() != "classic" {
		t.Fatalf("connected=%v mode=%q with the fallback", client.IsConnected(), client.Mode())
	}
	waitState(t, client, StateNoAnswer, time.Second)

	exit := oldClassic(t, b, CodecBatched, "ctx", true)
	exit.Receive(func(p []byte) { _ = exit.Send(p) })
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = exit.Stop() })
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				_ = client.Send(testIPv4(60, 6))
			}
		}
	}()
	waitState(t, client, StateConnected, 5*time.Second)
}
