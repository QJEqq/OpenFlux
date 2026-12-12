package mobile

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// stubChannel stands in for a whole channel. Start returns at once, or, with
// signingIn set, only when that is closed; as with a real carrier whose service
// does not answer, Stop does not hurry it and has to wait for it. stuck keeps
// Stop itself from returning.
type stubChannel struct {
	signingIn chan struct{}
	stuck     chan struct{}
	startErr  error

	lifecycle sync.Mutex
	entered   chan struct{}
	stopped   chan struct{}
	stopOnce  sync.Once
}

func newStubChannel() *stubChannel {
	return &stubChannel{entered: make(chan struct{}), stopped: make(chan struct{})}
}

func (c *stubChannel) Start() error {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	close(c.entered)
	if c.signingIn != nil {
		<-c.signingIn
	}
	return c.startErr
}

func (c *stubChannel) Stop() error {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.stuck != nil {
		<-c.stuck
	}
	c.stopOnce.Do(func() { close(c.stopped) })
	return nil
}

func (c *stubChannel) Send([]byte) error               { return nil }
func (c *stubChannel) Receive(func([]byte))            {}
func (c *stubChannel) IsConnected() bool               { return true }
func (c *stubChannel) Stats() transport.TransportStats { return transport.TransportStats{} }

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// startStub runs startSocks for c on its own goroutine, as the app does.
func startStub(addr string, c *stubChannel) chan string {
	done := make(chan string, 1)
	go func() {
		done <- startSocks(addr, "user", "password", func() (transport.Transport, error) { return c, nil })
	}()
	return done
}

func within(t *testing.T, limit time.Duration, what string, done chan string) string {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-time.After(limit):
		t.Fatalf("%s is still not over after %v", what, limit)
		return ""
	}
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func liveTransport() transport.Transport {
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.transport
}

// The case this is for: a server that does not answer, and the user who has
// tapped another one, or switched the tunnel off and on again.
func TestAPendingStartGivesWayToTheNextOne(t *testing.T) {
	for name, giveUp := range map[string]func(){"CancelStart": CancelStart, "Stop": Stop} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(Stop)
			addr := freeLoopbackAddr(t)
			silent := newStubChannel()
			silent.signingIn = make(chan struct{})
			first := startStub(addr, silent)
			<-silent.entered

			giveUp()
			if got := within(t, time.Second, "the cancelled start", first); got != errStartCancelled.Error() {
				t.Fatalf("the cancelled start answered %q", got)
			}

			wanted := newStubChannel()
			if got := within(t, time.Second, "the next start", startStub(addr, wanted)); got != "" {
				t.Fatalf("the next start failed: %s", got)
			}

			// The sign-in ends at last: its channel must go, not take the place
			// of the one the user is on.
			close(silent.signingIn)
			select {
			case <-silent.stopped:
			case <-time.After(time.Second):
				t.Fatal("the abandoned channel was never stopped")
			}
			if got := liveTransport(); got != transport.Transport(wanted) {
				t.Fatalf("the live channel is %p, want the second one %p", got, wanted)
			}
			if isClosed(wanted.stopped) {
				t.Fatal("the channel the user is on was stopped")
			}
		})
	}
}

// Cancelled in the instant between "the channel is up" and "the app has it":
// the channel must not stay behind with nobody to stop it.
func TestAStartCancelledAtTheLastMomentInstallsNothing(t *testing.T) {
	t.Cleanup(Stop)
	for i := 0; i < 200; i++ {
		addr := freeLoopbackAddr(t)
		c := newStubChannel()
		done := startStub(addr, c)
		<-c.entered
		CancelStart()
		got := within(t, time.Second, "the start", done)
		switch live := liveTransport(); {
		case got == "" && live == nil:
			t.Fatal("the start reported success, but there is no channel")
		case got != "" && live != nil:
			t.Fatalf("the start answered %q, but its channel is live", got)
		}
		Stop()
		select {
		case <-c.stopped:
		case <-time.After(time.Second):
			t.Fatalf("run %d: the channel was left running (the start answered %q)", i, got)
		}
	}
}

func TestCancelStartLeavesALiveChannelAlone(t *testing.T) {
	t.Cleanup(Stop)
	CancelStart() // nothing is running: no effect
	addr := freeLoopbackAddr(t)
	c := newStubChannel()
	if got := within(t, time.Second, "the start", startStub(addr, c)); got != "" {
		t.Fatal(got)
	}
	CancelStart()
	if liveTransport() == nil || isClosed(c.stopped) {
		t.Fatal("CancelStart took down a channel that was up")
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("the local proxy is gone: %v", err)
	}
	conn.Close()
}

// A start that fails by itself still says why, stops what it has built and
// leaves the client free for the next one.
func TestAFailedStartCleansUpAfterItself(t *testing.T) {
	t.Cleanup(Stop)
	addr := freeLoopbackAddr(t)
	c := newStubChannel()
	c.startErr = errors.New("session: handshake failed: handshake timed out")
	if got := within(t, time.Second, "the start", startStub(addr, c)); got != c.startErr.Error() {
		t.Fatalf("the start answered %q", got)
	}
	if log := ReadLogs(); !strings.Contains(log, c.startErr.Error()) {
		t.Fatalf("the reason is not in the log:\n%s", log)
	}
	select {
	case <-c.stopped:
	case <-time.After(time.Second):
		t.Fatal("the failed channel was left running")
	}
	if got := within(t, time.Second, "the next start", startStub(addr, newStubChannel())); got != "" {
		t.Fatalf("the next start failed: %s", got)
	}
}

// Switching away from a live channel whose carrier is stuck takes no longer
// than stopWait.
func TestStopDoesNotWaitForAStuckCarrier(t *testing.T) {
	addr := freeLoopbackAddr(t)
	c := newStubChannel()
	c.stuck = make(chan struct{})
	defer close(c.stuck)
	if got := within(t, time.Second, "the start", startStub(addr, c)); got != "" {
		t.Fatal(got)
	}
	began := time.Now()
	Stop()
	if took := time.Since(began); took > stopWait+500*time.Millisecond {
		t.Fatalf("Stop took %v", took)
	}
	next := newStubChannel()
	if got := within(t, time.Second, "the next start", startStub(addr, next)); got != "" {
		t.Fatalf("the next start failed: %s", got)
	}
	Stop()
}

// The same with the real engine: two carriers that connect to something that
// never says a word, which is what a dead exit looks like. Without the cancel
// this start takes the whole handshake timeout, twenty seconds.
func TestCancelStartEndsARealHandshake(t *testing.T) {
	t.Cleanup(Stop)
	mute, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer mute.Close()
	connected := make(chan struct{}, 16)
	go func() {
		for {
			conn, err := mute.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			connected <- struct{}{}
		}
	}()
	specs := fmt.Sprintf(`[
		{"name":"one","type":"direct","priority":100,"params":{"dial":%q}},
		{"name":"two","type":"direct","priority":50,"params":{"dial":%q}}
	]`, mute.Addr(), mute.Addr())
	done := make(chan string, 1)
	addr := freeLoopbackAddr(t)
	go func() { done <- StartSocks(specs, testSecret, addr) }()
	for i := 0; i < 2; i++ {
		select {
		case <-connected:
		case got := <-done:
			t.Fatalf("the start did not wait for the exit: %q", got)
		case <-time.After(5 * time.Second):
			t.Fatal("the carriers did not connect")
		}
	}
	time.Sleep(300 * time.Millisecond) // well into the wait for the answer

	began := time.Now()
	CancelStart()
	if got := within(t, time.Second, "the cancelled start", done); got != errStartCancelled.Error() {
		t.Fatalf("the cancelled start answered %q", got)
	}
	t.Logf("gave up in %v", time.Since(began))
	if log := ReadLogs(); strings.Contains(log, "handshake not complete") {
		t.Fatalf("a cancelled start was diagnosed as a silent exit:\n%s", log)
	}
}
