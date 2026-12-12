package transport

import (
	"testing"
	"time"
)

// signingInWire is a carrier in the middle of a sign-in its service does not
// answer: Start returns only once it is let go, whatever else happens.
type signingInWire struct {
	startCountingWire
	entered, letGo chan struct{}
}

func newSigningInWire() *signingInWire {
	return &signingInWire{entered: make(chan struct{}), letGo: make(chan struct{})}
}

func (w *signingInWire) Start() error {
	w.starts.Add(1)
	close(w.entered)
	<-w.letGo
	return nil
}

func startInBackground(s *Session) chan error {
	done := make(chan error, 1)
	go func() { done <- s.Start() }()
	return done
}

func waitForError(t *testing.T, what string, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("%s reported success", what)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("%s is still waiting", what)
	}
}

// An exit that does not answer keeps Start waiting for the whole handshake
// timeout; Stop ends that wait at once.
func TestSessionStopEndsTheWaitForTheExit(t *testing.T) {
	client, _, _, _ := linkedSessions(t, "direct", "yandex") // the exit is never started
	client.handshakeTimeout = time.Minute
	done := startInBackground(client)
	eventually(t, "the client to say hello", func() bool { return client.cntHelloSent.Load() > 0 })

	_ = client.Stop()
	waitForError(t, "Start", done)
}

// Stop while a carrier is signing in: the ones after it are not started for a
// session that is over, and the one signing in is stopped as soon as it is done.
func TestSessionStoppedDuringASignInStartsNoOtherCarrier(t *testing.T) {
	client, err := NewSession(testParams, false)
	if err != nil {
		t.Fatal(err)
	}
	first, second := newSigningInWire(), &startCountingWire{}
	if err := client.AddTransport("slow", first, testSessionSecret, testSessionCtx, 100); err != nil {
		t.Fatal(err)
	}
	if err := client.AddTransport("other", second, testSessionSecret, testSessionCtx, 50); err != nil {
		t.Fatal(err)
	}
	done := startInBackground(client)
	<-first.entered

	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = client.Stop() }()
	eventually(t, "Stop to be noticed", client.isStopped)
	close(first.letGo)

	waitForError(t, "Start", done)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return once the sign-in was over")
	}
	if n := second.starts.Load(); n != 0 {
		t.Fatalf("the second carrier was started %d times for a stopped session", n)
	}
	if n := first.stops(); n != 1 {
		t.Fatalf("the carrier that was signing in was stopped %d times, want 1", n)
	}
}

// A carrier that is up goes off the air as soon as Stop is called, even while
// another one is still signing in and keeps Stop from returning.
func TestSessionStopTakesTheLiveCarriersDownFirst(t *testing.T) {
	client, err := NewSession(testParams, false)
	if err != nil {
		t.Fatal(err)
	}
	live, slow := make([]*startCountingWire, 4), newSigningInWire()
	for i := range live {
		live[i] = &startCountingWire{}
		if err := client.AddTransport(string(rune('a'+i)), live[i], testSessionSecret, testSessionCtx, 100-i); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.AddTransport("slow", slow, testSessionSecret, testSessionCtx, 10); err != nil {
		t.Fatal(err)
	}
	done := startInBackground(client)
	<-slow.entered

	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = client.Stop() }()
	for i, w := range live {
		eventually(t, "live carrier "+string(rune('a'+i))+" to be stopped", func() bool { return w.stops() == 1 })
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned although a carrier is still signing in")
	default:
	}
	close(slow.letGo)
	waitForError(t, "Start", done)
	<-stopped
}
