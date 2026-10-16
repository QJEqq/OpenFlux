package transport

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestReorderBufferOrderAndSkip(t *testing.T) {
	old := holeDeadline
	holeDeadline = 100 * time.Millisecond
	defer func() { holeDeadline = old }()
	var mu sync.Mutex
	var got []byte
	r := newReorderBuffer(func(b []byte, _ bool) { mu.Lock(); got = append(got, b[0]); mu.Unlock() }, nil)
	done := make(chan struct{})
	defer close(done)
	go r.run(done)

	r.push(10, 10, []byte{10})
	r.push(12, 10, []byte{12}) // 11 missing
	r.push(11, 10, []byte{11}) // fills hole
	r.push(14, 10, []byte{14}) // 13 never arrives -> skipped after timeout
	time.Sleep(500 * time.Millisecond)
	r.push(13, 10, []byte{13}) // late, dropped
	r.push(15, 10, []byte{15})
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	want := []byte{10, 11, 12, 14, 15}
	if string(got) != string(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	d, sk, late, _, _ := r.snapshot()
	_ = d
	if d != 5 || sk != 1 || late != 1 {
		t.Fatalf("delivered=%d skipped=%d late=%d", d, sk, late)
	}
}

// lossyLane is one end of an in-memory lane that drops a fraction of what it
// sends and delivers the rest in order after a small delay.
type lossyLane struct {
	peer  *lossyLane
	loss  float64
	delay time.Duration
	rnd   *rand.Rand
	mu    sync.Mutex
	cb    func([]byte)
	once  sync.Once
	wire  chan lossyPkt
}

type lossyPkt struct {
	at time.Time
	b  []byte
}

func (l *lossyLane) Start() error {
	l.once.Do(func() {
		l.wire = make(chan lossyPkt, 1<<16)
		go func() {
			for p := range l.wire {
				time.Sleep(time.Until(p.at))
				l.peer.mu.Lock()
				cb := l.peer.cb
				l.peer.mu.Unlock()
				if cb != nil {
					cb(p.b)
				}
			}
		}()
	})
	return nil
}
func (l *lossyLane) Stop() error { return nil }
func (l *lossyLane) Send(b []byte) error {
	l.mu.Lock()
	drop := l.rnd.Float64() < l.loss
	l.mu.Unlock()
	if drop {
		return nil
	}
	l.wire <- lossyPkt{at: time.Now().Add(l.delay), b: append([]byte(nil), b...)}
	return nil
}
func (l *lossyLane) Receive(cb func([]byte)) { l.mu.Lock(); l.cb = cb; l.mu.Unlock() }
func (l *lossyLane) IsConnected() bool       { return true }
func (l *lossyLane) Stats() TransportStats   { return TransportStats{Connected: true} }

func TestStripedARQRecoversLoss(t *testing.T) {
	old := codelTarget
	codelTarget = time.Minute // this is about retransmission, not queue management
	defer func() { codelTarget = old }()
	const lanes, frames = 3, 3000
	var aLanes, bLanes []Transport
	for i := 0; i < lanes; i++ {
		a := &lossyLane{loss: 0.25, delay: 30 * time.Millisecond, rnd: rand.New(rand.NewSource(int64(i + 1)))}
		b := &lossyLane{loss: 0.25, delay: 30 * time.Millisecond, rnd: rand.New(rand.NewSource(int64(i + 100)))}
		a.peer, b.peer = b, a
		aLanes, bLanes = append(aLanes, a), append(bLanes, b)
	}
	A, B := NewStripedTransport(aLanes), NewStripedTransport(bLanes)
	var mu sync.Mutex
	var got []uint32
	B.Receive(func(p []byte) { mu.Lock(); got = append(got, binary.BigEndian.Uint32(p)); mu.Unlock() })
	if err := A.Start(); err != nil {
		t.Fatal(err)
	}
	if err := B.Start(); err != nil {
		t.Fatal(err)
	}
	defer A.Stop()
	defer B.Stop()
	for i := 0; i < frames; i++ {
		p := make([]byte, 100)
		binary.BigEndian.PutUint32(p, uint32(i))
		if err := A.Send(p); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= frames {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(got); i++ {
		if got[i] <= got[i-1] {
			t.Fatalf("out of order at %d: %d after %d", i, got[i], got[i-1])
		}
	}
	if len(got) != frames {
		t.Fatalf("delivered %d of %d with 25%% loss per lane; %+v", len(got), frames, A.snd.snapshot())
	}
	st := A.snd.snapshot()
	_, _, late, _, _ := B.ro.snapshot()
	t.Logf("delivered %d/%d, rtx=%d (by timeout %d), duplicates at the receiver=%d, acks sent=%d", len(got), frames, st.rtx, st.rtxTimeout, late, B.ackSent.Load())
}

// The sender reads an ack right: what it lists as missing is resent once a
// later piece of the same lane is acked, the rest is done with.
func TestStripedAckMarksLossByLaneOrder(t *testing.T) {
	var q sender
	q.init()
	now := time.Now()
	for i := 0; i < 6; i++ {
		q.enqueue([]byte{byte(i)})
	}
	first := q.seq + 1
	if out := q.pull(0, 3, now); len(out) != 3 { // seqs first..first+2 on lane 0
		t.Fatalf("pulled %d", len(out))
	}
	if out := q.pull(1, 3, now); len(out) != 3 { // first+3..first+5 on lane 1
		t.Fatalf("pulled %d", len(out))
	}
	// The receiver has first, first+2 (lane 0) and first+3 (lane 1): it
	// misses first+1 (lane 0, a later lane-0 piece arrived: lost) and
	// first+4, first+5 (lane 1, nothing later arrived: maybe in flight).
	r := newReorderBuffer(func([]byte, bool) {}, nil)
	for _, d := range []uint32{0, 2, 3} {
		r.push(first+d, first, []byte{0})
	}
	ack := r.ackFrame()
	if n := ack[9]; n != 1 {
		t.Fatalf("ack lists %d missing runs, want 1: % x", n, ack)
	}
	if !q.onAck(ack, now.Add(time.Millisecond)) {
		t.Fatal("no retransmission queued")
	}
	if len(q.rtxQ) != 1 || q.rtxQ[0] != first+1 {
		t.Fatalf("rtxQ=%v want [%d]", q.rtxQ, first+1)
	}
	if q.low != first+1 {
		t.Fatalf("low=%d want %d", q.low, first+1)
	}
	// Past the timeout the lane-1 tail is resent too.
	q.detectLoss(now.Add(time.Second))
	if len(q.rtxQ) != 3 {
		t.Fatalf("rtxQ=%v after the timeout", q.rtxQ)
	}
	// A stale ack from before a restart is ignored.
	stale := append([]byte(nil), ack...)
	binary.BigEndian.PutUint32(stale[1:], first+1_000_000)
	binary.BigEndian.PutUint32(stale[5:], first+1_000_005)
	if q.onAck(stale, now) || q.low != first+1 {
		t.Fatal("stale ack applied")
	}
}

// A receiver that sees seqs from a restarted sender starts over instead of
// dropping them as late.
func TestReorderBufferResyncsOnRestart(t *testing.T) {
	var mu sync.Mutex
	var got []byte
	r := newReorderBuffer(func(b []byte, _ bool) { mu.Lock(); got = append(got, b[0]); mu.Unlock() }, nil)
	r.push(1_000_000, 1_000_000, []byte{1})
	r.push(1_000_001, 1_000_000, []byte{2})
	r.push(5, 5, []byte{3}) // the sender restarted at a random seq
	r.push(6, 5, []byte{4})
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if string(got) != string([]byte{1, 2, 3, 4}) {
		t.Fatalf("got %v", got)
	}
}

// A receiver whose first arrival is not the sender's first piece still waits
// for the earlier ones (the low mark in every piece tells it where to start).
func TestReorderBufferStartsAtSenderLow(t *testing.T) {
	var mu sync.Mutex
	var got []byte
	r := newReorderBuffer(func(b []byte, _ bool) { mu.Lock(); got = append(got, b[0]); mu.Unlock() }, nil)
	r.push(101, 100, []byte{2}) // 100 was lost on the way
	r.push(102, 100, []byte{3})
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	if len(got) != 0 {
		t.Fatalf("delivered %v before the first piece", got)
	}
	mu.Unlock()
	r.push(100, 100, []byte{1}) // its retransmission
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if string(got) != string([]byte{1, 2, 3}) {
		t.Fatalf("got %v", got)
	}
}

// Pieces of the run the sender has replaced - still on their way, or shown
// again by the carrier - do not bring that run back: going back and forth threw
// away what the new one had sent. Once the new run has been silent for long,
// the old one counts again (another device with the same key).
func TestReorderBufferIgnoresTheReplacedRun(t *testing.T) {
	var mu sync.Mutex
	var got []byte
	restarts := 0
	r := newReorderBuffer(func(b []byte, _ bool) { mu.Lock(); got = append(got, b[0]); mu.Unlock() }, nil)
	r.onRestart = func() { restarts++ }
	r.push(1_000_000, 1_000_000, []byte{1})
	r.push(6, 5, []byte{3}) // a new run; its first piece is still to come
	r.push(1_000_001, 1_000_000, []byte{9})
	r.push(999_999, 999_990, []byte{9})
	r.push(5, 5, []byte{2})
	r.push(2_000_000, 2_000_000, []byte{4}) // a third one
	r.push(1_000_002, 1_000_000, []byte{9}) // the first again
	r.push(7, 5, []byte{9})                 // and the second
	r.push(2_000_001, 2_000_000, []byte{5})
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	if string(got) != string([]byte{1, 2, 3, 4, 5}) || restarts != 2 {
		t.Fatalf("got %v after %d restarts, want 1 2 3 4 5 after two", got, restarts)
	}
	mu.Unlock()
	if _, _, late, _, _ := r.snapshot(); late != 4 {
		t.Fatalf("late=%d, want the four stragglers", late)
	}

	r.mu.Lock()
	r.heard = r.heard.Add(-staleRunFor)
	r.mu.Unlock()
	r.push(1_000_003, 1_000_003, []byte{6})
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if string(got) != string([]byte{1, 2, 3, 4, 5, 6}) || restarts != 3 {
		t.Fatalf("got %v after %d restarts: the old run is not heard again", got, restarts)
	}
	// Only so many runs are remembered.
	for i := uint32(1); i <= 3*maxReplacedRuns; i++ {
		r.push(i*10_000_000, i*10_000_000, []byte{7})
	}
	if n := len(r.replaced); n != maxReplacedRuns {
		t.Fatalf("%d replaced runs remembered, want %d", n, maxReplacedRuns)
	}
}

// A receiver that begins in the middle of the sender's run starts at its low
// mark and may wait there for pieces acked to another receiver before it. The
// next low mark above them says they will not come.
func TestReorderBufferDoesNotWaitBelowTheLowMark(t *testing.T) {
	var mu sync.Mutex
	var got []byte
	r := newReorderBuffer(func(b []byte, _ bool) { mu.Lock(); got = append(got, b[0]); mu.Unlock() }, nil)
	check := func(want ...byte) {
		t.Helper()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if string(got) != string(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	r.push(20, 10, []byte{20})
	r.push(12, 10, []byte{12})
	check()
	r.push(21, 18, []byte{21}) // 10 to 17 are settled, 18 and 19 are not
	check(12)
	r.push(22, 22, []byte{22})
	check(12, 20, 21, 22)
	r.push(11, 10, []byte{11}) // late
	check(12, 20, 21, 22)
}

// When the peer restarts, what its previous run was owed is dropped: the new
// receiver is told to start at the next piece, and the lanes are free for it.
func TestSenderForgetsTheReplacedPeer(t *testing.T) {
	var q sender
	q.init()
	now := time.Now()
	q.lane[0].start(now)
	q.lane[0].noPace, q.lane[0].winOn = true, true
	for i := 0; i < 6; i++ {
		q.enqueue([]byte{byte(i)})
	}
	if out := q.pull(0, 4, now); len(out) != 4 {
		t.Fatalf("pulled %d", len(out))
	}
	q.detectLoss(now.Add(time.Minute / 10)) // some of them wait to be resent
	q.setAck([]byte{stripeAckMagic})
	q.forget()
	if q.low != q.seq+1 || q.laneInflight(0) != 0 || len(q.rtxQ) != 0 || len(q.queue) != 0 || q.queueBytes != 0 || q.ack != nil {
		t.Fatalf("low=%d seq=%d inflight=%d resends=%d queued=%d (%d bytes) ack=%v", q.low, q.seq, q.laneInflight(0), len(q.rtxQ), len(q.queue), q.queueBytes, q.ack)
	}
	q.enqueue([]byte("for the new one"))
	out := q.pull(0, 4, now.Add(time.Second))
	if len(out) != 1 {
		t.Fatalf("pulled %d pieces, want only the new one", len(out))
	}
	if seq, low := binary.BigEndian.Uint32(out[0][1:5]), binary.BigEndian.Uint32(out[0][5:9]); seq != low {
		t.Fatalf("piece %d tells the new receiver to start at %d", seq, low)
	}
}

// A sender whose receiver is gone resends a piece for a while, then gives it
// up and frees the window; its retry counter never wraps around.
func TestSenderGivesUpOnAGoneReceiver(t *testing.T) {
	var q sender
	q.init()
	now := time.Now()
	q.lane[0].start(now)
	q.lane[0].tokens = 10
	for i := 0; i < 3; i++ {
		q.enqueue([]byte{byte(i)})
	}
	if out := q.pull(0, 3, now); len(out) != 3 {
		t.Fatalf("pulled %d", len(out))
	}
	first := q.low
	e := &q.ring[first%txRingSize]
	e.tries = 255
	q.detectLoss(now.Add(time.Second))
	q.pull(0, 3, now.Add(time.Second))
	if e.tries != 255 {
		t.Fatalf("tries wrapped to %d", e.tries)
	}
	e.tries = 0 // as if it had wrapped: must not panic
	e.queued = false
	q.detectLoss(now.Add(2 * time.Second))
	q.detectLoss(now.Add(giveUpAfter + 2*time.Second))
	if q.low != q.seq+1 || q.gaveUp != 3 {
		t.Fatalf("low=%d seq=%d gaveUp=%d: the stale pieces still hold the window", q.low, q.seq, q.gaveUp)
	}
}

// Everything in flight is lost at once - the far end restarted, or the carrier
// was away - and the lanes' windows are full of it. The lanes still ask in turn
// with a piece each, ever more rarely, and the first answer lets the rest go
// out again. Before, nothing left until the pieces were given up on, 13 s on
// cups.
func TestSenderAsksPastALostWindow(t *testing.T) {
	const lanes = 8
	var q sender
	q.init()
	q.giveUp = time.Minute
	now := time.Now()
	for i := range q.lane { // as SetOptions does, the lanes not in use too
		q.lane[i].noPace, q.lane[i].winOn = true, true
	}
	ack := func(ps [][]byte) {
		var r reorderBuffer
		r.ring, r.out = make([]reorderSlot, reorderWindow), make(chan reorderOut, 8192)
		for _, p := range ps {
			r.push(binary.BigEndian.Uint32(p[1:5]), binary.BigEndian.Uint32(p[5:9]), p[stripeHeader:])
		}
		q.onAck(r.ackFrame(), now)
	}
	for i := range 2000 {
		q.enqueue([]byte{byte(i), byte(i >> 8)})
	}
	var ps [][]byte
	for i := range lanes { // the lanes work
		ps = append(ps, q.pull(i, 4, now)...)
	}
	now = now.Add(100 * time.Millisecond)
	ack(ps)
	for i := range lanes { // and then a whole window of each is lost
		for len(q.pull(i, 4, now)) > 0 {
		}
	}

	lost, rto := now, q.rto()
	var asked [][]byte
	var last int
	used := map[int]bool{}
	at := rto // when the next one is due
	woken := 0
	for ; now.Sub(lost) < 20*rto; now = now.Add(time.Millisecond) {
		if !q.detectLoss(now) {
			continue
		}
		woken++
		silence := now.Sub(lost)
		for range 3 { // a lane pulls again as soon as it has sent
			for i := range lanes {
				ps := q.pull(i, 4, now)
				if len(ps) == 0 {
					continue
				}
				if len(ps) > 1 || silence < at || silence > at+5*time.Millisecond {
					t.Fatalf("%d pieces after %s of silence, want one at %s", len(ps), silence, at)
				}
				at = silence * 8 / 7
				asked, last, used[i] = append(asked, ps...), i, true
			}
		}
	}
	if len(asked) < 20 || len(used) < lanes/2 || woken > 3*len(asked) {
		t.Fatalf("asked %d times on %d lanes, woken %d times", len(asked), len(used), woken)
	}
	ack(asked[len(asked)-1:])
	if n := len(q.pull(last, 20, now)); n != 20 {
		t.Fatalf("the far end answered, yet only %d pieces of 20 go out", n)
	}
}

// A sender whose receiver went away keeps sending its keepalives into the
// lanes for hours, and gives each up after a while. What it gave up on must
// not keep the lanes' windows full: the next receiver (the client connecting
// again) would get nothing from it while it still hears and acks that client.
func TestSenderLaneWindowFreesOnAGoneReceiver(t *testing.T) {
	var q sender
	q.init()
	now := time.Now()
	const lanes = 2
	for i := 0; i < lanes; i++ {
		q.lane[i].start(now)
		q.lane[i].noPace, q.lane[i].winOn = true, true
	}
	// A keepalive every ten seconds, nobody acking: a few hours' worth.
	for i := 0; i < 1000; i++ {
		q.enqueue([]byte{byte(i)})
		q.pull(i%lanes, 4, now)
		now = now.Add(10 * time.Second)
		q.detectLoss(now)
		for j := 0; j < lanes; j++ {
			q.pull(j, 4, now) // resends
		}
	}
	q.detectLoss(now.Add(giveUpAfter + time.Second))
	now = now.Add(giveUpAfter + time.Second)
	if q.low != q.seq+1 {
		t.Fatalf("low=%d seq=%d: pieces still in flight", q.low, q.seq)
	}
	q.enqueue([]byte("hello, new client"))
	sent := 0
	for j := 0; j < lanes; j++ {
		sent += len(q.pull(j, 4, now))
	}
	if sent == 0 {
		t.Fatalf("no lane sends a new piece after the receiver came back: inflight %d/%d, windows %.0f/%.0f",
			q.laneTx[0]-q.laneAck[0], q.laneTx[1]-q.laneAck[1], q.lane[0].win, q.lane[1].win)
	}
}

// A piece of our own that the carrier hands back is not a restarted peer. It
// was taken for one, and what the real peer sent next was then dropped as its
// previous run's for staleRunFor.
func TestStripeIgnoresItsOwnPieces(t *testing.T) {
	const mine, theirs = uint32(1000), uint32(2_000_000_000)
	for name, after := range map[string]int{"before the peer's": 0, "in the midst of the peer's": 20} {
		t.Run(name, func(t *testing.T) {
			s, heard := heardBy(t)
			s.snd.mu.Lock()
			s.snd.seq, s.snd.low = mine+3, mine+1 // three pieces sent
			s.snd.mu.Unlock()
			var want []byte
			for i := 0; i <= 40; i++ {
				if i > 0 {
					s.onLane(0, stripePiece(theirs+uint32(i), theirs+1, byte(i)))
					want = append(want, byte(i))
				}
				if i == after {
					s.onLane(0, stripePiece(mine+3, mine+1, 203))
					s.onLane(0, stripePiece(mine+2, mine+1, 202))
				}
			}
			s.onLane(0, stripePiece(3_000_000_000, 3_000_000_000, 41)) // a peer that did restart
			want = append(want, 41)
			if got := heard(len(want)); !bytes.Equal(got, want) {
				t.Fatalf("got %v, want the peer's pieces alone, 1 to 41", got)
			}
			if n := s.ownBack.Load(); n != 2 {
				t.Fatalf("%d of our own counted, want 2", n)
			}
		})
	}
}

// heardBy is a stripe and what it has handed on: one byte of each frame, once
// n of them are there or two seconds have passed.
func heardBy(t *testing.T) (*StripedTransport, func(n int) []byte) {
	t.Helper()
	var mu sync.Mutex
	var heard []byte
	s := NewStripedTransport([]Transport{&fakeTransport{}})
	s.Receive(func(b []byte) { mu.Lock(); heard = append(heard, b[0]); mu.Unlock() })
	return s, func(n int) []byte {
		for end := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			mu.Lock()
			b := bytes.Clone(heard)
			mu.Unlock()
			if len(b) >= n || time.Now().After(end) {
				return b
			}
		}
	}
}

// stripePiece is a frame that is whole in one piece, as it goes on the wire.
func stripePiece(seq, low uint32, frame ...byte) []byte {
	b := binary.BigEndian.AppendUint32([]byte{stripeMagic}, seq)
	b = append(binary.BigEndian.AppendUint32(b, low), 0)
	return append(b, frame...)
}

// A stripe made and stopped leaves nothing behind: the delivery goroutine of its reorder buffer used to wait on
// a channel nobody closed, holding the buffer's ring (and the stripe) for the life of the process.
func TestStoppedStripeIsReleased(t *testing.T) {
	runtime.GC()
	before := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		st := NewStripedTransport(nil)
		_ = st.Stop()
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("goroutines %d -> %d after 20 stripes were made and stopped", before, got)
	}
}

// A full out must not hold the reorder buffer's lock once the stripe has stopped.
func TestReorderBufferDoesNotBlockAfterStop(t *testing.T) {
	done := make(chan struct{})
	block := make(chan struct{})
	r := newReorderBuffer(func([]byte, bool) { <-block }, done)
	close(done)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for i := 0; i < 3*cap(r.out); i++ {
			r.push(uint32(i), 0, []byte{1})
		}
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("push blocked on a full out after the stripe stopped")
	}
	close(block)
}
