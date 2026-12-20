package transport

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"testing"
	"time"
)

type knowsUrgent bool

func (k knowsUrgent) WantsUrgent() bool { return bool(k) }

// tcpPacket is an IPv4 TCP segment of the flow that port stands for.
func tcpPacket(port uint16, flags byte, payload []byte) []byte {
	p := append(testIPv4(40, 6), payload...)
	binary.BigEndian.PutUint16(p[2:4], uint16(len(p)))
	binary.BigEndian.PutUint16(p[20:22], port)
	p[32], p[33] = 5<<4, flags
	return p
}

const tcpACK, tcpPush, tcpSYN = 0x10, 0x08, 0x02

// Whatever the lanes lose, double and reorder, every packet comes up once, and
// those of a flow in the order they were sent - also while the flow turns from
// an exchange into a transfer and back. The ordinary frames keep the order of
// the queue. Every other time the queue drops some of them for their age.
func TestUrgentKeepsTheOrderOfEveryFlow(t *testing.T) {
	const flows = 6
	var early, turned, overtook, dropped uint64
	for seed := int64(1); seed <= 12; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		var mu sync.Mutex
		var got [][]byte
		s := &StripedTransport{cb: func(b []byte) { mu.Lock(); got = append(got, bytes.Clone(b)); mu.Unlock() }}
		stop := make(chan struct{})
		r := newReorderBuffer(s.deliverPiece, stop)
		q := sender{codelTarget: time.Hour, giveUp: time.Hour}
		if seed%2 == 0 {
			q.codelTarget, q.codelInterval = 100*time.Millisecond, 100*time.Millisecond
		}
		q.init()
		for i := range 3 {
			q.lane[i].noPace = true
		}
		sorter := flowSorter{carrier: knowsUrgent(true)}
		start := time.Now().Add(time.Hour) // the frames in the queue are stamped anew

		// A frame is [flow][its number in the flow][1: an ordinary frame][its
		// number among those], inside a TCP segment.
		var left, number [flows]int
		var pause [flows]time.Time
		ordinary, sent := 0, 0
		send := func(flow int, now time.Time) {
			body := make([]byte, 10+rnd.Intn(1390))
			rnd.Read(body[10:])
			body[0] = byte(flow)
			binary.BigEndian.PutUint32(body[1:], uint32(number[flow]))
			number[flow]++
			sent++
			p := tcpPacket(uint16(1000+flow), tcpACK|tcpPush, body)
			u, ok := sorter.sort(p, extractFlowKeyBytes(p), now)
			switch {
			case !ok:
				p[45] = 1
				binary.BigEndian.PutUint32(p[46:], uint32(ordinary))
				ordinary++
				q.enqueueAs(p, nil)
			case u.InTurn:
				turned++
				q.enqueueAs(p, &u)
				if q.inTurn[u.Stream] == 0 {
					overtook++
				}
			default:
				q.enqueueAs(p, &u)
			}
			for _, queue := range [][]queuedFrame{q.queue, q.fast} {
				for i := range queue {
					if queue[i].at.Before(start) {
						queue[i].at = now
					}
				}
			}
			left[flow] -= len(p)
		}

		type onWire struct {
			at time.Time
			b  []byte
		}
		var wire []onWire
		now := start
		for step := 0; ; step++ {
			now = now.Add(time.Duration(1+rnd.Intn(12)) * time.Millisecond)
			if now.Sub(start) < 12*time.Second {
				for f := range flows {
					if left[f] <= 0 && now.After(pause[f]) {
						left[f] = 1 + rnd.Intn(12<<10)
						if f < 2 {
							left[f] = 1 + rnd.Intn(300<<10)
						}
						pause[f] = now.Add(time.Duration(rnd.Intn(2500)) * time.Millisecond)
					}
					for n := rnd.Intn(5); n > 0 && left[f] > 0; n-- {
						send(f, now)
					}
				}
			} else if q.low == q.seq+1 && len(q.queue)+len(q.fast) == 0 && q.cur == nil {
				break
			} else if step > 100_000 {
				t.Fatalf("seed %d: still %d pieces to go", seed, q.seq+1-q.low)
			}
			for lane := range 3 {
				for _, b := range q.pull(lane, rnd.Intn(5), now) {
					if rnd.Intn(100) < 30 {
						continue
					}
					for n := 1 + btoi(rnd.Intn(100) < 5); n > 0; n-- {
						wire = append(wire, onWire{now.Add(time.Duration(20+rnd.Intn(100)) * time.Millisecond), b})
					}
				}
			}
			wire = slices.DeleteFunc(wire, func(w onWire) bool {
				if w.at.After(now) {
					return false
				}
				if w.b[0] == stripeMagic {
					r.push(binary.BigEndian.Uint32(w.b[1:]), binary.BigEndian.Uint32(w.b[5:]), bytes.Clone(w.b[stripeHeader:]))
				}
				return true
			})
			if r.started && rnd.Intn(3) == 0 {
				q.onAck(r.ackFrame(), now)
			}
			q.detectLoss(now)
		}

		sent -= int(q.codelDrops)
		dropped += q.codelDrops
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			mu.Lock()
			n := len(got)
			mu.Unlock()
			if n >= sent || time.Now().After(end) {
				break
			}
		}
		close(stop)
		mu.Lock()
		if len(got) != sent {
			t.Fatalf("seed %d: %d packets came up, %d were sent", seed, len(got), sent)
		}
		var next [flows]int // with as many as were sent, rising numbers leave no gap but the dropped ones
		ordinary = 0
		for _, p := range got {
			body := p[40:]
			if f, n := body[0], int(binary.BigEndian.Uint32(body[1:])); n < next[f] {
				t.Fatalf("seed %d: flow %d: packet %d came up after %d", seed, f, n, next[f]-1)
			} else {
				next[f] = n + 1
			}
			if body[5] == 1 {
				if n := int(binary.BigEndian.Uint32(body[6:])); n < ordinary {
					t.Fatalf("seed %d: ordinary frame %d came up after %d", seed, n, ordinary-1)
				} else {
					ordinary = n + 1
				}
			}
		}
		mu.Unlock()
		early += r.fedCount()
	}
	t.Logf("%d frames went up ahead of their turn, %d times a transfer became an exchange (%d of them past the queue), %d frames dropped",
		early, turned, overtook, dropped)
	if early == 0 || turned == 0 || overtook == 0 || overtook == turned || dropped == 0 {
		t.Error("the test did not reach what it is for")
	}
}

// urgentPiece is a piece of an urgent frame: after seqs before its frame the
// stream's frame before it ended (0: it waits for none).
func urgentPiece(after uint16, flag byte, b ...byte) []byte {
	return append(binary.BigEndian.AppendUint16([]byte{pieceFast | flag}, after), b...)
}

func TestUrgentFrameGoesPastAHole(t *testing.T) {
	s, heard := heardBy(t)
	defer s.Stop()
	up := func(want string) {
		t.Helper()
		if got := heard(len(want)); string(got) != want {
			t.Fatalf("came up %q, want %q", got, want)
		}
	}
	s.ro.push(11, 10, []byte{0, 'b'})         // 10 is missing: waits its turn
	s.ro.push(12, 10, urgentPiece(0, 0, 'C')) // waits for nothing
	s.ro.push(14, 10, urgentPiece(1, 0, 'E')) // waits for 13
	s.ro.push(12, 10, urgentPiece(0, 0, 'C')) // a copy
	up("C")
	s.ro.push(13, 10, urgentPiece(1, 0, 'D'))
	up("CDE")
	s.ro.push(10, 10, []byte{0, 'a'})
	s.ro.push(15, 10, []byte{0, 'f'})
	up("CDEabf")
	if ack := s.ro.ackFrame(); binary.BigEndian.Uint32(ack[1:]) != 16 || ack[9] != 0 {
		t.Fatalf("after all of it the ack is % x", ack)
	}

	// A frame in three pieces goes up whole, and after the one of its stream
	// that was an ordinary frame (17) and waits for 16. So does one of another
	// stream (22). Neither waits for 18.
	s.ro.push(21, 16, urgentPiece(0, pieceCont, 'I'))
	s.ro.push(17, 16, []byte{0, 'h'})
	s.ro.push(19, 16, urgentPiece(2, pieceMore, 'J'))
	s.ro.push(22, 16, urgentPiece(5, 0, 'L'))
	s.ro.push(20, 16, urgentPiece(0, pieceCont|pieceMore, 'K'))
	up("CDEabf")
	s.ro.push(16, 16, []byte{0, 'g'})
	if got := heard(10); string(got) != "CDEabfghJL" && string(got) != "CDEabfghLJ" {
		t.Fatalf("came up %q", got)
	}
	s.ro.push(18, 16, []byte{0, 'i'})
	if got := heard(11); len(got) != 11 || got[10] != 'i' {
		t.Fatalf("came up %q", got)
	}

	// What the sender gives up on (23) is waited for no longer.
	s.ro.push(25, 23, urgentPiece(2, 0, 'M'))
	if got := heard(12); len(got) != 11 {
		t.Fatalf("came up %q: 23 is still missing", got)
	}
	s.ro.push(27, 24, []byte{0, 'n'})
	if got := heard(12); len(got) != 12 || got[11] != 'M' {
		t.Fatalf("came up %q: 23 was given up on", got)
	}
	if got := heard(13); len(got) != 12 {
		t.Fatalf("came up %q: 24 is still missing", got)
	}
}

// The start of an exchange goes ahead of what waits, but not of its own stream.
func TestUrgentFramesWaitInOrder(t *testing.T) {
	var q sender
	q.init()
	q.enqueue([]byte("z"))
	q.enqueueAs([]byte("a"), &Urgent{Stream: 1})
	q.enqueueAs([]byte("b"), &Urgent{Stream: 2})
	q.enqueueAs([]byte("c"), &Urgent{Stream: 1, Spare: true})
	q.enqueueAs([]byte("d"), &Urgent{Stream: 3, Spare: true})
	q.enqueueAs([]byte("e"), &Urgent{Stream: 2, InTurn: true})
	q.enqueueAs([]byte("f"), &Urgent{Stream: 2, Spare: true}) // behind e
	var got []byte
	for {
		f, ok := q.dequeue(time.Now())
		if !ok {
			break
		}
		got = append(got, f.b...)
	}
	if string(got) != "acdbzef" {
		t.Fatalf("they leave in the order %q", got)
	}
	if len(q.inTurn) != 0 || q.fastBytes != 0 || q.queueBytes != 0 {
		t.Fatalf("left behind: %v, %d and %d bytes", q.inTurn, q.fastBytes, q.queueBytes)
	}
}

// A frame that has to go in its turn and is dropped in the queue: the next one
// of its stream waits for what came before it all the same.
func TestUrgentWaitsBehindADroppedFrame(t *testing.T) {
	q := sender{codelTarget: time.Second, codelInterval: time.Second}
	q.init()
	now := time.Now()
	q.enqueue([]byte("ordinary"))
	q.enqueueAs([]byte("dropped"), &Urgent{Stream: 1, InTurn: true})
	q.enqueue(make([]byte, 8000))
	next := func() []byte {
		p := q.nextPiece(now)
		q.seq++
		return p
	}
	next()
	before := q.seq
	now = now.Add(time.Minute)
	q.codel = codelState{dropping: true, firstAbove: now, dropNext: now}
	next()
	if q.codelDrops != 1 || len(q.inTurn) != 0 {
		t.Fatalf("%d frames dropped, in their turn: %v", q.codelDrops, q.inTurn)
	}
	q.enqueueAs([]byte("next"), &Urgent{Stream: 1})
	for q.cur != nil {
		next()
	}
	p := next()
	if !isUrgent(p) || string(p[pieceFastHeader:]) != "next" {
		t.Fatalf("% x is not the urgent frame", p)
	}
	if after := uint32(binary.BigEndian.Uint16(p[1:])); q.seq-after != before {
		t.Fatalf("piece %d waits for %d, not for %d", q.seq, q.seq-after, before)
	}
}

// The far side has to say that it knows urgent frames. An older build does not,
// and what it is told itself reads as before.
func TestUrgentNeedsAFarSideThatKnowsIt(t *testing.T) {
	for _, on := range []bool{true, false} {
		a, b := &lossyLane{}, &lossyLane{}
		a.peer, b.peer = b, a
		s := NewStripedTransport([]Transport{a})
		defer s.Stop()
		s.SetOptions(StripeOptions{Urgent: on})
		urgent := func() bool {
			t.Helper()
			if err := s.SendUrgent([]byte("x"), Urgent{Stream: 1}); err != nil {
				t.Fatal(err)
			}
			out := s.snd.pull(0, 1, time.Now())
			if len(out) != 1 {
				t.Fatalf("pulled %d pieces", len(out))
			}
			if went := isUrgent(out[0][stripeHeader:]); went != s.WantsUrgent() {
				t.Fatalf("went as urgent: %v, wanted: %v", went, s.WantsUrgent())
			}
			return s.WantsUrgent()
		}
		says := func(ctl string) { s.onLane(0, append([]byte{stripeCtlMagic}, ctl...)) }
		if urgent() {
			t.Fatal("before the far side has said a word")
		}
		says(`{"watch":["a"],"urgent":true}`)
		if urgent() != on {
			t.Fatalf("the option is %v and the far side knows urgent frames", on)
		}
		says(`{"watch":["a"]}`)
		if urgent() {
			t.Fatal("the far side is an older build now")
		}
	}
	if b, _ := json.Marshal(stripeCtl{Watch: []string{"a"}}); string(b) != `{"watch":["a"]}` {
		t.Fatalf("without the option the far side is told %s", b)
	}
}

// The start of an exchange goes out on several lanes at once, whatever waits.
// The rest of it gets one copy, in the room the data leaves, and a bare ACK
// none. The copies end with the ack.
func TestUrgentCopies(t *testing.T) {
	now := time.Now()
	sends := func(u Urgent, room, backlog int) (n int) {
		var q sender
		q.init()
		for i := range 4 {
			q.lane[i].noPace = true
		}
		for range backlog {
			q.enqueue(make([]byte, 1000))
		}
		q.enqueueAs([]byte("urgent"), &u)
		for i := range 4 {
			for _, b := range q.pull(i, room, now) {
				if isUrgent(b[stripeHeader:]) {
					n++
				}
			}
		}
		r := newReorderBuffer(func([]byte, bool) {}, nil)
		for s := q.low; !seqBefore(q.seq, s); s++ {
			r.push(s, s, []byte{0})
		}
		q.onAck(r.ackFrame(), now.Add(100*time.Millisecond))
		for i := range 4 {
			for _, b := range q.pull(i, 8, now.Add(time.Second)) {
				if isUrgent(b[stripeHeader:]) {
					t.Errorf("%+v: sent again after the ack", u)
				}
			}
		}
		return n
	}
	for _, c := range []struct {
		u             Urgent
		room, backlog int
		want          int
	}{
		{Urgent{Stream: 1, Spare: true}, 1, 100, spareLanes},
		{Urgent{Stream: 1}, 1, 100, 1},
		{Urgent{Stream: 1}, 4, 0, urgentLanes},
		{Urgent{Stream: NoStream}, 4, 0, 1},
	} {
		if n := sends(c.u, c.room, c.backlog); n != c.want {
			t.Errorf("%+v, room for %d a tick, %d frames waiting: went out %d times, want %d", c.u, c.room, c.backlog, n, c.want)
		}
	}
}

// Exchanges go first, but enough of them to fill the lanes do not stop the
// transfers.
func TestTransfersKeepAShareBesideUrgentFrames(t *testing.T) {
	var q sender
	q.init()
	for range 400 {
		q.enqueue(make([]byte, 4000))
	}
	time.Sleep(time.Millisecond)
	for i := range 400 {
		q.enqueueAs(make([]byte, 1000), &Urgent{Stream: uint16(i)})
	}
	var fast, all int
	for range 200 {
		f, ok := q.dequeue(time.Now())
		if !ok {
			t.Fatal("the queue is empty")
		}
		all += len(f.b)
		if f.urgent.fast() {
			fast += len(f.b)
		}
	}
	if share := float64(fast) / float64(all); share < 0.7 || share > 0.8 {
		t.Fatalf("urgent frames took %.0f%% of the bytes, want about 75%%", share*100)
	}
}

func TestFlowSorter(t *testing.T) {
	f := flowSorter{carrier: knowsUrgent(true)}
	now := time.Now()
	sort := func(p []byte) (Urgent, bool) { return f.sort(p, extractFlowKeyBytes(p), now) }

	if u, ok := sort(tcpPacket(1, tcpSYN, nil)); !ok || !u.Spare || u.InTurn || u.Stream >= urgentStreams {
		t.Fatalf("a SYN: %+v, %v", u, ok)
	}
	if u, ok := sort(tcpPacket(1, tcpACK, nil)); !ok || u.Spare || u.Stream != NoStream {
		t.Fatalf("a bare ACK: %+v, %v", u, ok)
	}
	// A transfer: the first packets have copies, the first 64 KB are urgent.
	spare, urgent := 0, 0
	packet := tcpPacket(2, tcpACK, make([]byte, 1360))
	for range 100 {
		u, ok := sort(packet)
		spare, urgent = spare+int(btoi(ok && u.Spare)), urgent+int(btoi(ok))
		if u.InTurn {
			t.Fatalf("a flow that grows goes in turn: %+v", u)
		}
	}
	if spare != 3 || urgent != 47 {
		t.Fatalf("of 100 packets %d had copies and %d were urgent, want 3 and 47", spare, urgent)
	}
	// It stays one as long as it sends...
	for range 100 {
		now = now.Add(10 * time.Millisecond) // 140 KB/s
		if _, ok := sort(packet); ok {
			t.Fatal("a transfer of 140 KB/s became an exchange")
		}
	}
	// ...and after a pause begins a new exchange, behind what it has sent.
	now = now.Add(urgentPause)
	if u, ok := sort(packet); !ok || !u.InTurn || !u.Spare {
		t.Fatalf("after a pause: %+v, %v", u, ok)
	}
	if u, ok := sort(packet); !ok || u.InTurn {
		t.Fatalf("the packet after that: %+v, %v", u, ok)
	}
	// A stream of small packets is urgent all along, but has copies only at its start.
	spare = 0
	for range 500 {
		now = now.Add(20 * time.Millisecond)
		p := testIPv4(100, 17)
		u, ok := sort(p)
		if !ok {
			t.Fatal("50 small packets a second are taken for a transfer")
		}
		spare += int(btoi(u.Spare))
	}
	if spare > 50 {
		t.Fatalf("%d of 500 small packets had copies", spare)
	}
	f.carrier = knowsUrgent(false)
	if _, ok := sort(tcpPacket(3, tcpSYN, nil)); ok {
		t.Fatal("urgent, though the carrier does not want it")
	}
}

// watchedLane and watchedLanes are lanes that tell the far side what they hear.
type watchedLane struct {
	*lossyLane
	id string
}

func (l watchedLane) LaneID() string { return l.id }

type watchedLanes []string

func (w watchedLanes) NewLane() Transport { return nil }
func (w watchedLanes) SetGrowHook(func()) {}
func (w watchedLanes) Watching() []string { return w }

// Two sessions over a stripe that loses a fifth of its pieces: urgent frames
// run once both sides have them on, every packet arrives, in order within its
// flow, and with a side that knows none they stay ordinary.
func TestSessionSendsUrgentFrames(t *testing.T) {
	for _, both := range []bool{true, false} {
		t.Run(fmt.Sprintf("both know them %v", both), func(t *testing.T) {
			var lanes [2][]Transport
			var ids [2]watchedLanes
			for i := range 3 {
				a := &lossyLane{loss: 0.2, delay: 15 * time.Millisecond, rnd: rand.New(rand.NewSource(int64(i + 1)))}
				b := &lossyLane{loss: 0.2, delay: 15 * time.Millisecond, rnd: rand.New(rand.NewSource(int64(i + 100)))}
				a.peer, b.peer = b, a
				for side, l := range []*lossyLane{a, b} {
					id := fmt.Sprintf("%d-%d", side, i)
					lanes[side] = append(lanes[side], watchedLane{l, id})
					ids[side] = append(ids[side], id)
				}
			}
			var stripes [2]*StripedTransport
			var sessions [2]*Session
			for side := range 2 {
				stripes[side] = NewStripedTransportAuto(lanes[side], ids[1-side], 3, false)
				stripes[side].SetOptions(StripeOptions{Urgent: both || side == 0, CodelTarget: time.Minute})
				s, err := NewSession(testParams, side == 1)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.AddTransport("telemost", stripes[side], testSessionSecret, testSessionCtx, 100); err != nil {
					t.Fatal(err)
				}
				sessions[side] = s
				t.Cleanup(func() { _ = s.Stop() })
			}
			client, exit := sessions[0], sessions[1]
			var mu sync.Mutex
			next := map[uint16]uint32{}
			arrived, wrong := 0, ""
			exit.Receive(func(p []byte) {
				mu.Lock()
				defer mu.Unlock()
				port, n := binary.BigEndian.Uint16(p[20:]), binary.BigEndian.Uint32(p[40:])
				if n != next[port] && wrong == "" {
					wrong = fmt.Sprintf("flow %d: packet %d came up in place of %d", port, n, next[port])
				}
				next[port] = n + 1
				arrived++
			})
			startPair(t, client, exit)
			eventually(t, "both sides to hear what the other knows", func() bool {
				for _, s := range stripes {
					s.watchMu.Lock()
					heard := s.watched != nil
					s.watchMu.Unlock()
					if !heard {
						return false
					}
				}
				return true
			})
			if client.links["telemost"].sorter.carrier.WantsUrgent() != both {
				t.Fatalf("the client wants urgent frames: %v", !both)
			}
			const packets = 300
			for n := range packets {
				for port := range uint16(4) { // port 0 is a transfer, the others are exchanges
					body := binary.BigEndian.AppendUint32(nil, uint32(n))
					if port == 0 {
						body = append(body, make([]byte, 1100)...)
					}
					if err := client.Send(tcpPacket(port, tcpACK|tcpPush, body)); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(time.Millisecond)
			}
			for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
				mu.Lock()
				n := arrived
				mu.Unlock()
				if n == 4*packets {
					break
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if arrived != 4*packets || wrong != "" {
				t.Fatalf("%d of %d packets arrived; %s", arrived, 4*packets, wrong)
			}
			st := stripes[0].snd.snapshot()
			t.Logf("urgent pieces %d, copies %d, gone up early %d", st.urgent, st.urgentCopied, stripes[1].ro.fedCount())
			if (st.urgent > 0) != both || (stripes[1].ro.fedCount() > 0) != both {
				t.Fatalf("urgent pieces sent: %d, gone up early: %d", st.urgent, stripes[1].ro.fedCount())
			}
		})
	}
}
