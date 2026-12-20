package transport

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"
	"time"
)

// Urgent frames: what a person waits for does not wait for a download.
//
// A stripe hands its pieces up in order, so everything behind a lost piece
// waits for the resend. The Telemost SFU loses a quarter to a third of what
// it forwards, and beside a download some hole is open at any moment: live
// (2026-12-16) a request of 2 KB took 0.6 s on a quiet link, 2.6 s beside a
// download and 7 s at worst.
//
// So over a carrier that asks for it (UrgentCarrier) the session sends the
// small exchanges as urgent frames. They go ahead of the queue; the far end
// hands one up as soon as it is whole and the frame of the same flow before it
// has gone up, whatever else is missing; and the first packets of an exchange
// go out on several lanes at once.
//
// What is urgent is told by flow, not by the size of a packet. A download has
// small packets too (the tail of every write), and one that overtook the
// segments before it would be answered with duplicate ACKs: the tunnel's TCP
// takes three of them for a loss and cuts the speed. A full-sized packet, on
// the other hand, may be the whole answer somebody waits for.
//
// The idea and the flag are those of OpenFluxTeam/OpenFlux db1c48e, where a
// packet goes ahead by its size, and only once data waits in the queue. A
// carrier over an SFU never has that queue: what holds a packet back is in
// flight.

// UrgentCarrier is an optional interface of a carrier that can have the session
// send small exchanges as urgent frames. It must be an UrgentSender. It is
// asked before every packet: the far side has to say first that it knows them.
type UrgentCarrier interface {
	WantsUrgent() bool
}

// UrgentSender is a transport that takes urgent frames.
type UrgentSender interface {
	SendUrgent(data []byte, u Urgent) error
}

// Urgent says how an urgent frame travels.
type Urgent struct {
	// Stream is the flow the frame belongs to: the far end keeps the order of
	// the frames of one stream. NoStream: the order does not matter.
	Stream uint16
	// Spare: worth copies on other lanes even when they are busy.
	Spare bool
	// InTurn: what the stream sent before went as ordinary frames, and this one
	// must not overtake them. The stream's next frames wait for this one.
	InTurn bool
}

// fast reports whether the frame goes ahead; nil is an ordinary frame.
func (u *Urgent) fast() bool { return u != nil && !u.InTurn }

const (
	urgentStreams = 1024 // flows share a stream when their hashes meet, which only ties their order
	// NoStream is the stream of a frame that waits for none.
	NoStream uint16 = 0xFFFF
)

var errNoUrgent = errors.New("the carrier takes no urgent frames")

// sendUrgent hands an urgent frame to t, or says that it takes none.
func sendUrgent(t Transport, data []byte, u Urgent) error {
	if s, ok := t.(UrgentSender); ok {
		return s.SendUrgent(data, u)
	}
	return errNoUrgent
}

// ---- the session: which packets are urgent ----

// flowSorter tells the exchanges of a link from its transfers: how much a
// flow has sent lately decides. A level of bytes per flow rises with what it
// sends and drains with time, so a transfer that has slowed down is an exchange
// again within seconds, and one that has paused for urgentPause at once: the
// next page comes over the connection that has just carried a download.
type flowSorter struct {
	carrier UrgentCarrier
	mu      sync.Mutex
	flows   [urgentStreams]struct {
		level float64
		begun int  // bytes since the last pause, up to urgentSpareBytes
		bulk  bool // the last packet was a transfer's
		at    time.Time
	}
}

const (
	urgentFlowBytes = 64 << 10  // from this level on a flow is a transfer
	urgentFlowCap   = 128 << 10 // where the level stops
	urgentFlowDrain = 32 << 10  // a second
	urgentPause     = time.Second
	// urgentSpareBytes: what an exchange begins with - a SYN, a request, a
	// short answer - is worth copies.
	urgentSpareBytes = 4 << 10
)

// sort says whether the IPv4 packet p goes as urgent, and how.
func (f *flowSorter) sort(p []byte, key flowKeyBytes, now time.Time) (Urgent, bool) {
	if !f.carrier.WantsUrgent() {
		return Urgent{}, false
	}
	if bareACK(p) {
		return Urgent{Stream: NoStream}, true // the next one makes up for a lost one
	}
	i := flowHashBytes(key) % urgentStreams
	f.mu.Lock()
	defer f.mu.Unlock()
	fl := &f.flows[i]
	idle := now.Sub(fl.at)
	if idle >= urgentPause {
		fl.level, fl.begun = 0, 0
	}
	level := max(fl.level-urgentFlowDrain*idle.Seconds(), 0)
	bulk := level >= urgentFlowBytes || fl.bulk && level >= urgentFlowBytes/2
	u := Urgent{Stream: uint16(i), Spare: fl.begun < urgentSpareBytes, InTurn: fl.bulk && !bulk}
	fl.level, fl.at, fl.bulk = min(level+float64(len(p)), urgentFlowCap), now, bulk
	fl.begun = min(fl.begun+len(p), urgentSpareBytes)
	return u, !bulk
}

// bareACK reports whether p is a TCP segment that only acknowledges.
func bareACK(p []byte) bool {
	if len(p) < 40 || p[0]>>4 != 4 || p[9] != 6 {
		return false
	}
	ihl := int(p[0]&15) * 4
	if len(p) < ihl+20 || binary.BigEndian.Uint16(p[6:8])&0x3FFF != 0 { // a fragment
		return false
	}
	const ack, push = 0x10, 0x08
	return p[ihl+13]&^push == ack && int(binary.BigEndian.Uint16(p[2:4])) == ihl+int(p[ihl+12]>>4)*4
}

// sendUrgent sends one packet as an urgent frame of its own, past the queue.
// What the carrier does not take waits its turn with the others.
func (b *BatchedTransport) sendUrgent(p []byte, u Urgent) error {
	if b.running.Load() && len(p) <= 65535 {
		frame := encodeBatchGated([][]byte{p}, &compressGate{skip: 1}) // one packet: not worth compressing
		err := sendUrgent(b.Transport, frame, u)
		if b.pooled {
			putBuf(frame)
		}
		if err == nil {
			putBuf(p)
			return nil
		}
	}
	return b.SendOwned(p)
}

// ---- the stripe's sending half ----

// pieceFast marks a piece of an urgent frame. Behind the flags it carries how
// many seqs before the frame's first piece the stream's frame before it ended
// (u16, 0: the frame waits for none).
const (
	pieceFast       = 16
	pieceFastHeader = 3
)

const (
	// An urgent piece goes out in rounds until it is acked. The first packets
	// of an exchange (Urgent.Spare) go on spareLanes lanes at once, a round
	// every half a round trip; at most spareRate frames a second, or the copies
	// of a page's hundred connections would take the lanes from their data.
	spareLanes   = 3
	spareRate    = 32.0
	spareStepMin = 40 * time.Millisecond
	spareStepMax = 150 * time.Millisecond
	// The others get one copy, and only in the room the data leaves.
	urgentLanes  = 2
	urgentRounds = 3
)

// SendUrgent is Send for an urgent frame (UrgentSender). To a far side that does
// not know them the frame goes as the others do.
func (s *StripedTransport) SendUrgent(data []byte, u Urgent) error {
	if !s.WantsUrgent() {
		return s.send(data, nil)
	}
	return s.send(data, &u)
}

// WantsUrgent implements UrgentCarrier: StripeOptions.Urgent is on, and the far
// side has said that it knows urgent frames.
func (s *StripedTransport) WantsUrgent() bool { return s.urgent && s.peerUrgent.Load() }

// behind is how a frame goes whose stream has sent ordinary frames before it.
// While any wait in the queue it waits there too: they have no seqs yet. Once
// all have left it goes ahead, and the far end waits for the last of them.
func (q *sender) behind(u *Urgent) *Urgent {
	if len(q.queue) > 0 || (q.cur != nil && !q.curUrgent.fast()) {
		q.inTurn[u.Stream]++
		return &Urgent{Stream: u.Stream, InTurn: true}
	}
	q.afterPlain(u.Stream)
	return &Urgent{Stream: u.Stream, Spare: u.Spare}
}

// leftTurn is called when a frame that behind had put into the queue leaves
// it. Should it be dropped there, the stream's next one has to wait for the
// ordinary frames before it all the same.
func (q *sender) leftTurn(stream uint16) {
	if q.inTurn[stream]--; q.inTurn[stream] <= 0 {
		delete(q.inTurn, stream)
	}
	q.afterPlain(stream)
}

// afterPlain lets the stream's next urgent frame wait for the last ordinary
// piece cut so far.
func (q *sender) afterPlain(stream uint16) {
	if end, ok := q.streamEnd[stream]; !ok || seqBefore(end, q.plainEnd) {
		q.streamEnd[stream] = q.plainEnd
	}
}

// fastSince is when the oldest urgent frame in the queue came. Those with
// copies stand in front, in the order they came, and so do the others after them.
func (q *sender) fastSince() time.Time {
	at := q.fast[0].at
	for _, f := range q.fast {
		if f.at.Before(at) {
			at = f.at
		}
		if !f.urgent.Spare {
			break
		}
	}
	return at
}

// enqueueUrgent adds f to the urgent frames. The start of an exchange goes
// ahead of the other streams' frames that are further on.
func (q *sender) enqueueUrgent(f queuedFrame) {
	i := len(q.fast)
	for f.urgent.Spare && i > 0 && !q.fast[i-1].urgent.Spare && q.fast[i-1].urgent.Stream != f.urgent.Stream {
		i--
	}
	q.fast = append(q.fast, f)
	copy(q.fast[i+1:], q.fast[i:])
	q.fast[i] = f
	q.fastBytes += len(f.b)
}

// startUrgent is called when the first piece of an urgent frame is cut, the
// next seq to go out.
func (q *sender) startUrgent(u *Urgent, now time.Time) {
	q.curAfter, q.curSpare = 0, u.Spare && q.paySpare(now)
	if end, ok := q.streamEnd[u.Stream]; ok && u.Stream != NoStream {
		if d := q.seq + 1 - end; d < reorderWindow {
			q.curAfter = uint16(d)
		}
	}
}

// paySpare reports whether one more frame may have copies on busy lanes.
func (q *sender) paySpare(now time.Time) bool {
	q.spareTok = min(spareRate, q.spareTok+spareRate*now.Sub(q.spareAt).Seconds())
	q.spareAt = now
	if q.spareTok < 1 {
		return false
	}
	q.spareTok--
	return true
}

// begin starts the rounds of an urgent piece that goes out on lane i.
func (e *txEntry) begin(i int, now time.Time) {
	e.round, e.sentOn, e.rounds, e.roundAt = 1<<i, 1<<i, 1, now
}

// urgentCopies adds lane i's copies of the urgent pieces in flight: of those
// worth it now (spare), or of the rest.
func (q *sender) urgentCopies(i, room int, now time.Time, spare bool, out [][]byte) [][]byte {
	lanes, step := urgentLanes, max(q.srtt*5/4, spareStepMin)
	if spare {
		lanes, step = spareLanes, min(max(q.srtt/2, spareStepMin), spareStepMax)
	}
	keep := q.urgent[:0]
	for _, sq := range q.urgent {
		e := &q.ring[sq%txRingSize]
		if !e.ok || e.seq != sq {
			continue // acked
		}
		keep = append(keep, sq)
		if e.spare != spare || e.queued || len(out) >= room {
			continue
		}
		if e.rounds < urgentRounds && now.Sub(e.roundAt) >= step {
			e.round, e.rounds, e.roundAt = 0, e.rounds+1, now
		}
		if e.round&(1<<i) != 0 || bits.OnesCount64(e.round) >= lanes {
			continue
		}
		e.round |= 1 << i
		e.sentOn |= 1 << i
		e.dupAt = now
		q.urgentCopied++
		out = append(out, e.buf)
	}
	q.urgent = keep
	return out
}

// copied reports whether an urgent piece went out on several lanes: which of
// them brought it is not known.
func (e *txEntry) copied() bool { return bits.OnesCount64(e.sentOn) > 1 }

// ---- the stripe's receiving half ----

// urgentAt returns the urgent piece at seq s if it is here and has not gone up.
func (r *reorderBuffer) urgentAt(s uint32) []byte {
	sl := &r.ring[s%reorderWindow]
	if !sl.ok || sl.seq != s || sl.fed || !isUrgent(sl.data) {
		return nil
	}
	return sl.data
}

func isUrgent(piece []byte) bool { return len(piece) > pieceFastHeader && piece[0]&pieceFast != 0 }

// feedLocked hands up the urgent frame that piece seq is of, once it is whole
// and the frame of its stream before it has gone up. Its pieces keep their
// places in the ring, for the ack, and are passed over when their turn comes.
func (r *reorderBuffer) feedLocked(seq uint32) {
	first, last, size := seq, seq, 1
	for {
		p := r.urgentAt(first)
		if p == nil {
			return // not here yet, or already going up in its turn
		}
		if p[0]&pieceCont == 0 {
			break
		}
		first--
	}
	for s := first; ; s++ {
		p := r.urgentAt(s)
		if p == nil {
			return
		}
		size += len(p) - pieceFastHeader
		if p[0]&pieceMore == 0 {
			last = s
			break
		}
	}
	if after := uint32(binary.BigEndian.Uint16(r.urgentAt(first)[1:])); after != 0 {
		prev := first - after
		if sl := &r.ring[prev%reorderWindow]; !seqBefore(prev, r.next) && !(sl.ok && sl.seq == prev && sl.fed) {
			r.waits[prev] = append(r.waits[prev], first)
			return
		}
	}
	frame := make([]byte, 1, size)
	for s := first; !seqBefore(last, s); s++ {
		sl := &r.ring[s%reorderWindow]
		frame = append(frame, sl.data[pieceFastHeader:]...)
		sl.data, sl.fed = nil, true
	}
	r.fed++
	if r.emit(reorderOut{b: frame}) {
		r.passedLocked(last)
	}
}

// passedLocked hands up the frames that waited for piece seq, which has gone up.
func (r *reorderBuffer) passedLocked(seq uint32) {
	waiting, ok := r.waits[seq]
	if !ok {
		return
	}
	delete(r.waits, seq)
	for _, first := range waiting {
		r.feedLocked(first)
	}
}

// releaseLocked hands up the frames that waited for a piece given up on.
func (r *reorderBuffer) releaseLocked() {
	for seq := range r.waits {
		if seqBefore(seq, r.next) {
			r.passedLocked(seq)
		}
	}
}

// inTurn is the plain form of a piece that goes up in its turn.
func inTurn(piece []byte) []byte {
	if !isUrgent(piece) {
		return piece
	}
	piece[pieceFastHeader-1] = piece[0] &^ pieceFast
	return piece[pieceFastHeader-1:]
}
