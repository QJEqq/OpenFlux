package cupsonline

import (
	"encoding/base64"
	"encoding/binary"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sergi/go-diff/diffmatchpatch"
)

// value is what a slot holds while it carries n bytes, "" for none.
func value(rnd *rand.Rand, n int) string {
	if n == 0 {
		return ""
	}
	b := make([]byte, 2+n)
	rnd.Read(b)
	binary.BigEndian.PutUint16(b, uint16(n))
	return base64.StdEncoding.EncodeToString(b)
}

// A write of the client's replaces its own slot and nothing else, however much
// the exit's slot in front of it has grown or shrunk since the document the
// client made the patch from. It used to be lost once that was ~500 characters.
func TestAClientWriteLandsWhereverItsSlotIs(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	server := diffmatchpatch.New()
	w := &cupsWS{dmp: diffmatchpatch.New()}
	for _, seen := range []int{0, 12, 500, 12288} {
		for _, now := range []int{0, 12, 500, 12288} {
			for _, had := range []int{0, 12, 40, 500, 12288} {
				for _, puts := range []int{12, 40, 500, 12288} {
					exit, old, val := value(rnd, now), value(rnd, had), value(rnd, puts)
					patches, err := server.PatchFromText(w.slotPatch(value(rnd, seen)+docSep+old, old, val))
					if err != nil {
						t.Fatal(err)
					}
					if doc, _ := server.PatchApply(patches, exit+docSep+old); doc != exit+docSep+val {
						t.Errorf("the exit's slot went from %d bytes to %d: our write of %d over %d did not land", seen, now, puts, had)
					}
				}
			}
		}
	}
}

// The two ends number their pieces apart, but the exit's ack and the client's
// piece carry the same numbers, so the slots look alike. Neither end's write is
// ever taken for the other's, at any size of the other slot.
func TestWritesOfLookalikeSlotsDoNotMix(t *testing.T) {
	rnd := rand.New(rand.NewSource(2))
	server := diffmatchpatch.New()
	exit := &cupsWS{dmp: diffmatchpatch.New(), writesSlotA: true}
	client := &cupsWS{dmp: diffmatchpatch.New()}
	message := func(pieces ...[]byte) string {
		var chunk []byte
		for _, p := range pieces {
			chunk = append(chunk, packet(p)...)
		}
		return base64.StdEncoding.EncodeToString(append(binary.BigEndian.AppendUint16(nil, uint16(len(chunk))), chunk...))
	}
	ack := func(n uint32) []byte {
		b := binary.BigEndian.AppendUint32([]byte{0xAE}, n)
		return append(binary.BigEndian.AppendUint32(b, n), 0)
	}
	piece := func(n uint32, size int) []byte {
		b := binary.BigEndian.AppendUint32([]byte{0xA7}, n)
		b = append(binary.BigEndian.AppendUint32(b, n-2), 0)
		p := make([]byte, size)
		rnd.Read(p)
		return append(b, p...)
	}
	ours, theirs := rnd.Uint32(), rnd.Uint32() // the client's numbers and the exit's
	fromExit := func() string {
		out := [][]byte{ack(ours)}
		for i := rnd.Intn(6); i > 0; i-- {
			theirs++
			out = append(out, piece(theirs, 40+rnd.Intn(1900)))
		}
		return message(out...)
	}
	fromClient := func() string {
		ours++
		if rnd.Intn(3) == 0 {
			return message(ack(theirs))
		}
		return message(piece(ours, 30+rnd.Intn(300)))
	}
	a, b := fromExit(), fromClient()
	stale := a // the exit's slot as the client last saw it
	for i := 0; i < 500; i++ {
		nextA, nextB := fromExit(), fromClient()
		for _, c := range []struct {
			who  string
			diff string
			want string
		}{
			{"exit", exit.slotPatch(a+docSep+b, a, nextA), nextA + docSep + b},
			{"client", client.slotPatch(stale+docSep+b, b, nextB), nextA + docSep + nextB},
		} {
			patches, err := server.PatchFromText(c.diff)
			if err != nil {
				t.Fatal(err)
			}
			doc, _ := server.PatchApply(patches, a+docSep+b)
			if doc != c.want {
				t.Fatalf("write %d of the %s's landed elsewhere", i, c.who)
			}
			a, b, _ = strings.Cut(doc, docSep)
		}
		if rnd.Intn(3) == 0 {
			stale = a
		}
	}
}

// A server that does not take a place past the end for the end loses the writes
// made so. After a few of them the client names the place it knows, as before,
// and should that not work either, the end again.
func TestTheClientNamesThePlaceTheOtherWay(t *testing.T) {
	rnd := rand.New(rand.NewSource(3))
	exit, held := value(rnd, 300), value(rnd, 40)
	w := &cupsWS{dmp: diffmatchpatch.New(), framed: true, myVers: map[int64]bool{}}
	w.rawDoc, w.rawVer, w.myVal = exit+docSep+held, 1, held
	write := func(applied bool) (pastTheEnd bool) {
		val := value(rnd, 40)
		start, _, _ := strings.Cut(strings.TrimPrefix(w.slotPatch(w.rawDoc, w.myVal, val), "@@ -"), ",")
		at, err := strconv.Atoi(start)
		if err != nil {
			t.Fatalf("no place in the patch: %v", err)
		}
		w.myVal = val // as sendChunkID leaves it
		if applied {
			held = val
		}
		w.absorbMine(exit+docSep+held, w.rawVer+1)
		return at >= pastEnd
	}
	for i := 0; i < 20; i++ { // two in three are lost for some other reason
		if !write(i%placeMisses == 0) {
			t.Fatal("gave the end up though the server takes such writes")
		}
	}
	write(true)
	for _, end := range []bool{true, false, true} {
		for i := 0; i < placeMisses; i++ {
			if write(false) != end {
				t.Fatalf("write %d of those lost in a row: past the end %v, want %v", i, !end, end)
			}
		}
	}
	for i := 0; i < 10; i++ {
		if write(true) {
			t.Fatal("changed the way though no write was lost")
		}
	}
}

// Writes that are not in the document though we sent them: one the server
// refused, and one the exit's, made at the same moment, has undone. The next
// write replaces what the slot does hold. It used to look for the one we sent
// and was lost as well.
func TestTheWriteAfterALostOneLands(t *testing.T) {
	rnd := rand.New(rand.NewSource(4))
	server := diffmatchpatch.New()
	for _, isExit := range []bool{true, false} {
		w := &cupsWS{dmp: diffmatchpatch.New(), framed: true, writesSlotA: isExit, stats: &channelStats{},
			wake: make(chan struct{}, 1), myVers: map[int64]bool{}, onData: func([]byte) {}}
		docOf := func(mine, peer string) string {
			if isExit {
				return mine + docSep + peer
			}
			return peer + docSep + mine
		}
		next := func(doc string) bool {
			val := value(rnd, 900)
			patches, err := server.PatchFromText(w.nextPatch(val))
			if err != nil {
				t.Fatal(err)
			}
			doc, _ = server.PatchApply(patches, doc)
			mine, _ := w.mySlotOf(doc)
			return mine == val
		}
		mine, peer := value(rnd, 900), value(rnd, 900)
		w.rawDoc, w.rawVer, w.myVal = docOf(mine, peer), 1, mine

		w.nextPatch(value(rnd, 900)) // sent
		w.dataIDs.Store(int64(7), struct{}{})
		w.inflight.Store(1)
		w.handleReply([]byte(`{"id":7,"error":{"code":429,"message":"-"}}`))
		if !next(w.rawDoc) {
			t.Errorf("exit %v: the write after a refused one was lost", isExit)
		}

		sent := value(rnd, 900)
		w.rawDoc, w.rawVer, w.myVal = docOf(mine, peer), 10, mine
		w.nextPatch(sent)
		w.absorbMine(docOf(sent, peer), 11)
		undone := docOf(mine, value(rnd, 900)) // made of the document before ours, saved after it
		w.applyDoc(undone, 12)
		if !next(undone) {
			t.Errorf("exit %v: the write after an undone one was lost", isExit)
		}
	}
}

// Under the address's budget a message is filled when its turn comes: what is
// handed over while the rooms wait goes out with the next message, whichever
// room sends it. Filled before the wait, the messages of all the rooms stood in
// line half empty, and a packet waited for a whole round of them.
func TestAMessageIsFilledWhenItsTurnComes(t *testing.T) {
	newFakeCups(t)
	cfg := fastConfig()
	cfg.NumRooms = 6
	const every = 200 * time.Millisecond
	cfg.AddrRate, cfg.AddrBurst = float64(time.Second)/float64(every), 40
	exit, client := startStripedPair(t, cfg)
	for exit.addressGate().Reserve(time.Now()) == 0 {
		// What the joins left of the burst: from here on, one message at a time.
	}

	var ages []time.Duration
	done := make(chan struct{})
	const n = 100
	go func() {
		defer close(done)
		for len(ages) < n {
			select {
			case b := <-client.got:
				if len(b) == 8 {
					ages = append(ages, time.Since(time.Unix(0, int64(binary.BigEndian.Uint64(b)))))
				}
			case <-time.After(10 * time.Second):
				return
			}
		}
	}()
	for i := 0; i < n; i++ {
		if err := exit.Send(binary.BigEndian.AppendUint64(nil, uint64(time.Now().UnixNano()))); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	<-done
	if len(ages) < n {
		t.Fatalf("only %d of %d packets came", len(ages), n)
	}
	sort.Slice(ages, func(i, j int) bool { return ages[i] < ages[j] })
	// Half an interval when the message takes all that came before its turn;
	// one and a half when it was filled before the wait.
	if half := ages[n/2]; half > every {
		t.Fatalf("half the packets took more than %s with a message every %s", half, every)
	}
}
