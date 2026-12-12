package yandex

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// joinFakeBoardAs is joinFakeBoard for a carrier that acts, if old, as a
// build before the permanent blocks.
func joinFakeBoardAs(t *testing.T, host, name string, old bool) *BoardsTransport {
	t.Helper()
	tr := fakeCarrier(t)
	tr.oldBuild = old
	go tr.connectLoop(fakeGuest(host, name))
	return tr
}

func mustSend(t *testing.T, tr *BoardsTransport, p string) {
	t.Helper()
	if err := tr.Send([]byte(p)); err != nil {
		t.Fatal(err)
	}
}

// boardObject is an object the fake board holds: its properties and size.
type boardObject struct {
	attrs map[string]string
	w, h  string
}

func (f *fakeSocketBoard) all() []boardObject {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []boardObject
	for _, raw := range f.objects {
		var o struct {
			Attributes map[string]string `json:"_attributes_"`
			Geometry   []struct {
				Attributes map[string]string `json:"_attributes_"`
			} `json:"mxGeometry"`
		}
		_ = json.Unmarshal(raw, &o)
		b := boardObject{attrs: o.Attributes}
		if len(o.Geometry) > 0 {
			b.w, b.h = o.Geometry[0].Attributes["width"], o.Geometry[0].Attributes["height"]
		}
		out = append(out, b)
	}
	return out
}

func (f *fakeSocketBoard) dropped() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.dropEntries)
}

func texts(ps [][]byte) string {
	s := make([]string, len(ps))
	for i, p := range ps {
		s[i] = string(p)
	}
	return strings.Join(s, ",")
}

// blocksUp lets a and b, both of this build, hear each other once - a's
// packet a one-off object, b's already on a permanent block - and waits for
// both to write into their blocks.
func blocksUp(t *testing.T, a, b *BoardsTransport) (gotA, gotB func() [][]byte) {
	t.Helper()
	waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && b.IsConnected() })
	gotA, _ = boardsCollect(a)
	gotB, _ = boardsCollect(b)
	mustSend(t, a, "a: hello")
	waitFor(t, 3*time.Second, "b hears a", func() bool { return len(gotB()) == 1 })
	mustSend(t, b, "b: hello")
	waitFor(t, 3*time.Second, "a hears b", func() bool { return len(gotA()) == 1 })
	waitFor(t, 3*time.Second, "both on blocks", func() bool { return a.peerSlots.Load() && b.peerSlots.Load() })
	return gotA, gotB
}

// Two sides of this build: after a packet each way, the packets rewrite a
// few permanent blocks of an ordinary look, in their data property, and the
// board is not cleared of them - nothing is dropped after the first one-off.
func TestBoardsSidesMoveToPermanentBlocks(t *testing.T) {
	lines := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	gotA, gotB := blocksUp(t, a, b)
	waitFor(t, 3*time.Second, "a's one-off dropped", func() bool { return f.dropped() == 1 })

	const n = 40
	var wantA, wantB []string
	for i := 0; i < n; i++ {
		mustSend(t, a, fmt.Sprintf("a: %d", i))
		mustSend(t, b, fmt.Sprintf("b: %d", i))
		wantB = append(wantB, fmt.Sprintf("a: %d", i))
		wantA = append(wantA, fmt.Sprintf("b: %d", i))
	}
	waitFor(t, 5*time.Second, "all delivered", func() bool { return len(gotA()) == n+1 && len(gotB()) == n+1 })
	if got, want := texts(gotB()[1:]), strings.Join(wantB, ","); got != want {
		t.Fatalf("b got %s, want %s", got, want)
	}
	if got, want := texts(gotA()[1:]), strings.Join(wantA, ","); got != want {
		t.Fatalf("a got %s, want %s", got, want)
	}

	time.Sleep(3 * boardsDropTick) // a drop round or two
	if d := f.dropped(); d != 1 {
		t.Fatalf("%d objects dropped, want only a's first one-off", d)
	}
	objs := f.all()
	if len(objs) != 2*boardsSlots {
		t.Fatalf("%d objects on the board, want the %d blocks of the two sides", len(objs), 2*boardsSlots)
	}
	for _, o := range objs {
		if o.attrs["value"] != "" || o.attrs[boardsDataAttr] == "" {
			t.Fatalf("a block's packet is not in its data property alone: %v", o.attrs)
		}
		if o.attrs["style"] != boardsSlotStyle || o.w != fmt.Sprint(boardsSlotWidth) || o.h != fmt.Sprint(boardsSlotHeight) {
			t.Fatalf("a block of no ordinary look: %q, %sx%s", o.attrs["style"], o.w, o.h)
		}
	}
	if c := lines("knows permanent blocks"); c != 2 {
		t.Fatalf("%d lines about the switch, want one a side", c)
	}
	if c := lines("data property"); c != 2 {
		t.Fatalf("%d lines about the data property, want one a side", c)
	}
}

// A board that does not keep the data property: the mark is in the style, so
// the sides still move to the permanent blocks, the packets in their text.
func TestBoardsBlocksKeepTheTextOnABoardWithoutTheProperty(t *testing.T) {
	lines := logLines(t)
	f := newFakeSocketBoard()
	f.strip = []string{boardsDataAttr}
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	gotA, gotB := blocksUp(t, a, b)
	for i := 0; i < 20; i++ {
		mustSend(t, a, fmt.Sprintf("a: %d", i))
		mustSend(t, b, fmt.Sprintf("b: %d", i))
	}
	waitFor(t, 5*time.Second, "all delivered", func() bool { return len(gotA()) == 21 && len(gotB()) == 21 })
	if a.peerData.Load() || b.peerData.Load() {
		t.Fatal("the packets went to a property the board does not keep")
	}
	for _, o := range f.all() {
		if o.attrs["value"] == "" {
			t.Fatalf("a block without its packet in the text: %v", o.attrs)
		}
	}
	if c := lines("in their text"); c != 2 {
		t.Fatalf("%d lines about blocks with the packet in the text, want one a side", c)
	}
}

// A side of an older build bears no mark: ours stays on one-off objects with
// it, and the two clear the board of each other's as before.
func TestBoardsOldBuildKeepsOneOffObjects(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	old := joinFakeBoardAs(t, host, "guest_000000", true)
	waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && old.IsConnected() })
	gotA, _ := boardsCollect(a)
	gotOld, _ := boardsCollect(old)
	for i := 0; i < 20; i++ {
		mustSend(t, a, fmt.Sprintf("a: %d", i))
		mustSend(t, old, fmt.Sprintf("old: %d", i))
	}
	waitFor(t, 5*time.Second, "all delivered", func() bool { return len(gotA()) == 20 && len(gotOld()) == 20 })
	waitFor(t, 5*time.Second, "board cleared", func() bool { return f.count() == 0 })
	if a.peerSlots.Load() || old.peerSlots.Load() {
		t.Fatal("permanent blocks with a side of an older build")
	}
	if d := f.dropped(); d != 40 {
		t.Fatalf("%d objects dropped, want all 40 one-offs", d)
	}
}

// Someone drops one of our permanent blocks, as an older build that read it
// would: back to one-off objects with new block ids, until the other side's
// mark comes again.
func TestBoardsBlockDroppedMeansBackToOneOffs(t *testing.T) {
	lines := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	_, gotB := blocksUp(t, a, b)
	mustSend(t, a, "a: on a block")
	waitFor(t, 3*time.Second, "b got it", func() bool { return len(gotB()) == 2 })

	a.slotMu.Lock()
	first := a.slots.ids[0]
	a.slotMu.Unlock()
	b.session.Load().queueDrop(first)
	waitFor(t, 3*time.Second, "a back on one-offs", func() bool { return !a.peerSlots.Load() })
	if a.isSlot(first) {
		t.Fatal("the dropped block's id is still ours")
	}
	if c := lines("dropped one of our permanent blocks"); c != 1 {
		t.Fatalf("%d lines about the dropped block, want 1", c)
	}

	mustSend(t, a, "a: a one-off again")
	waitFor(t, 3*time.Second, "b got it", func() bool { return len(gotB()) == 3 })
	mustSend(t, b, "b: still on blocks")
	waitFor(t, 3*time.Second, "a on blocks again", a.peerSlots.Load)
	if c := lines("knows permanent blocks"); c != 3 {
		t.Fatalf("%d lines about the switch, want 3 (a twice)", c)
	}
}

func TestReadPacketObjects(t *testing.T) {
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	ev := func(objs ...map[string]string) json.RawMessage {
		var list []map[string]interface{}
		for i, a := range objs {
			list = append(list, map[string]interface{}{"_attributes_": a, "hash": fmt.Sprintf("h%d", i), "mxGeometry": []interface{}{}})
		}
		raw, _ := json.Marshal(map[string]interface{}{"name": "peer", "objects": list})
		return raw
	}
	hashes := func(r boardsRead) string {
		var h []string
		for _, o := range r.toDelete {
			h = append(h, o["hash"].(string))
		}
		sort.Strings(h)
		return strings.Join(h, ",")
	}
	echo := map[string]string{"value": b64("mine"), "creatorHash": "me", "style": boardsPacketStyle + boardsMark}
	oneOff := map[string]string{"value": b64("one-off"), "style": boardsPacketStyle + boardsMark, boardsDataAttr: "c0ffee"}
	block := map[string]string{"value": "", "style": boardsSlotStyle, boardsDataAttr: b64("block")}
	older := map[string]string{"value": b64("older"), "style": boardsPacketStyle}
	raw := ev(echo, oneOff, block, older)

	r := readPacketObjects(raw, "me", "u", "self", nil, true)
	if got := texts(r.payloads); got != "one-off,block,older" {
		t.Fatalf("this build read %s", got)
	}
	if !r.mark || !r.data || !r.plain {
		t.Fatalf("mark %v, data %v, plain %v: want all three", r.mark, r.data, r.plain)
	}
	if got := hashes(r); got != "h1,h3" {
		t.Fatalf("this build drops %s, want the one-offs h1,h3", got)
	}

	r = readPacketObjects(raw, "me", "u", "self", nil, false)
	if got := texts(r.payloads); got != "one-off,older" {
		t.Fatalf("an older build read %s, want the texts alone", got)
	}
	if got := hashes(r); got != "h1,h3" {
		t.Fatalf("an older build drops %s", got)
	}

	r = readPacketObjects(ev(map[string]string{"value": b64("x"), "style": boardsSlotStyle}), "me", "u", "self", nil, true)
	if !r.mark || r.data || r.plain || len(r.toDelete) != 0 {
		t.Fatalf("a block on a board without the data property: mark %v, data %v, plain %v, %d to drop", r.mark, r.data, r.plain, len(r.toDelete))
	}
	if r = readPacketObjects(ev(map[string]string{"value": "две строки от человека"}), "me", "u", "self", nil, true); r.plain || len(r.payloads) != 0 {
		t.Fatal("a text someone typed was read as a packet of an older build")
	}

	// Our own echo: by the id we gave the object, whatever name the event
	// has; by our name, whatever the object.
	mine := ev(map[string]string{"value": b64("x"), "style": boardsSlotStyle, "creatorHash": "someone"})
	if r = readPacketObjects(mine, "me", "u", "self", func(h string) bool { return h == "h0" }, true); r.mark || len(r.payloads) != 0 {
		t.Fatalf("our own block was read as the other side's: %d packets, mark %v", len(r.payloads), r.mark)
	}
	if r = readPacketObjects(mine, "me", "u", "peer", nil, true); r.mark || len(r.payloads) != 0 {
		t.Fatalf("an event under our name was read as the other side's: %d packets, mark %v", len(r.payloads), r.mark)
	}
}

// carrierOfKey is a carrier for the fake board whose channel has a key: seed is
// what the key gives (transport.LookSeed).
func carrierOfKey(t *testing.T, seed string, exit bool) *BoardsTransport {
	t.Helper()
	cfg := transport.DefaultConfig()
	cfg.LookSeed = seed
	tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, cfg)
	tr.SetExit(exit)
	if err := tr.BaseTransport.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	return tr
}

// The blocks of a side come from the channel's key: the same at every start,
// others for the other side, another board, another key and the set after one
// that was given up.
func TestBoardsBlocksComeFromTheKey(t *testing.T) {
	shape := regexp.MustCompile(`^[0-9a-f]{32}$`)
	seen := map[string]string{}
	take := func(what string, s boardsSlotSet) {
		t.Helper()
		if len(s.ids) != boardsSlots {
			t.Fatalf("%s: %d blocks, want %d", what, len(s.ids), boardsSlots)
		}
		if s.x < 200 || s.x >= 1400 || s.y < 200 || s.y >= 1000 {
			t.Fatalf("%s: the blocks stand at %d, %d", what, s.x, s.y)
		}
		for _, id := range s.ids {
			if !shape.MatchString(id) {
				t.Fatalf("%s: id %q", what, id)
			}
			if was, dup := seen[id]; dup {
				t.Fatalf("%s has a block of %s", what, was)
			}
			seen[id] = what
		}
	}
	same := func(a, b boardsSlotSet) bool { return slices.Equal(a.ids, b.ids) && a.x == b.x && a.y == b.y }

	mine := newBoardsSlots("key", testBoardHash, false, 0)
	take("the client", mine)
	take("the exit", newBoardsSlots("key", testBoardHash, true, 0))
	take("another board", newBoardsSlots("key", strings.Repeat("b", 32), false, 0))
	take("another key", newBoardsSlots("yek", testBoardHash, false, 0))
	take("the next set", mine.another())
	take("the one after it", mine.another().another())
	take("no key", newBoardsSlots("", testBoardHash, false, 0))
	take("no key, another start", newBoardsSlots("", testBoardHash, false, 0))
	if !same(mine, newBoardsSlots("key", testBoardHash, false, 0)) || !same(mine.another(), newBoardsSlots("key", testBoardHash, false, 1)) {
		t.Fatal("the same key gave other blocks")
	}
	if a, b := carrierOfKey(t, "key", false), carrierOfKey(t, "key", false); !same(a.slots, b.slots) || !same(a.slots, mine) {
		t.Fatal("two starts of one channel have different blocks")
	}
	if a, b := fakeCarrier(t), fakeCarrier(t); same(a.slots, b.slots) {
		t.Fatal("two carriers without a key have the same blocks")
	}
}

// A phone whose VPN is switched off and on writes into the blocks it left on
// the board: however often it comes back, the board holds one set a side. So
// does a second device of the same key, and the node after a restart.
func TestBoardsBlocksDoNotPileUpOverRestarts(t *testing.T) {
	lines := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	start := func(exit bool) (*BoardsTransport, func() [][]byte) {
		tr := carrierOfKey(t, "key", exit)
		got, _ := boardsCollect(tr)
		go tr.connectLoop(fakeGuest(host, tr.GuestName()))
		waitFor(t, 3*time.Second, "up", tr.IsConnected)
		return tr, got
	}
	talk := func(round string, a, b *BoardsTransport, gotA, gotB func() [][]byte) {
		t.Helper()
		const n = 20 // more than the blocks of a side
		wasA, wasB := len(gotA()), len(gotB())
		for i := 0; i < n; i++ {
			mustSend(t, a, fmt.Sprintf("%s a: %d", round, i))
			mustSend(t, b, fmt.Sprintf("%s b: %d", round, i))
		}
		waitFor(t, 5*time.Second, round+": all delivered", func() bool { return len(gotA()) == wasA+n && len(gotB()) == wasB+n })
		waitFor(t, 5*time.Second, round+": both on blocks", func() bool { return a.peerSlots.Load() && b.peerSlots.Load() })
		for i := 0; i < boardsSlots; i++ { // every block written to at least once
			mustSend(t, a, fmt.Sprintf("%s a again: %d", round, i))
			mustSend(t, b, fmt.Sprintf("%s b again: %d", round, i))
		}
		waitFor(t, 5*time.Second, round+": the one-offs gone", func() bool { return f.count() == 2*boardsSlots })
	}

	exit, gotExit := start(true)
	phone, gotPhone := start(false)
	talk("first", exit, phone, gotExit, gotPhone)
	for i := 1; i <= 3; i++ { // the VPN off and on
		_ = phone.Stop()
		phone, gotPhone = start(false)
		talk(fmt.Sprintf("restart %d", i), exit, phone, gotExit, gotPhone)
	}
	_ = exit.Stop()
	exit, gotExit = start(true)
	talk("the node restarted", exit, phone, gotExit, gotPhone)
	if c := lines(fmt.Sprintf("the board holds %d permanent blocks, %d of them ours from before", 2*boardsSlots, boardsSlots)); c != 4 {
		t.Fatalf("%d lines about the blocks found on the board, want one a restart", c)
	}

	// Another phone on the same key: its blocks are the first one's, and
	// neither takes the other's packets for the exit's.
	second, gotSecond := start(false)
	was, heard := len(gotPhone()), len(gotExit())
	mustSend(t, second, "from the second phone")
	waitFor(t, 3*time.Second, "the exit hears it", func() bool { return len(gotExit()) == heard+1 })
	mustSend(t, exit, "from the exit")
	waitFor(t, 3*time.Second, "both phones hear the exit", func() bool { return len(gotSecond()) == 1 && len(gotPhone()) == was+1 })
	waitFor(t, 3*time.Second, "one set a side", func() bool { return f.count() == 2*boardsSlots })
}

// An app of an older build comes on a key a newer one used before it. It reads
// the text alone, so packets in the data property of blocks would never reach
// it, nor would it drop the blocks; its own packets, without the mark, tell.
func TestBoardsOldBuildAfterANewOne(t *testing.T) {
	lines := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	exit := joinFakeBoard(t, host, "guest_aaaaaa")
	newer := joinFakeBoard(t, host, "guest_bbbbbb")
	gotExit, _ := blocksUp(t, exit, newer)
	if !exit.peerData.Load() {
		t.Fatal("the packets are not in the data property")
	}
	_ = newer.Stop()

	old := joinFakeBoardAs(t, host, "guest_000000", true)
	waitFor(t, 3*time.Second, "the older build up", old.IsConnected)
	gotOld, _ := boardsCollect(old)
	mustSend(t, exit, "unheard")
	mustSend(t, old, "old: hello")
	waitFor(t, 3*time.Second, "the exit hears it", func() bool { return texts(gotExit()[len(gotExit())-1:]) == "old: hello" })
	mustSend(t, exit, "a one-off again")
	waitFor(t, 3*time.Second, "the older build hears the exit", func() bool { return texts(gotOld()) == "a one-off again" })
	if exit.peerSlots.Load() || exit.peerData.Load() {
		t.Fatal("still on blocks with a side of an older build")
	}
	if c := lines("is of an older build now"); c != 1 {
		t.Fatalf("%d lines about the older build, want 1", c)
	}

	// The newer one again: back to the same blocks.
	ids := slices.Clone(exit.slots.ids)
	newer = joinFakeBoard(t, host, "guest_cccccc")
	waitFor(t, 3*time.Second, "the newer build up", newer.IsConnected)
	gotNewer, _ := boardsCollect(newer)
	mustSend(t, newer, "new: hello")
	waitFor(t, 3*time.Second, "the exit on blocks again", exit.peerData.Load)
	mustSend(t, exit, "on a block")
	waitFor(t, 3*time.Second, "the newer build hears the exit", func() bool { return len(gotNewer()) == 1 })
	if !slices.Equal(ids, exit.slots.ids) {
		t.Fatal("the exit took other blocks")
	}
}

// Two devices on one key, one of an older build, turn the blocks on and off
// with every packet: the log does not fill up with it.
func TestBoardsBlocksLogIsBounded(t *testing.T) {
	lines := logLines(t)
	tr := fakeCarrier(t)
	for i := 0; i < 500; i++ {
		tr.peerMarked(true, true)
		tr.peerPlain()
	}
	if c := lines("[BOARDS]"); c != 20 {
		t.Fatalf("%d log lines, want 20", c)
	}
}
