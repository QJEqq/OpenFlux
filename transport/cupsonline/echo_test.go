package cupsonline

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sergi/go-diff/diffmatchpatch"
)

// slot is the value of a slot that carries one whole packet.
func slot(p string) string {
	chunk := packet([]byte(p))
	return base64.StdEncoding.EncodeToString(append(binary.BigEndian.AppendUint16(nil, uint16(len(chunk))), chunk...))
}

// shown is a document the server shows the exit: in the reply to a write of
// the exit's own, or in a push to the room.
type shown struct {
	reply      bool
	mine, peer string
	ver        int64
}

// The server numbers the writes of a room one by one, but the replies and the
// pushes that show them overtake each other. Whatever the order, a packet of
// the peer's is handed on once for each time the peer wrote it, and our own
// writes never bring back what the peer's slot still holds.
func TestAPeerWriteIsDeliveredOnceInAnyOrder(t *testing.T) {
	for _, c := range []struct {
		name string
		docs []shown
		want string
	}{
		{"our echo after its reply", []shown{
			{true, "m1", "before", 11}, {false, "m1", "before", 11}}, ""},
		{"our echo ahead of its reply", []shown{
			{false, "m1", "before", 11}, {true, "m1", "before", 11}}, ""},
		{"the peer writes after our echo", []shown{
			{false, "m1", "before", 11}, {true, "m1", "before", 11}, {false, "m1", "p1", 12}}, "p1"},
		{"the peer's write comes between our echo and its reply", []shown{
			{false, "m1", "before", 11}, {false, "m1", "p1", 12}, {true, "m1", "before", 11},
			{false, "m2", "p1", 13}, {true, "m2", "p1", 13}}, "p1"},
		{"our echo overtakes the peer's write", []shown{
			{false, "m1", "p1", 12}, {false, "m0", "p1", 11}, {true, "m1", "p1", 12}}, "p1"},
		{"our reply overtakes the peer's write", []shown{
			{true, "m1", "p1", 12}, {false, "m0", "p1", 11}, {false, "m1", "p1", 12}}, "p1"},
		{"the peer writes the same bytes twice", []shown{
			{false, "m0", "p1", 11}, {false, "m0", "p1", 12}}, "p1 p1"},
		{"a push comes twice", []shown{
			{false, "m0", "p1", 11}, {false, "m0", "p1", 11}}, "p1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got []string
			w := &cupsWS{
				config: DefaultCupsonlineConfig(), stats: &channelStats{}, dmp: diffmatchpatch.New(),
				onData: func(p []byte) { got = append(got, string(p)) },
				// What initDoc leaves after joining a room at version 10.
				writesSlotA: true, sawSep: true, myVers: map[int64]bool{},
				rawDoc: slot("m0") + docSep + slot("before"), rawVer: 10, myVal: slot("m0"), lastPeerVer: 10,
			}
			for _, d := range c.docs {
				doc := slot(d.mine) + docSep + slot(d.peer)
				if d.reply {
					w.absorbMine(doc, d.ver)
				} else {
					w.applyDoc(doc, d.ver)
				}
			}
			if g := strings.Join(got, " "); g != c.want {
				t.Fatalf("delivered %q, want %q", g, c.want)
			}
			newest := c.docs[0]
			for _, d := range c.docs {
				if d.ver > newest.ver {
					newest = d
				}
			}
			if w.rawVer != newest.ver || w.rawDoc != slot(newest.mine)+docSep+slot(newest.peer) {
				t.Fatalf("holds version %d of the room, the newest shown is %d", w.rawVer, newest.ver)
			}
		})
	}
}

// The versions of our writes are not kept once their echoes have gone by.
func TestOwnVersionsDoNotPileUp(t *testing.T) {
	for _, echoFirst := range []bool{true, false} {
		w := &cupsWS{
			config: DefaultCupsonlineConfig(), stats: &channelStats{}, dmp: diffmatchpatch.New(),
			onData:      func(p []byte) { t.Errorf("echo first %v: our own write handed on %q", echoFirst, p) },
			writesSlotA: true, sawSep: true, myVers: map[int64]bool{},
			rawDoc: docSep + slot("before"), rawVer: 10, lastPeerVer: 10,
		}
		for i := int64(0); i < 500; i++ {
			doc := slot(fmt.Sprint("m", i)) + docSep + slot("before")
			if echoFirst {
				w.applyDoc(doc, 11+i)
				w.absorbMine(doc, 11+i)
			} else {
				w.absorbMine(doc, 11+i)
				w.applyDoc(doc, 11+i)
			}
		}
		if n := len(w.myVers); n != 0 {
			t.Errorf("echo first %v: %d versions still kept", echoFirst, n)
		}
	}
}

// One end's writes do not hand it the other end's last packet again.
func TestOwnWritesDoNotRepeatThePeersPacket(t *testing.T) {
	for _, replyFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("reply first %v", replyFirst), func(t *testing.T) {
			t.Setenv("CUPS_STRIPE", "0")
			f := newFakeCups(t)
			f.replyFirst = replyFirst
			cfg := fastConfig()
			cfg.NumRooms = 1
			exit, client := startPair(t, cfg)
			deliver(t, client, exit, []byte("the client's only packet"), 5*time.Second)
			for i := 0; i < 20; i++ {
				deliver(t, exit, client, []byte(fmt.Sprintf("from the exit, %d", i)), 5*time.Second)
			}
			select {
			case p := <-exit.got:
				t.Fatalf("the exit was handed %q again", p)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

// Either end restarts in the middle of traffic and is heard at once, whatever
// its previous run left behind: its last messages, still in the rooms, and
// pieces of the other end's, some acked out of order and gone, some that
// nobody will ack. Each held the new run up for the hole deadline (10 s on
// this carrier) or for good.
func TestAStripedEndRestartsQuickly(t *testing.T) {
	const within = 5 * time.Second
	for _, who := range []string{"client", "exit"} {
		t.Run(who, func(t *testing.T) {
			newFakeCups(t)
			cfg := fastConfig()
			cfg.NumRooms = 8
			exit, client := startStripedPair(t, cfg)
			list := exit.RoomList()
			for run := 1; run <= 5; run++ {
				// Traffic both ways; one end goes away in the middle, the
				// other does not know yet.
				stop := make(chan struct{})
				var wg sync.WaitGroup
				for _, p := range []*peer{exit, client} {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := 0; ; i++ {
							select {
							case <-stop:
								return
							case <-time.After(2 * time.Millisecond):
								_ = p.Send(seqFrame(i))
							}
						}
					}()
				}
				time.Sleep(200 * time.Millisecond)
				if who == "client" {
					client.Stop()
				} else {
					exit.Stop()
				}
				time.Sleep(100 * time.Millisecond)
				close(stop)
				wg.Wait()

				start := time.Now()
				if who == "client" {
					client = mustStart(t, list, true, cfg)
				} else {
					exit = mustStart(t, list, false, cfg)
				}
				hello, answer := fmt.Sprintf("hello %d", run), fmt.Sprintf("answer %d", run)
				again := time.NewTicker(250 * time.Millisecond) // as the session repeats its own
				_ = client.Send([]byte(hello))
				for answered := false; !answered; {
					select {
					case p := <-exit.got:
						if string(p) == hello {
							_ = exit.Send([]byte(answer))
						}
					case p := <-client.got:
						answered = string(p) == answer
					case <-again.C:
						_ = client.Send([]byte(hello))
					case <-time.After(time.Until(start.Add(within))):
						t.Fatalf("restart %d: no answer within %s", run, within)
					}
				}
				again.Stop()
				t.Logf("restart %d: answered in %s", run, time.Since(start).Round(time.Millisecond))
			}
		})
	}
}
