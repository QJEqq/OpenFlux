package cupsonline

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"
)

// testDocVer gives each codeMessage a monotonically rising version, as the
// server does, so applyDoc's version gate never drops one as a redelivery.
var testDocVer int64

// codeMessage is what a room pushes when the peer sets its slot to carry
// chunk: a code_update whose document holds base64([len][chunk]) in the slot
// the receiving cupsWS reads (slot A, since the test's cupsWS is an exit).
func codeMessage(t *testing.T, chunk []byte) []byte {
	t.Helper()
	blob := binary.BigEndian.AppendUint16(nil, uint16(len(chunk)))
	blob = append(blob, chunk...)
	testDocVer++
	raw, err := json.Marshal(map[string]interface{}{
		"push": map[string]interface{}{"pub": map[string]interface{}{"data": map[string]interface{}{
			"type": "code_update",
			"payload": map[string]interface{}{
				"uuid":    "room",
				"code":    base64.StdEncoding.EncodeToString(blob) + docSep,
				"version": testDocVer,
			},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// packet frames one payload as the stream carries it: 2-byte length, then the bytes.
func packet(p []byte) []byte {
	return append(binary.BigEndian.AppendUint16(nil, uint16(len(p))), p...)
}

// A batch cut across messages (sendBatch) reassembles across code_updates: the
// peer's slot carries a part each time, and a packet split over two of them
// completes once the second arrives. Our own echoes (the slot unchanged) and
// redeliveries are dropped by applyDoc, so only real new parts reach here.
func TestPeerStreamIsReassembled(t *testing.T) {
	var got [][]byte
	w := &cupsWS{config: DefaultCupsonlineConfig(), stats: &channelStats{}, onData: func(p []byte) { got = append(got, append([]byte(nil), p...)) }}
	w.authPtr.Store(&cupsAuth{userUUID: "me"})

	big := bytes.Repeat([]byte("A"), 5000)
	stream := packet(big)
	w.handleMessage(codeMessage(t, stream[:2900]))
	w.handleMessage(codeMessage(t, stream[2900:]))

	if len(got) != 1 || !bytes.Equal(got[0], big) {
		t.Fatalf("got %d packets, want 1 of %d bytes intact", len(got), len(big))
	}
	if len(w.recvBufs) != 0 {
		t.Fatalf("nothing pending, yet %d buffers held", len(w.recvBufs))
	}
}

// A message of a batch is lost: the first half of a big packet came, its rest never will. The stream must not stay
// stuck on that half: once it has waited longer than a batch ever takes, the next message starts the stream afresh
// and its packets come through. Before, every later packet went into the dead half and was lost.
func TestALostMessageDoesNotStallTheStream(t *testing.T) {
	clock := time.Unix(1_800_000_000, 0)
	cupsNow = func() time.Time { return clock }
	t.Cleanup(func() { cupsNow = time.Now })

	var got [][]byte
	w := &cupsWS{config: DefaultCupsonlineConfig(), stats: &channelStats{}, onData: func(p []byte) { got = append(got, append([]byte(nil), p...)) }}
	w.authPtr.Store(&cupsAuth{userUUID: "me"})

	big := bytes.Repeat([]byte("L"), 9000)
	stream := packet(big)
	w.handleMessage(codeMessage(t, stream[:4000])) // the rest of this batch is lost

	// Within the window a message continues the packet, as a burst does.
	clock = clock.Add(500 * time.Millisecond)
	w.handleMessage(codeMessage(t, stream[4000:8000]))
	if len(got) != 0 {
		t.Fatalf("a packet still being reassembled came out early: %d", len(got))
	}

	// Long after: the sender resends; its new batch starts at a packet boundary.
	clock = clock.Add(3 * time.Second)
	resent := []byte("resent")
	w.handleMessage(codeMessage(t, append(packet(resent), packet([]byte("next"))...)))
	if len(got) != 2 || !bytes.Equal(got[0], resent) || !bytes.Equal(got[1], []byte("next")) {
		t.Fatalf("after the lost message got %q, want the resent packets", got)
	}
	if len(w.recvBufs) != 0 || len(w.recvSince) != 0 {
		t.Fatalf("nothing pending, yet %d buffers and %d clocks are held", len(w.recvBufs), len(w.recvSince))
	}

	// A big packet split over messages a moment apart still comes whole. Use
	// distinct bytes so each slot value is new (identical slots are echoes).
	big2 := bytes.Repeat([]byte("M"), 9000)
	stream2 := packet(big2)
	w.handleMessage(codeMessage(t, stream2[:4000]))
	clock = clock.Add(20 * time.Millisecond)
	w.handleMessage(codeMessage(t, stream2[4000:8000]))
	clock = clock.Add(20 * time.Millisecond)
	w.handleMessage(codeMessage(t, stream2[8000:]))
	if len(got) != 3 || !bytes.Equal(got[2], big2) {
		t.Fatalf("a split packet came out %d packets, last %d bytes", len(got), len(got[len(got)-1]))
	}
}
