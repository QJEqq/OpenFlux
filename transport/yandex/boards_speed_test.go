package yandex

import (
	"encoding/binary"
	"fmt"
	mrand "math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// The speed of a tunnel over the board at the old pace (60 events a second,
// burst 200, drops every 150 ms) and at the new one, on a fake board that
// relays with the live board's latency. Live (2026-11-17), what held a TCP
// download at ~80 KB/s was not the pace but the board reordering ~7 % of
// broadcasts: TCP inside the tunnel kept its window near 10 segments. So a
// TCP flow is modelled by its window - a fixed number of 1400-byte segments
// in flight, acked every second segment or after 20 ms - and a QUIC-like
// video stream by a fixed offered rate with acks coming back. Both ends sit
// under the batching layer a Session puts on a carrier, so a carrier that
// waits for its budget packs what comes meanwhile, as it does live.
//
// Measured 2026-12-11. A flow held by its window stays under any of the
// paces: TCP-like, window 10, 91 / 87 / 91 KB/s (old pace / new pace with
// the batch built before the wait / new pace with the slot awaited first);
// window 30, 272 / 272 / 278 KB/s. Video-like, 100 KB/s offered: all of it
// arrives at each, and the one-way delay is 76 / 130 / 93 ms at the median,
// 77 / 162 / 110 ms at the 90th percentile. With the batch built before the
// carrier waited for its budget, what came during the wait went into the
// next batch and waited a whole interval more (40 ms at 25 events a second,
// 17 at 60); waiting for the slot first (transport.SendPacer) leaves half
// an interval on average, the least a pace of 25 allows. The old pace, for
// its part, let the exit send ~80 events a second for some 10 s of that
// stream, until its burst of 200 ran out.
//
// Measured 2026-12-12, one-off objects / permanent blocks (boardsSlots), both
// at the new pace: TCP-like, window 10, 89 / 89 KB/s; window 30, 267 / 272;
// video-like, 94 / 92 ms at the median, 112 / 107 at the 90th percentile. The
// blocks take up to a quarter fewer events, none being drops. The fake board
// hands on every rewrite of a block; a live one that merged quick rewrites
// would lose packets here.
//
// About 65 s; run it with
//
//	OPENFLUX_BOARDS_SPEED=1 go test -run TestBoardsSpeedModel -v ./transport/yandex/
func TestBoardsSpeedModel(t *testing.T) {
	if os.Getenv("OPENFLUX_BOARDS_SPEED") == "" {
		t.Skip("a minute of simulated tunnel traffic: set OPENFLUX_BOARDS_SPEED=1")
	}
	const relay = 70 * time.Millisecond // one way through the board: a 10-segment window then gives ~80 KB/s
	paces := []struct {
		name        string
		rate, burst float64
		dropTick    time.Duration
		slot        bool // the batching layer waits for the carrier's slot first (SendPacer)
		blocks      bool // both sides know the permanent blocks (else one-off objects)
	}{
		{"old pace 60/200, batch before the wait", 60, 200, 150 * time.Millisecond, false, false},
		{"new pace 25/40, slot awaited first", 25, 40, 500 * time.Millisecond, true, false},
		{"new pace 25/40, permanent blocks", 25, 40, 500 * time.Millisecond, true, true},
	}
	var table []string
	for _, p := range paces {
		p := p
		t.Run(p.name, func(t *testing.T) {
			prevRate, prevBurst, prevTick := boardsEventRate, boardsEventBurst, boardsDropTick
			boardsEventRate, boardsEventBurst, boardsDropTick = p.rate, p.burst, p.dropTick
			t.Cleanup(func() { boardsEventRate, boardsEventBurst, boardsDropTick = prevRate, prevBurst, prevTick })
			for _, w := range []int{10, 30} {
				t.Run(fmt.Sprintf("tcp-window-%d", w), func(t *testing.T) { // its own pair, stopped at its end
					kbs, ev := speedWindowed(t, relay, p.slot, p.blocks, w, 6*time.Second)
					table = append(table, fmt.Sprintf("%-40s TCP-like, window %2d: %6.1f KB/s; events a second: exit %4.1f, client %4.1f",
						p.name, w, kbs, ev[0], ev[1]))
				})
			}
			t.Run("video-100KBps", func(t *testing.T) {
				kbs, p50, p90, ev := speedPaced(t, relay, p.slot, p.blocks, 100, 6*time.Second)
				table = append(table, fmt.Sprintf("%-40s video-like, 100 KB/s offered: %6.1f KB/s, one-way p50 %v p90 %v; events a second: exit %4.1f, client %4.1f",
					p.name, kbs, p50.Round(time.Millisecond), p90.Round(time.Millisecond), ev[0], ev[1]))
			})
		})
	}
	for _, l := range table {
		t.Log(l)
	}
}

// noSlotWait hides a carrier's SendPacer from the batching layer, which then
// builds each batch before the carrier waits for its budget, as before
// 2026-12-11.
type noSlotWait struct{ transport.Transport }

// speedPair is an exit and a client carrier on a fake board with the given
// relay latency, each under the batching layer, signed in to the fake board;
// slot says whether that layer waits for the carrier's slot (SendPacer),
// blocks whether both know the permanent blocks.
func speedPair(t *testing.T, relay time.Duration, slot, blocks bool) (exit, client *transport.BatchedTransport, f *fakeSocketBoard) {
	t.Helper()
	f = newFakeSocketBoard()
	f.relay = relay
	host := startFakeBoard(t, f)
	mk := func(name string) *transport.BatchedTransport {
		tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, transport.DefaultConfig())
		tr.auth = func(string, string) (boardsInfo, error) { return fakeGuest(host, name), nil }
		tr.oldBuild = !blocks
		var inner transport.Transport = tr
		if !slot {
			inner = noSlotWait{tr}
		}
		b := transport.NewBatchedTransport(inner, tr.PreferredBatchBytes())
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Stop() })
		return b
	}
	exit, client = mk("guest_exit00"), mk("guest_clnt00")
	waitFor(t, 3*time.Second, "both up", func() bool { return exit.IsConnected() && client.IsConnected() })
	return exit, client, f
}

// eventRates is how many events a second each end sent to the board in
// [from, to): the exit's, then the client's.
func eventRates(f *fakeSocketBoard, from, to time.Time) [2]float64 {
	s := to.Sub(from).Seconds()
	return [2]float64{
		float64(countIn(f.eventsOf("guest_exit00"), from, to)) / s,
		float64(countIn(f.eventsOf("guest_clnt00"), from, to)) / s,
	}
}

// speedWindowed runs a TCP-like download: the exit keeps window segments of
// 1400 random bytes in flight, the client acks every second one (and a lone
// one after 20 ms). It returns what the client got, in KB a second, after a
// second of warm-up.
func speedWindowed(t *testing.T, relay time.Duration, slot, blocks bool, window int, run time.Duration) (float64, [2]float64) {
	exit, client, f := speedPair(t, relay, slot, blocks)
	const seg = 1400
	var acked, got atomic.Int64
	wake := make(chan struct{}, 1)
	exit.Receive(func(p []byte) {
		if len(p) < 8 {
			return
		}
		n := int64(binary.BigEndian.Uint64(p))
		for {
			old := acked.Load()
			if n <= old || acked.CompareAndSwap(old, n) {
				break
			}
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	var ackMu sync.Mutex
	pending := 0
	ack := func() {
		a := make([]byte, 40)
		binary.BigEndian.PutUint64(a, uint64(got.Load()))
		_ = client.Send(a)
	}
	client.Receive(func(p []byte) {
		got.Add(1)
		ackMu.Lock()
		pending++
		now := pending >= 2
		if now {
			pending = 0
		}
		ackMu.Unlock()
		if now {
			ack()
		}
	})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // delayed ack
		defer wg.Done()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			ackMu.Lock()
			now := pending > 0
			pending = 0
			ackMu.Unlock()
			if now {
				ack()
			}
		}
	}()
	go func() { // sender
		defer wg.Done()
		rnd := mrand.New(mrand.NewSource(1))
		var sent int64
		for {
			select {
			case <-stop:
				return
			default:
			}
			if sent-acked.Load() >= int64(window) {
				select {
				case <-wake:
				case <-stop:
					return
				case <-time.After(50 * time.Millisecond):
				}
				continue
			}
			p := make([]byte, seg)
			rnd.Read(p[8:]) // incompressible, like the encrypted packets of a tunnel
			binary.BigEndian.PutUint64(p, uint64(sent+1))
			if exit.Send(p) != nil {
				time.Sleep(time.Millisecond)
				continue
			}
			sent++
		}
	}()
	time.Sleep(time.Second)
	from, began := got.Load(), time.Now()
	time.Sleep(run)
	n, ended := got.Load()-from, time.Now()
	close(stop)
	wg.Wait()
	return float64(n*seg) / 1024 / ended.Sub(began).Seconds(), eventRates(f, began, ended)
}

// speedPaced offers kbps KB a second from the exit in 1400-byte packets at an
// even pace (video over QUIC), the client acking every second one. It
// returns what arrived in KB a second and the one-way delay's median and
// 90th percentile, after a second of warm-up.
func speedPaced(t *testing.T, relay time.Duration, slot, blocks bool, kbps int, run time.Duration) (float64, time.Duration, time.Duration, [2]float64) {
	exit, client, f := speedPair(t, relay, slot, blocks)
	const seg = 1400
	interval := time.Duration(float64(time.Second) * seg / float64(kbps*1024))
	var got atomic.Int64
	var measuring atomic.Bool
	var mu sync.Mutex
	var delays []time.Duration
	client.Receive(func(p []byte) {
		if len(p) < 16 {
			return
		}
		d := time.Duration(time.Now().UnixNano() - int64(binary.BigEndian.Uint64(p[8:])))
		if n := got.Add(1); n%2 == 0 {
			_ = client.Send(make([]byte, 40))
		}
		if measuring.Load() {
			mu.Lock()
			delays = append(delays, d)
			mu.Unlock()
		}
	})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		rnd := mrand.New(mrand.NewSource(2))
		next := time.Now()
		var seq uint64
		for {
			select {
			case <-stop:
				return
			default:
			}
			if d := time.Until(next); d > 0 {
				time.Sleep(d)
			}
			next = next.Add(interval)
			seq++
			p := make([]byte, seg)
			rnd.Read(p[16:])
			binary.BigEndian.PutUint64(p, seq)
			binary.BigEndian.PutUint64(p[8:], uint64(time.Now().UnixNano()))
			_ = exit.Send(p)
		}
	}()
	time.Sleep(time.Second)
	measuring.Store(true)
	from, began := got.Load(), time.Now()
	time.Sleep(run)
	n, ended := got.Load()-from, time.Now()
	measuring.Store(false)
	close(stop)
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(delays) == 0 {
		t.Fatal("nothing arrived")
	}
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	return float64(n*seg) / 1024 / ended.Sub(began).Seconds(),
		delays[len(delays)/2], delays[len(delays)*9/10], eventRates(f, began, ended)
}
