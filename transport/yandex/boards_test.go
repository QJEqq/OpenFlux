package yandex

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// fakeSocketBoard is the board's socket.io server as it answers live
// (2026-11): "im" subscribe, then subscribe-slide-dashboard confirmed by the
// joiner's own participant-connected, with the snapshot (ack 431: every
// object on the board) sent after snapDelay - or never, or (an older server)
// at once and alone. modify-objects and drop-objects change the board and
// are broadcast to every socket, the sender's own included.
type fakeSocketBoard struct {
	mu      sync.Mutex
	objects map[string]json.RawMessage // hash -> object
	socks   map[*fakeSock]bool
	sockets int // sockets accepted so far

	snapshot  string // "later" (default), "never" or "first"
	snapDelay time.Duration
	refuse    bool // answer new sockets 503

	// The server's own limit, per socket, as live: an event over it is
	// answered RATE_LIMITED and dropped. 0: none.
	limitRate, limitBurst float64
	rateLimited           int

	// refuseUntil: every modify-objects and drop-objects before it is
	// answered RATE_LIMITED and dropped, as by a limiter over its budget.
	refuseUntil time.Time

	// deleted: the board is gone, as after its account was banned: an event
	// or a subscription is answered 213 "Presentation deleted", then "41".
	deleted bool

	// rename is what the board makes of a guest's name in what it says (nil:
	// nothing).
	rename func(string) string

	// subscribed is given the data of every subscription (nil: nobody asks).
	subscribed func(data json.RawMessage)

	// relay delays every broadcast (the board's own latency), keeping the
	// order for each receiver.
	relay time.Duration

	// socket404: the socket server answers the handshake 404, as live once
	// the board's presentation was deleted (its sign-in still lets guests in).
	socket404 bool
	dials     []time.Time // every handshake asked for, answered or not

	events      map[string][]time.Time // when each modify/drop-objects came, by the sender's name
	dropEntries []json.RawMessage      // every entry of every drop-objects
	dropEvents  int
	modifies    int

	// strip: object properties the board does not keep - it stores and
	// hands on a modify-objects without them.
	strip []string
}

// stripped is objects without the properties the board does not keep.
func (f *fakeSocketBoard) stripped(objs []json.RawMessage) []json.RawMessage {
	if len(f.strip) == 0 {
		return objs
	}
	out := make([]json.RawMessage, 0, len(objs))
	for _, o := range objs {
		var m map[string]json.RawMessage
		var attrs map[string]json.RawMessage
		if json.Unmarshal(o, &m) != nil || json.Unmarshal(m["_attributes_"], &attrs) != nil {
			out = append(out, o)
			continue
		}
		for _, k := range f.strip {
			delete(attrs, k)
		}
		m["_attributes_"], _ = json.Marshal(attrs)
		raw, _ := json.Marshal(m)
		out = append(out, raw)
	}
	return out
}

type fakeSock struct {
	ws   *websocket.Conn
	wmu  sync.Mutex
	name string
	hash string

	limit *boardsPace // the server's budget for this socket

	pongs atomic.Int32 // answers to our pings ("2"): everything sent before one was handled

	gone      chan struct{} // the socket is closed
	relayOnce sync.Once
	relayQ    chan fakeRelayed
}

type fakeRelayed struct {
	at  time.Time
	msg string
}

func (s *fakeSock) send(msg string) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_ = s.ws.WriteMessage(websocket.TextMessage, []byte(msg))
}

// sendAt sends msg at the time given, after what was queued before it.
func (s *fakeSock) sendAt(at time.Time, msg string) {
	s.relayOnce.Do(func() {
		s.relayQ = make(chan fakeRelayed, 1<<14)
		go func() {
			for {
				select {
				case r := <-s.relayQ:
					if d := time.Until(r.at); d > 0 {
						time.Sleep(d)
					}
					s.send(r.msg)
				case <-s.gone:
					return
				}
			}
		}()
	})
	select {
	case s.relayQ <- fakeRelayed{at, msg}:
	case <-s.gone:
	}
}

func newFakeSocketBoard() *fakeSocketBoard {
	return &fakeSocketBoard{objects: map[string]json.RawMessage{}, socks: map[*fakeSock]bool{}, snapshot: "later",
		events: map[string][]time.Time{}}
}

// eventsOf is when each modify-objects and drop-objects of the carrier named
// name reached the board.
func (f *fakeSocketBoard) eventsOf(name string) []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.events[name]...)
}

// countIn counts the times in [from, to).
func countIn(ts []time.Time, from, to time.Time) int {
	n := 0
	for _, x := range ts {
		if !x.Before(from) && x.Before(to) {
			n++
		}
	}
	return n
}

// put lays an object on the board as if someone had sent it.
func (f *fakeSocketBoard) put(hash, style string) {
	obj := map[string]interface{}{
		"_attributes_": map[string]interface{}{"id": hash, "value": "QUJD", "style": style, "type": "textbox"},
		"mxGeometry":   []interface{}{},
		"hash":         hash,
	}
	raw, _ := json.Marshal(obj)
	f.mu.Lock()
	f.objects[hash] = raw
	f.mu.Unlock()
}

func (f *fakeSocketBoard) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

func (f *fakeSocketBoard) peers() []*fakeSock {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*fakeSock, 0, len(f.socks))
	for s := range f.socks {
		out = append(out, s)
	}
	return out
}

func (f *fakeSocketBoard) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.dials = append(f.dials, time.Now())
	if f.socket404 {
		f.mu.Unlock()
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if f.refuse {
		f.mu.Unlock()
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	f.sockets++
	f.mu.Unlock()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ws, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s := &fakeSock{ws: ws, gone: make(chan struct{})}
	defer func() {
		f.mu.Lock()
		delete(f.socks, s)
		f.mu.Unlock()
		close(s.gone)
		ws.Close()
	}()
	s.send(`0{"sid":"eio","upgrades":[],"pingInterval":25000,"pingTimeout":30000}`)
	for {
		_, m, err := ws.ReadMessage()
		if err != nil {
			return
		}
		f.handle(s, string(m))
	}
}

func (f *fakeSocketBoard) snapshotBody(s *fakeSock, old bool) string {
	f.mu.Lock()
	objs := make([]json.RawMessage, 0, len(f.objects))
	for _, o := range f.objects {
		objs = append(objs, o)
	}
	f.mu.Unlock()
	part := map[string]interface{}{"socket": "eio", "name": s.name, "session": "", "participantHash": s.hash, "dashboard": "dash"}
	if old {
		part = map[string]interface{}{"hash": s.hash, "session": "sess", "participantHash": s.hash,
			"dashboard_link": map[string]string{"session": "sess", "dashboard": "dash"}}
	}
	body, _ := json.Marshal([]interface{}{map[string]interface{}{"participant": part, "objects": objs, "dialogs": []interface{}{}}})
	return string(body)
}

// nameOf is the name the board gives a guest in what it says.
func (f *fakeSocketBoard) nameOf(s *fakeSock) string {
	if f.rename != nil {
		return f.rename(s.name)
	}
	return s.name
}

func (f *fakeSocketBoard) broadcast(action string, s *fakeSock, objects interface{}) {
	out, _ := json.Marshal([]interface{}{"dashboard", map[string]interface{}{
		"action": action,
		"data":   map[string]interface{}{"session": "", "participant": s.hash, "name": f.nameOf(s), "objects": objects},
	}})
	f.mu.Lock()
	relay := f.relay
	f.mu.Unlock()
	at := time.Now().Add(relay)
	for _, p := range f.peers() {
		if relay > 0 {
			p.sendAt(at, "42"+string(out))
		} else {
			p.send("42" + string(out))
		}
	}
}

// gone answers an event of a deleted board, as live: the error, then the
// server lets go of the socket.
func (f *fakeSocketBoard) gone(s *fakeSock, ack string) {
	s.send("43" + ack + `[{"error":{"code":213,"description":"Presentation deleted: presentation=` + testBoardHash + `"}}]`)
	s.send("41")
}

func (f *fakeSocketBoard) handle(s *fakeSock, m string) {
	switch {
	case m == "40":
		s.send(`40{"sid":"nsp"}`)
		return
	case m == "3":
		s.pongs.Add(1)
		return
	case !strings.HasPrefix(m, "42"):
		return
	}
	i := strings.IndexByte(m, '[')
	ack := m[2:i]
	var arr []json.RawMessage
	if json.Unmarshal([]byte(m[i:]), &arr) != nil || len(arr) < 2 {
		return
	}
	var event string
	_ = json.Unmarshal(arr[0], &event)
	if event == "im" {
		s.send(`42["subscribed"]`)
		s.send("43" + ack + `[{"subscribed":true}]`)
		return
	}
	var env struct {
		Action string          `json:"action"`
		Data   json.RawMessage `json:"data"`
	}
	_ = json.Unmarshal(arr[1], &env)
	var data struct {
		Objects []json.RawMessage `json:"objects"`
		Options struct {
			Participant struct {
				Name string `json:"name"`
			} `json:"participant"`
		} `json:"options"`
	}
	_ = json.Unmarshal(env.Data, &data)
	f.mu.Lock()
	deleted := f.deleted
	f.mu.Unlock()
	if env.Action == "modify-objects" || env.Action == "drop-objects" {
		now := time.Now()
		f.mu.Lock()
		f.events[s.name] = append(f.events[s.name], now)
		if f.limitRate > 0 && s.limit == nil {
			s.limit = newBoardsPace(f.limitRate, f.limitBurst)
		}
		over := now.Before(f.refuseUntil) || (s.limit != nil && s.limit.take(now, 0) > 0)
		if over {
			f.rateLimited++
		}
		f.mu.Unlock()
		if deleted {
			f.gone(s, ack)
			return
		}
		if over {
			s.send("43" + ack + `[{"error":{"code":200,"securityCode":"RATE_LIMITED"}}]`)
			return
		}
	}
	switch env.Action {
	case "subscribe-slide-dashboard":
		if deleted {
			f.gone(s, ack)
			return
		}
		if f.subscribed != nil {
			f.subscribed(env.Data)
		}
		f.mu.Lock()
		s.name = data.Options.Participant.Name
		s.hash = fmt.Sprintf("%032x", f.sockets)
		f.socks[s] = true
		mode, delay := f.snapshot, f.snapDelay
		f.mu.Unlock()
		if mode == "first" {
			s.send("43" + ack + f.snapshotBody(s, true))
			return
		}
		s.send(`42["dashboard",{"action":"participant-rights-snapshot-supported","data":{}}]`)
		joined := fmt.Sprintf(`42["dashboard",{"action":"participant-connected","data":{"participant":{"session":"","hash":%q,"name":%q,"editor":true}}}]`, s.hash, f.nameOf(s))
		for _, p := range f.peers() {
			p.send(joined)
		}
		if mode == "never" {
			return
		}
		snap := f.snapshotBody(s, false)
		go func() {
			time.Sleep(delay)
			s.send("43" + ack + snap)
		}()
	case "modify-objects":
		f.mu.Lock()
		f.modifies++
		objs := f.stripped(data.Objects)
		for _, o := range objs {
			var h struct {
				Hash string `json:"hash"`
			}
			_ = json.Unmarshal(o, &h)
			f.objects[h.Hash] = o
		}
		f.mu.Unlock()
		f.broadcast("server-modify-objects", s, objs)
		s.send("43" + ack + `[{"result":true}]`)
	case "drop-objects":
		var gone []map[string]string
		f.mu.Lock()
		f.dropEvents++
		for _, o := range data.Objects {
			f.dropEntries = append(f.dropEntries, o)
			var h struct {
				Hash string `json:"hash"`
			}
			_ = json.Unmarshal(o, &h)
			delete(f.objects, h.Hash)
			gone = append(gone, map[string]string{"hash": h.Hash})
		}
		f.mu.Unlock()
		f.broadcast("server-drop-objects", s, gone)
		s.send("43" + ack + `[{"result":true}]`)
	default:
		s.send("43" + ack + `[{"result":true}]`)
	}
}

// startFakeBoard serves f over TLS and points the board socket's TLS at it.
func startFakeBoard(t *testing.T, f *fakeSocketBoard) string {
	t.Helper()
	return startFakeBoardWith(t, f)
}

// startFakeBoardWith is startFakeBoard with a handler around the board.
func startFakeBoardWith(t *testing.T, f http.Handler) string {
	t.Helper()
	srv := httptest.NewTLSServer(f)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	prevTLS, prevReauth := boardsTLS, boardsReauthAfter
	boardsTLS = &tls.Config{RootCAs: pool}
	boardsReauthAfter = 1 << 30 // never sign in again: the sign-in is real HTTP
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		boardsTLS, boardsReauthAfter = prevTLS, prevReauth
	})
	return strings.TrimPrefix(srv.URL, "https://")
}

// joinFakeBoard starts a carrier on the fake board as Start would after the
// guest sign-in.
func joinFakeBoard(t *testing.T, host, name string) *BoardsTransport {
	t.Helper()
	tr := fakeCarrier(t)
	go tr.connectLoop(fakeGuest(host, name))
	return tr
}

// fakeCarrier is a carrier for the fake board, not yet connected; its
// sign-in, if anything calls it, is the real one unless the test sets auth.
func fakeCarrier(t *testing.T) *BoardsTransport {
	t.Helper()
	tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, transport.DefaultConfig())
	if err := tr.BaseTransport.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	return tr
}

// fakeGuest is what a guest sign-in to the fake board says.
func fakeGuest(host, name string) boardsInfo {
	return boardsInfo{hash: testBoardHash, name: name, userHash: "user-" + name, jwt: "jwt",
		wsHost: host, dashboard: "dash", currentSlide: "dash"}
}

// logLines collects the log's status lines (utils.Infof) while the test runs.
func logLines(t *testing.T) func(sub string) int {
	t.Helper()
	var mu sync.Mutex
	var lines []string
	utils.SetLogSink(func(m string) {
		mu.Lock()
		lines = append(lines, m)
		mu.Unlock()
	})
	t.Cleanup(func() { utils.SetLogSink(nil) })
	return func(sub string) int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, l := range lines {
			if strings.Contains(l, sub) {
				n++
			}
		}
		return n
	}
}

func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within %v", what, within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func boardsCollect(tr *BoardsTransport) (func() [][]byte, func()) {
	var mu sync.Mutex
	var got [][]byte
	tr.Receive(func(p []byte) {
		mu.Lock()
		got = append(got, append([]byte(nil), p...))
		mu.Unlock()
	})
	return func() [][]byte {
			mu.Lock()
			defer mu.Unlock()
			return append([][]byte(nil), got...)
		}, func() {
			mu.Lock()
			got = nil
			mu.Unlock()
		}
}

// The live failure: the server confirms the join with participant-connected
// and the snapshot never comes in time. The carrier must not wait for it.
func TestBoardsJoinsWithoutSnapshot(t *testing.T) {
	f := newFakeSocketBoard()
	f.snapshot = "never"
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	began := time.Now()
	waitFor(t, 3*time.Second, "both carriers up", func() bool { return a.IsConnected() && b.IsConnected() })
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("join took %v", d)
	}
	got, _ := boardsCollect(b)
	if err := a.Send([]byte("hello through the board")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "packet delivered", func() bool { return len(got()) == 1 })
	if string(got()[0]) != "hello through the board" {
		t.Fatalf("got %q", got()[0])
	}
}

// An older server sends the snapshot at once and no participant-connected:
// the snapshot alone confirms the join.
func TestBoardsJoinsOnSnapshotFirst(t *testing.T) {
	f := newFakeSocketBoard()
	f.snapshot = "first"
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	s := a.session.Load()
	if s.Info.session != "sess" {
		t.Fatalf("session from the snapshot: %q", s.Info.session)
	}
	if got := *s.creatorHash.Load(); got != fmt.Sprintf("%032x", 1) {
		t.Fatalf("creatorHash from the snapshot: %q", got)
	}
}

// A join sweeps the packets earlier runs left on the board (here a slow
// snapshot, as live) and leaves anything else on it alone; drops go by hash
// only, in batches.
func TestBoardsSweepsLeftoverPackets(t *testing.T) {
	f := newFakeSocketBoard()
	f.snapDelay = 300 * time.Millisecond
	const stale = 2*boardsDropBatch + 17
	for i := 0; i < stale; i++ {
		f.put(fmt.Sprintf("%032x", 1000+i), boardsPacketStyle)
	}
	f.put("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "rounded=1;whiteSpace=wrap;html=1;") // a drawing, not ours
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	waitFor(t, 5*time.Second, "leftovers swept", func() bool { return f.count() == 1 })
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.objects["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]; !ok {
		t.Fatal("the sweep dropped an object that is not a packet")
	}
	if f.dropEvents > stale/boardsDropBatch+1 {
		t.Fatalf("%d drop events for %d objects: not batched", f.dropEvents, stale)
	}
	for _, e := range f.dropEntries {
		var m map[string]interface{}
		_ = json.Unmarshal(e, &m)
		if len(m) != 1 || m["hash"] == nil {
			t.Fatalf("drop entry %s: want the hash alone", e)
		}
	}
}

// The receiver drops what it got, by hash and in batches, so the board stays
// empty while packets flow - and sends no packet back.
func TestBoardsReceiverDropsByHash(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && b.IsConnected() })
	got, _ := boardsCollect(b)
	const n = 60
	payload := bytes.Repeat([]byte{0xAB}, 900)
	for i := 0; i < n; i++ {
		if err := a.Send(payload); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, "all delivered", func() bool { return len(got()) == n })
	waitFor(t, 5*time.Second, "board empty", func() bool { return f.count() == 0 })
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dropEvents >= n/2 {
		t.Fatalf("%d drop events for %d packets: not batched", f.dropEvents, n)
	}
	for _, e := range f.dropEntries {
		if bytes.Contains(e, []byte("value")) {
			t.Fatalf("a drop carried the packet back: %s", e)
		}
	}
}

// A side alone on the board (an exit pinging a carrier with no client on it)
// drops its own objects once nobody has for boardsOwnTTL: they used to stay
// forever, ~8 600 a day.
func TestBoardsDropsOwnObjectsNobodyTook(t *testing.T) {
	prev := boardsOwnTTL
	boardsOwnTTL = 200 * time.Millisecond
	t.Cleanup(func() { boardsOwnTTL = prev })
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	for i := 0; i < 20; i++ {
		if err := a.Send([]byte("ping")); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 3*time.Second, "objects on the board", func() bool { return f.count() == 20 })
	waitFor(t, 4*time.Second, "own objects dropped", func() bool { return f.count() == 0 })
	a.ownMu.Lock()
	left := len(a.own)
	a.ownMu.Unlock()
	if left != 0 {
		t.Fatalf("%d own objects still tracked", left)
	}
}

// Objects the peer dropped are not dropped again by their sender. (The TTL
// is three drop ticks: the peer drops what it got at its next tick.)
func TestBoardsForgetsOwnObjectsThePeerDropped(t *testing.T) {
	prev := boardsOwnTTL
	boardsOwnTTL = 3 * boardsDropTick
	t.Cleanup(func() { boardsOwnTTL = prev })
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && b.IsConnected() })
	got, _ := boardsCollect(b)
	for i := 0; i < 10; i++ {
		_ = a.Send([]byte("data"))
	}
	waitFor(t, 3*time.Second, "delivered", func() bool { return len(got()) == 10 })
	waitFor(t, 3*time.Second, "board empty", func() bool { return f.count() == 0 })
	time.Sleep(boardsOwnTTL + 1200*time.Millisecond) // past the TTL and a janitor round
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.dropEntries) != 10 {
		t.Fatalf("%d drops for 10 objects: the sender dropped what the peer had", len(f.dropEntries))
	}
}

// With the socket gone, Send says so (the batching layer above holds the
// packets) instead of queueing them for a socket that is never coming back.
func TestBoardsSendWhileDown(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	f.mu.Lock()
	f.refuse = true
	f.mu.Unlock()
	for _, p := range f.peers() {
		_ = p.ws.Close()
	}
	waitFor(t, 3*time.Second, "carrier down", func() bool { return !a.IsConnected() })
	if err := a.Send([]byte("x")); !errors.Is(err, errBoardsNotConnected) {
		t.Fatalf("Send while down: %v", err)
	}
}

// A socket.io DISCONNECT ("41") from the server is acted on: the carrier
// reconnects instead of sitting on a socket that delivers nothing.
func TestBoardsReconnectsOnNamespaceDisconnect(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	for _, p := range f.peers() {
		p.send("41")
	}
	waitFor(t, 5*time.Second, "second socket", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.sockets >= 2
	})
	waitFor(t, 5*time.Second, "carrier up again", a.IsConnected)
}

func TestBoardsPaceBudget(t *testing.T) {
	now := time.Unix(1000, 0)
	p := newBoardsPace(10, 5)
	for i := 0; i < 5; i++ {
		if w := p.take(now, 0); w != 0 {
			t.Fatalf("take %d of the burst: wait %v", i, w)
		}
	}
	if w := p.take(now, 0); w != 100*time.Millisecond {
		t.Fatalf("over the burst: wait %v, want 100ms", w)
	}
	if w := p.take(now.Add(100*time.Millisecond), 0); w != 0 {
		t.Fatalf("after the refill: wait %v", w)
	}
	// The writer leaves the drops a reserve.
	p = newBoardsPace(10, 5)
	for i := 0; i < 2; i++ {
		if w := p.take(now, 3); w != 0 {
			t.Fatalf("take %d above the reserve: wait %v", i, w)
		}
	}
	if w := p.take(now, 3); w != 100*time.Millisecond {
		t.Fatalf("into the reserve: wait %v, want 100ms", w)
	}
	if w := p.take(now, 0); w != 0 {
		t.Fatal("the reserve is not there for a drop")
	}
}

// Against a server that refuses events over its rate (as the live one does,
// RATE_LIMITED), a paced carrier loses nothing; an unpaced one would.
func TestBoardsPacingKeepsUnderTheServerLimit(t *testing.T) {
	run := func(t *testing.T, rate, burst float64) (refused, delivered int, took time.Duration) {
		prevR, prevB := boardsEventRate, boardsEventBurst
		boardsEventRate, boardsEventBurst = rate, burst
		t.Cleanup(func() { boardsEventRate, boardsEventBurst = prevR, prevB })
		f := newFakeSocketBoard()
		f.limitRate, f.limitBurst = 50, 20
		host := startFakeBoard(t, f)
		a := joinFakeBoard(t, host, "guest_aaaaaa")
		b := joinFakeBoard(t, host, "guest_bbbbbb")
		waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && b.IsConnected() })
		got, _ := boardsCollect(b)
		const n = 120
		began := time.Now()
		for i := 0; i < n; i++ {
			for a.Send([]byte(fmt.Sprintf("packet %d", i))) != nil {
				time.Sleep(time.Millisecond)
			}
		}
		deadline := time.Now().Add(8 * time.Second)
		for len(got()) < n && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		took = time.Since(began)
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.rateLimited, len(got()), took
	}
	t.Run("paced", func(t *testing.T) {
		refused, delivered, took := run(t, 40, 10)
		if refused != 0 || delivered != 120 {
			t.Fatalf("paced: %d refused, %d/120 delivered", refused, delivered)
		}
		if took < 2*time.Second {
			t.Fatalf("120 events at 40/s took %v: not paced", took)
		}
	})
	t.Run("unpaced", func(t *testing.T) {
		refused, delivered, _ := run(t, 100000, 100000)
		if refused == 0 || delivered == 120 {
			t.Fatalf("the fake limit did not bite: %d refused, %d delivered", refused, delivered)
		}
	})
}

func TestParseBoardsSnapshot(t *testing.T) {
	body := `[{"participant":{"socket":"s","name":"guest_1","session":"","participantHash":"ph","dashboard":"d1",` +
		`"participant":{"hash":"inner"},"device":{"screen":"1 x 1"}},` +
		`"cursor_policy":{"x":[1,2,{"y":null}]},` +
		`"objects":[` +
		`{"_attributes_":{"id":"a","style":"` + boardsPacketStyle + `","value":"QUJD"},"hash":"a","mxGeometry":[]},` +
		`{"_attributes_":{"id":"b","style":"rounded=1;"},"hash":"b"},` +
		`{"_attributes_":{"id":"c","style":"` + boardsPacketStyle + `"},"hash":"c"}],` +
		`"dialogs":[]}]`
	snap, err := parseBoardsSnapshot(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if snap.objects != 3 || strings.Join(snap.stale, ",") != "a,c" {
		t.Fatalf("objects=%d stale=%v", snap.objects, snap.stale)
	}
	if snap.Participant.ParticipantHash != "ph" || snap.Participant.Dashboard != "d1" {
		t.Fatalf("participant: %+v", snap.Participant)
	}

	snap, err = parseBoardsSnapshot(strings.NewReader(`[{"participant":{"participantHash":"p"},"objects":null}]`))
	if err != nil || snap.objects != 0 || snap.Participant.ParticipantHash != "p" {
		t.Fatalf("null objects: %v %+v", err, snap)
	}
	snap, err = parseBoardsSnapshot(strings.NewReader(`[]`))
	if err != nil || snap.objects != 0 {
		t.Fatalf("empty: %v %+v", err, snap)
	}
	// Cut short: an error, with what was read before it.
	snap, err = parseBoardsSnapshot(strings.NewReader(`[{"objects":[{"_attributes_":{"style":"` + boardsPacketStyle + `"},"hash":"a"},{"_attr`))
	if err == nil || len(snap.stale) != 1 {
		t.Fatalf("truncated: %v %+v", err, snap)
	}
}

// readFrame takes a big snapshot that streams in for longer than the idle
// limit (but never stalls that long), and gives up on one that stalls.
func TestReadFrameStreamsBigSnapshot(t *testing.T) {
	const objects = 3000
	var stall atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		wr, _ := ws.NextWriter(websocket.TextMessage)
		_, _ = wr.Write([]byte(`431[{"participant":{"participantHash":"p"},"objects":[`))
		for i := 0; i < objects; i++ {
			if i > 0 {
				_, _ = wr.Write([]byte(","))
			}
			fmt.Fprintf(wr, `{"_attributes_":{"style":%q,"value":"%s"},"hash":"%032x"}`, boardsPacketStyle, strings.Repeat("A", 200), i)
			if i%100 == 99 {
				time.Sleep(25 * time.Millisecond) // ~750 ms in all, never 25 ms idle more than once in a row
			}
			if stall.Load() && i == objects/2 {
				time.Sleep(time.Second)
			}
		}
		_, _ = wr.Write([]byte(`],"dialogs":[]}]`))
		_ = wr.Close()
		_, _, _ = ws.ReadMessage() // hold the socket until the client goes
	}))
	defer srv.Close()
	dial := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	c := dial()
	began := time.Now()
	data, snap, err := readFrame(c, time.Second, 300*time.Millisecond)
	c.Close()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if data != nil || snap == nil || len(snap.stale) != objects || snap.Participant.ParticipantHash != "p" {
		t.Fatalf("snapshot: data=%d snap=%+v", len(data), snap)
	}
	if took := time.Since(began); took < 300*time.Millisecond {
		t.Fatalf("took %v: the test did not stream past the idle limit", took)
	}
	if snap.size < objects*200 {
		t.Fatalf("size %d", snap.size)
	}

	stall.Store(true)
	c = dial()
	defer c.Close()
	if _, _, err := readFrame(c, time.Second, 300*time.Millisecond); err == nil {
		t.Fatal("a snapshot that stalls past the idle limit was read")
	}
}

// The default pace keeps a carrier - its packets and its drops together - at
// a quarter of the board's ~100 events a second, with a burst of at most half
// a second of that limit: the two ends of a tunnel stay at half of it even if
// the limit is the whole board's (at 60/s each they drew RATE_LIMITED). Both
// ends here send flat out, so each also has the other's objects to drop.
func TestBoardsPaceStaysUnderTheNewLimit(t *testing.T) {
	if 2*boardsEventRate > 60 || boardsEventBurst > 50 {
		t.Fatalf("the default pace is %v events a second, burst %v: two ends must stay well under the board's ~100", boardsEventRate, boardsEventBurst)
	}
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	b := joinFakeBoard(t, host, "guest_bbbbbb")
	waitFor(t, 3*time.Second, "both up", func() bool { return a.IsConnected() && b.IsConnected() })
	began := time.Now()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, tr := range []*BoardsTransport{a, b} {
		wg.Add(1)
		go func(tr *BoardsTransport) {
			defer wg.Done()
			payload := bytes.Repeat([]byte{0x5A}, 1000)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if tr.Send(payload) != nil {
					time.Sleep(time.Millisecond)
				}
			}
		}(tr)
	}
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	ended := time.Now()
	for _, name := range []string{"guest_aaaaaa", "guest_bbbbbb"} {
		ev := f.eventsOf(name)
		total := countIn(ev, began, ended)
		if limit := boardsEventBurst + boardsEventRate*ended.Sub(began).Seconds() + 2; float64(total) > limit {
			t.Fatalf("%s: %d events in %v, the pace allows %.0f", name, total, ended.Sub(began).Round(time.Millisecond), limit)
		}
		// Past the burst, any second holds the rate - and the carrier used it.
		// (A second may also spend what the bucket held as it began: the few
		// events the packets leave the drops.)
		late := countIn(ev, began.Add(2*time.Second), began.Add(3*time.Second))
		if float64(late) > boardsEventRate+boardsPaceReserve+2 || float64(late) < 0.6*boardsEventRate {
			t.Fatalf("%s: %d events in the third second, want about %v", name, late, boardsEventRate)
		}
		t.Logf("%s: %d events in %v (%d in the third second)", name, total, ended.Sub(began).Round(time.Millisecond), late)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rateLimited != 0 {
		t.Fatalf("%d events refused", f.rateLimited)
	}
}

// A RATE_LIMITED answer brakes the carrier hard: nothing for the hold (the
// session routes around it meanwhile), then half the rate, and back to the
// pace only after a calm. Every cut is a log line, and so is the let-go.
func TestBoardsBrakesOnRateLimited(t *testing.T) {
	prevRate, prevBurst := boardsEventRate, boardsEventBurst
	prevHold, prevCalm, prevRaise := boardsBrakeHold, boardsBrakeCalm, boardsBrakeRaiseEvery
	boardsEventRate, boardsEventBurst = 40, 10
	boardsBrakeHold, boardsBrakeCalm, boardsBrakeRaiseEvery = 400*time.Millisecond, time.Second, 40*time.Millisecond
	t.Cleanup(func() {
		boardsEventRate, boardsEventBurst = prevRate, prevBurst
		boardsBrakeHold, boardsBrakeCalm, boardsBrakeRaiseEvery = prevHold, prevCalm, prevRaise
	})
	logged := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		payload := bytes.Repeat([]byte{0x5A}, 500)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if a.Send(payload) != nil {
				time.Sleep(time.Millisecond)
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })

	time.Sleep(700 * time.Millisecond) // past the burst: 40 events a second
	if logged("RATE_LIMITED") != 0 || a.brake.Rate() != 0 {
		t.Fatal("braking before any refusal")
	}
	hit := time.Now()
	f.mu.Lock()
	f.refuseUntil = hit.Add(100 * time.Millisecond) // the events of the next 100 ms are refused
	f.mu.Unlock()
	waitFor(t, time.Second, "the brake", func() bool { return a.brake.Rate() > 0 })
	if !a.SendBlocked() {
		t.Fatal("the session is not told to route around the hold")
	}
	cut := a.brake.Rate()
	if cut > 0.5*40+1 || cut < boardsBrakeMinRate {
		t.Fatalf("cut to %v events a second, want about half of 40", cut)
	}
	time.Sleep(boardsBrakeHold + 600*time.Millisecond)
	ev := f.eventsOf("guest_aaaaaa")
	if n := countIn(ev, hit.Add(100*time.Millisecond), hit.Add(boardsBrakeHold-50*time.Millisecond)); n > 1 {
		t.Fatalf("%d events during the hold", n)
	}
	if n := countIn(ev, hit.Add(boardsBrakeHold), hit.Add(boardsBrakeHold+500*time.Millisecond)); float64(n) > cut*0.5+2 {
		t.Fatalf("%d events in the 500 ms after the hold, braked to %v a second", n, cut)
	}
	if a.SendBlocked() {
		t.Fatal("still blocked after the hold")
	}
	if n := logged("RATE_LIMITED"); n != 1 {
		t.Fatalf("%d RATE_LIMITED lines for one burst of refusals, want 1", n)
	}
	waitFor(t, 5*time.Second, "the brake lets go", func() bool { return logged("the brake let go") == 1 })
	if a.brake.Rate() != 0 {
		t.Fatalf("the brake let go at %v a second", a.brake.Rate())
	}
	// The next refusal is the next cut, and the next line.
	f.mu.Lock()
	f.refuseUntil = time.Now().Add(100 * time.Millisecond)
	f.mu.Unlock()
	waitFor(t, 2*time.Second, "a second cut", func() bool { return logged("RATE_LIMITED") == 2 })
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Logf("cut to %.1f/s; %d events refused in all", cut, f.rateLimited)
}

// A board deleted under the carrier (213 "Presentation deleted", then the
// server lets go) is left alone for minutes: no socket, and a look - a guest
// sign-in - only at each step of the backoff, every step longer while the
// sign-in says 250 "no such board". Here the steps are milliseconds.
func TestBoardsLeavesADeletedBoardAlone(t *testing.T) {
	prev := boardsGoneBackoff
	boardsGoneBackoff = []time.Duration{300 * time.Millisecond, 600 * time.Millisecond, 900 * time.Millisecond}
	t.Cleanup(func() { boardsGoneBackoff = prev })
	logged := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := fakeCarrier(t)
	var mu sync.Mutex
	var looks []time.Time
	a.auth = func(hash, name string) (boardsInfo, error) {
		mu.Lock()
		looks = append(looks, time.Now())
		n := len(looks)
		mu.Unlock()
		if n <= 2 {
			return boardsInfo{}, &boardsGoneError{why: `request-guest-token: {"error":{"code":250}}`}
		}
		f.mu.Lock()
		f.deleted = false // a board again (a test only: a deleted one stays deleted)
		f.mu.Unlock()
		return fakeGuest(host, name), nil
	}
	go a.connectLoop(fakeGuest(host, "guest_aaaaaa"))
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)

	f.mu.Lock()
	f.deleted = true
	f.mu.Unlock()
	deleted := time.Now()
	if err := a.Send([]byte("into a deleted board")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "carrier down", func() bool { return !a.IsConnected() })
	f.mu.Lock()
	sockets := f.sockets
	f.mu.Unlock()
	waitFor(t, 5*time.Second, "carrier up on the board again", a.IsConnected)

	mu.Lock()
	got := append([]time.Time(nil), looks...)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("%d looks, want 3 (gone, gone, there)", len(got))
	}
	last := deleted
	for i, at := range got {
		if gap := at.Sub(last); gap < boardsGoneBackoff[i] {
			t.Fatalf("look %d came %v after the one before, want at least %v", i+1, gap, boardsGoneBackoff[i])
		}
		last = at
	}
	f.mu.Lock()
	dialed := f.sockets - sockets
	f.mu.Unlock()
	if dialed != 1 {
		t.Fatalf("%d sockets, want 1: only once the sign-in let a guest in", dialed)
	}
	a.goneMu.Lock()
	streak := a.goneStreak
	a.goneMu.Unlock()
	if streak != 0 {
		t.Fatalf("streak %d after the join", streak)
	}
	if n := logged("the board is gone"); n != 3 {
		t.Fatalf("%d 'the board is gone' lines, want 3", n)
	}
	if n := logged("lets a guest in again"); n != 1 {
		t.Fatalf("%d 'lets a guest in again' lines, want 1", n)
	}
}

// Start on a board that is gone does not ask again before the next look is
// due: the session's restarts come every few seconds, the looks minutes apart.
func TestBoardsStartLeavesADeletedBoardAlone(t *testing.T) {
	prev := boardsGoneBackoff
	boardsGoneBackoff = []time.Duration{300 * time.Millisecond}
	t.Cleanup(func() { boardsGoneBackoff = prev })
	tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, transport.DefaultConfig())
	t.Cleanup(func() { _ = tr.Stop() })
	var looks atomic.Int32
	tr.auth = func(hash, name string) (boardsInfo, error) {
		looks.Add(1)
		return boardsInfo{}, &boardsGoneError{why: `request-guest-token: {"error":{"code":250}}`}
	}
	if err := tr.Start(); !isBoardsGone(err) || looks.Load() != 1 {
		t.Fatalf("Start: %v, %d looks", err, looks.Load())
	}
	if err := tr.Start(); !isBoardsGone(err) || looks.Load() != 1 {
		t.Fatalf("Start again at once: %v, %d looks, want no new one", err, looks.Load())
	}
	time.Sleep(400 * time.Millisecond) // past the step and its jitter
	if err := tr.Start(); !isBoardsGone(err) || looks.Load() != 2 {
		t.Fatalf("Start after the step: %v, %d looks, want 2", err, looks.Load())
	}
}

// Live (2026-12-11), after a 213 "Presentation deleted" the board's sign-in
// still let guests in while its socket answered the handshake 404, and the
// carrier signed in every half minute. A 404 to a fresh sign-in is the board
// gone: a look - a sign-in and one handshake - only at each backoff step.
func TestBoardsLeavesABoardWhoseSocketIsGone(t *testing.T) {
	prev := boardsGoneBackoff
	boardsGoneBackoff = []time.Duration{300 * time.Millisecond, 600 * time.Millisecond}
	t.Cleanup(func() { boardsGoneBackoff = prev })
	logged := logLines(t)
	f := newFakeSocketBoard()
	f.socket404 = true
	host := startFakeBoard(t, f)
	a := fakeCarrier(t)
	var signIns atomic.Int32
	a.auth = func(hash, name string) (boardsInfo, error) {
		signIns.Add(1)
		return fakeGuest(host, name), nil
	}
	go a.connectLoop(fakeGuest(host, "guest_aaaaaa"))
	waitFor(t, 3*time.Second, "three handshakes", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.dials) >= 3
	})
	f.mu.Lock()
	dials := append([]time.Time(nil), f.dials...)
	f.socket404 = false // the next look finds the board
	f.mu.Unlock()
	for i, step := range boardsGoneBackoff {
		if gap := dials[i+1].Sub(dials[i]); gap < step {
			t.Fatalf("handshake %d came %v after the one before, want at least %v", i+2, gap, step)
		}
	}
	if n := signIns.Load(); n != int32(len(dials)-1) {
		t.Fatalf("%d sign-ins for %d handshakes, want one before each after the first", n, len(dials))
	}
	waitFor(t, 3*time.Second, "carrier up once the socket knows the board", a.IsConnected)
	a.goneMu.Lock()
	streak := a.goneStreak
	a.goneMu.Unlock()
	if streak != 0 {
		t.Fatalf("streak %d after the join", streak)
	}
	if n := logged("answers 404 to a fresh sign-in"); n != 3 {
		t.Fatalf("%d 'answers 404' lines, want 3", n)
	}
}

// A 404 from the socket of an older sign-in may mean only a stale token or
// socket server: the carrier signs in again at once, not after reauthAfter
// short connections, and a 404 to that sign-in is the board gone.
func TestBoardsSignsInAgainWhenTheSocketForgetsTheBoard(t *testing.T) {
	prev := boardsGoneBackoff
	boardsGoneBackoff = []time.Duration{time.Minute}
	t.Cleanup(func() { boardsGoneBackoff = prev })
	logged := logLines(t)
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := fakeCarrier(t)
	var signIns atomic.Int32
	a.auth = func(hash, name string) (boardsInfo, error) {
		signIns.Add(1)
		return fakeGuest(host, name), nil
	}
	go a.connectLoop(fakeGuest(host, "guest_aaaaaa"))
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	f.mu.Lock()
	f.socket404 = true
	f.mu.Unlock()
	for _, p := range f.peers() {
		p.send("41") // the server lets go of the socket
	}
	waitFor(t, 5*time.Second, "the board found gone", func() bool { return logged("answers 404 to a fresh sign-in") == 1 })
	if n := signIns.Load(); n != 1 {
		t.Fatalf("%d sign-ins, want 1, right after the first 404", n)
	}
	if n := logged("since its socket did not know the board"); n != 1 {
		t.Fatalf("%d 'did not know the board' lines, want 1", n)
	}
	f.mu.Lock()
	dials := len(f.dials)
	f.mu.Unlock()
	if dials != 3 {
		t.Fatalf("%d handshakes, want 3: the join, the stale 404, the fresh 404", dials)
	}
}

// ready says when take would spend an event, and spends nothing itself: the
// batching layer looks before it builds a batch, and Send takes afterwards.
func TestBoardsPaceReadySpendsNothing(t *testing.T) {
	p := newBoardsPace(10, 5)
	now := time.Now()
	if w := p.ready(now, boardsPaceReserve); w != 0 {
		t.Fatalf("a full budget: ready %v", w)
	}
	for i := 0; i < 2; i++ { // 5 tokens, 3 of them the drops' reserve
		if w := p.take(now, boardsPaceReserve); w != 0 {
			t.Fatalf("take %d: %v", i+1, w)
		}
	}
	for i := 0; i < 3; i++ {
		if w := p.ready(now, boardsPaceReserve); w != 100*time.Millisecond {
			t.Fatalf("look %d: ready %v, want 100ms (an event at 10 a second)", i+1, w)
		}
	}
	if w := p.take(now.Add(100*time.Millisecond), boardsPaceReserve); w != 0 {
		t.Fatalf("take once the slot came: %v", w)
	}
}

// The slot wait holds nothing while no socket is up: Send fails then, and
// the batching layer retries.
func TestBoardsSlotWaitWithoutASocket(t *testing.T) {
	tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, transport.DefaultConfig())
	t.Cleanup(func() { _ = tr.Stop() })
	done := make(chan bool, 1)
	go func() { done <- tr.WaitSendSlot(nil) }()
	select {
	case waited := <-done:
		if waited {
			t.Fatal("waited with no socket up")
		}
	case <-time.After(time.Second):
		t.Fatal("WaitSendSlot held with no socket up")
	}
}

// On a live socket the slot wait lasts until the budget allows an event, and
// the event then goes without a wait of its own.
func TestBoardsSlotWaitOnASocket(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := joinFakeBoard(t, host, "guest_aaaaaa")
	waitFor(t, 3*time.Second, "carrier up", a.IsConnected)
	sess := a.session.Load()
	sess.pace.mu.Lock()
	sess.pace.tokens, sess.pace.last = boardsPaceReserve, time.Now() // the data's share spent
	sess.pace.mu.Unlock()
	began := time.Now()
	if !a.WaitSendSlot(nil) {
		t.Fatal("did not wait with the budget spent")
	}
	want := time.Duration(float64(time.Second) / a.eventRate)
	if took := time.Since(began); took < want*8/10 {
		t.Fatalf("waited %v, want about %v (one event at %.0f a second)", took, want, a.eventRate)
	}
	began = time.Now()
	if err := a.Send([]byte("right after the slot")); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > want/2 {
		t.Fatalf("Send waited %v after the slot wait", took)
	}
}

// The guest sign-in tells a deleted board (HTTP 200 {"error":{"code":250}}, no
// token) from any other failure.
func TestBoardsSignInSeesADeletedBoard(t *testing.T) {
	var gone atomic.Bool
	gone.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			http.Redirect(w, r, "https://"+boardsBase+"/", http.StatusFound)
			return
		}
		if gone.Load() {
			_, _ = w.Write([]byte(`{"error":{"code":250}}`))
			return
		}
		_, _ = w.Write([]byte(`{"redirect":"https://boards.yandex.ru"}`))
	}))
	defer srv.Close()
	prev := boardsAPITransport
	boardsAPITransport = toServer{srv}
	t.Cleanup(func() { boardsAPITransport = prev })
	tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, transport.DefaultConfig())
	if _, err := tr.authorize(testBoardHash, "guest_aaaaaa"); !isBoardsGone(err) || !strings.Contains(err.Error(), "250") {
		t.Fatalf("a deleted board: %v", err)
	}
	gone.Store(false)
	if _, err := tr.authorize(testBoardHash, "guest_aaaaaa"); err == nil || isBoardsGone(err) {
		t.Fatalf("no token for another reason: %v, want an error that is not 'gone'", err)
	}
}

func TestParseBoardsError(t *testing.T) {
	for _, c := range []struct {
		raw      string
		code     int
		security string
		gone     bool
	}{
		{`4310294[{"error":{"code":200,"securityCode":"RATE_LIMITED"}}]`, 200, "RATE_LIMITED", false},
		{`431945[{"error":{"code":213,"description":"Presentation deleted: presentation=9e7e75eb"}}]`, 213, "", true},
		{`{"error":{"code":250}}`, 250, "", true},
		{`{"error":{"code":"250"}}`, 250, "", true},
		{`4312[{"error":{"code":200,"securityCode":"PAYLOAD_TOO_LARGE"}}]`, 200, "PAYLOAD_TOO_LARGE", false},
	} {
		e := parseBoardsError([]byte(c.raw))
		if e == nil || e.code != c.code || e.securityCode != c.security || boardsGoneCode(e.code) != c.gone {
			t.Fatalf("%s: %+v", c.raw, e)
		}
	}
	for _, raw := range []string{`4312[{"result":true}]`, `{"redirect":"https://boards.yandex.ru"}`, ``, `43`} {
		if e := parseBoardsError([]byte(raw)); e != nil {
			t.Fatalf("%s: %+v, want no error", raw, e)
		}
	}
}
