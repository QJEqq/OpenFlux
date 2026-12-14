package cupsonline

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// cups.online refuses whatever an address over its limit asks, the room's
// document on the way in too. The rooms are fine, and only time helps: they
// wait it out, with hardly a request meanwhile, and the tunnel works once the
// limit lets go. Before, each was retried at once with fresh tokens and given
// up for closed after five refusals in a few seconds; the requests of it kept
// the address over the limit, and a new channel never came up (live,
// 2026-12-14).
func TestRoomsWaitOutTheAddressLimit(t *testing.T) {
	f := newFakeCups(t)
	t.Setenv("CUPS_STRIPE", "")
	cfg := fastConfig()
	cfg.NumRooms = 8
	refuse := func(on bool) {
		f.locked(func() { f.limitN, f.limitWindow, f.limitTimes = 0, time.Hour, []time.Time{time.Now()} })
		if on {
			f.locked(func() { f.limitN = 1 })
		}
	}
	refuse(true)
	exit := mustStart(t, "", false, cfg)
	time.Sleep(2 * time.Second) // a pause of 0.2 s, 0.3 s, then 0.4 s each
	for _, ws := range exit.wss {
		if ws.dead.Load() {
			t.Errorf("room %s is given up for closed", shortRoom(ws.roomUUID))
		}
		if n := f.hits(ws.roomUUID); n > 0 {
			t.Errorf("room %s was entered afresh %d times", shortRoom(ws.roomUUID), n)
		}
	}
	var asked int
	f.locked(func() { asked = f.asked })
	if asked > cfg.NumRooms+8 {
		t.Errorf("%d rooms asked %d times in 2 s of refusals", cfg.NumRooms, asked)
	}

	refuse(false)
	client := mustStart(t, exit.RoomList(), true, cfg)
	waitFor(t, 3*time.Second, "all channels up", func() bool { return allConnected(exit) && allConnected(client) })
	for i, p := range [][2]*peer{{exit, client}, {client, exit}} {
		if err := p[0].Send(seqFrame(i)); err != nil {
			t.Fatal(err)
		}
		if got := next(t, p[1]); len(got) != len(seqFrame(i)) {
			t.Fatalf("%d bytes arrived of %d", len(got), len(seqFrame(i)))
		}
	}
}

// A refused start is tried again every few seconds (transport.Session does it),
// and each used to load the pages of all the rooms: 32 in eight seconds, all of
// them answered with 403 (live, 2026-12-14). Now a start within the pause asks
// nothing, the first one after it asks for one page, and once that is let in
// the exit has all its saved rooms back.
func TestRefusedStartAsksOncePerPause(t *testing.T) {
	f := newFakeCups(t)
	t.Setenv("CUPS_STRIPE", "")
	cfg := fastConfig()
	cfg.NumRooms = 8
	first := mustStart(t, "", false, cfg)
	list, created := first.RoomList(), f.roomsCreated()
	first.Stop()

	f.locked(func() { f.refusePages, f.pages = http.StatusForbidden, nil })
	tr := NewCupsonlineTransport(list, transport.DefaultConfig(), false)
	tr.config = cfg
	tr.Receive(func([]byte) {})
	t.Cleanup(func() { tr.Stop() })
	starts := 0
	for begin := time.Now(); time.Since(begin) < 2*time.Second; starts++ {
		if err := tr.Start(); !errors.Is(err, errLimited) {
			t.Fatalf("start %d, all pages refused: %v", starts+1, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	var asked int
	f.locked(func() { asked = len(f.pages) })
	// After 0, 0.2, 0.5, 0.9, 1.3 and 1.7 s.
	if asked < 4 || asked > 7 {
		t.Errorf("%d starts in 2 s of refusals loaded %d pages, want about 6", starts, asked)
	}

	f.locked(func() { f.refusePages = 0 })
	waitFor(t, 2*time.Second, "the start let in", func() bool { return tr.Start() == nil })
	waitFor(t, 3*time.Second, "all rooms up", func() bool {
		for _, ws := range tr.wss {
			if !ws.connected.Load() {
				return false
			}
		}
		return len(tr.wss) == cfg.NumRooms
	})
	if f.roomsCreated() != created || tr.RoomList() != list {
		t.Error("new rooms made over a refusal: the phone's string is lost")
	}
}

// The exits of one host, all restarted at once, take turns entering their saved
// rooms: each has one at once, then the rest come EnterRate a second. And an
// exit whose first saved room is closed, or fails by itself, has the others.
func TestExitsEnterInTurn(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	cfg.NumRooms = 4
	var lists []string
	for range 4 {
		exit := mustStart(t, "", false, cfg)
		lists = append(lists, exit.RoomList())
		exit.Stop()
	}
	cfg.AddrGateFile = filepath.Join(t.TempDir(), "gate")
	cfg.EnterRate, cfg.EnterBurst = 20, 4
	f.locked(func() { f.pages = nil })
	begin := time.Now()
	var exits []*peer
	for _, list := range lists {
		exits = append(exits, mustStart(t, list, false, cfg))
	}
	if d := time.Since(begin); d > 400*time.Millisecond {
		t.Errorf("four starts took %v: each must wait for nobody's turn", d)
	}
	waitFor(t, 5*time.Second, "all channels up", func() bool {
		for _, e := range exits {
			if !allConnected(e) {
				return false
			}
		}
		return true
	})
	var pages []time.Time
	f.locked(func() { pages = f.pages })
	// 16 rooms, 4 of them at once: the last one's turn comes after 12 intervals
	// of 50 ms.
	if d := pages[len(pages)-1].Sub(begin); len(pages) != 16 || d < 500*time.Millisecond || d > 2*time.Second {
		t.Errorf("%d pages loaded within %v, want 16 in some 600 ms", len(pages), d)
	}
}

func TestExitGoesPastAClosedRoom(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	first := mustStart(t, "", false, cfg)
	ids := first.RoomUUIDs()
	first.Stop()
	f.closeRoom(ids[0])
	again := mustStart(t, packRooms(ids), false, cfg)
	waitFor(t, 2*time.Second, "the open rooms up", func() bool {
		return again.wss[1].connected.Load() && again.wss[2].connected.Load()
	})
	if !again.wss[0].dead.Load() {
		t.Error("the closed room is not known to be closed")
	}
	again.Stop()

	// One room that only fails must not keep the others from starting.
	f.locked(func() { f.failPages[ids[1]] = 1000 })
	tr := NewCupsonlineTransport(packRooms(ids[1:]), transport.DefaultConfig(), false)
	tr.config = cfg
	tr.Receive(func([]byte) {})
	t.Cleanup(func() { tr.Stop() })
	if err := tr.Start(); err == nil {
		t.Fatal("the first room fails, want the start to")
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("the next start begins with the other room: %v", err)
	}
	waitFor(t, 2*time.Second, "the other room up", func() bool { return tr.wss[1].connected.Load() })
}

// The page, the subscription token and the socket's own replies can be refused
// for the limit as well.
func TestTheLimitIsToldFromOtherRefusals(t *testing.T) {
	var page, token int
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := page
		if r.Method == http.MethodPost {
			code = token
		}
		if code != http.StatusOK {
			http.Error(w, "refused", code)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "csrftoken", Value: "c", Path: "/"})
		w.Write([]byte(`<meta name="centrifuge-connection-token" content="t"><meta name="centrifuge-connection-url" content="` + srv.URL + `/connection">
<meta name="centrifuge-subscription-token-url" content="` + srv.URL + `/sub/">
<div data-room="{&quot;uuid&quot;: &quot;11111111-1111-1111-1111-111111111111&quot;}" data-user="{&quot;uuid&quot;: &quot;22222222-2222-2222-2222-222222222222&quot;}">`))
	}))
	defer srv.Close()
	for _, c := range []struct {
		page, token int
		limited     bool
	}{{429, 200, true}, {403, 200, true}, {200, 429, true}, {502, 200, false}, {200, 403, false}} {
		page, token = c.page, c.token
		if _, err := authorize(t.Context(), srv.URL+"/live-coding/", nil); err == nil || errors.Is(err, errLimited) != c.limited {
			t.Errorf("page %d, token %d: %v", c.page, c.token, err)
		}
	}
	for reply, limited := range map[string]bool{
		`{"id":2,"error":{"code":429,"message":"Превышено допустимое число отправок запроса."}}`: true,
		`{"id":2,"error":{"code":103,"message":"permission denied"}}`:                            false,
	} {
		if ok, err := matchReply([]byte(reply), 2); !ok || err == nil || errors.Is(err, errLimited) != limited {
			t.Errorf("%s: %v, %v", reply, ok, err)
		}
	}
}
