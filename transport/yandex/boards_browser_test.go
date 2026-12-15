package yandex

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	mrand "math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// What the board's own page says of each kind of browser: its browserVersion()
// run on 2026-12-12 with that browser's navigator and screen. Compared as text:
// the order of the fields is the page's too.
func TestBoardsDeviceIsWhatThePageSays(t *testing.T) {
	want := []string{
		`{"screen":"1920 x 1080","screen_width":1920,"screen_height":1080,"browser":"Chrome","browserVersion":"160.0.0.0","browserMajorVersion":160,"mobile":false,"os":"Windows","osVersion":"NT 4.0","osMajorVersion":null,"cookies":true,"flashVersion":"no check","agent":"Chrome","appVersion":"5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Safari/537.36","userAgent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Safari/537.36","appName":"Netscape","platform":"Win32"}`,
		`{"screen":"1920 x 1080","screen_width":1920,"screen_height":1080,"browser":"Chrome","browserVersion":"159.0.0.0","browserMajorVersion":159,"mobile":false,"os":"Windows","osVersion":"NT 4.0","osMajorVersion":null,"cookies":true,"flashVersion":"no check","agent":"Chrome","appVersion":"5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0","userAgent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0","appName":"Netscape","platform":"Win32"}`,
		`{"screen":"1920 x 1080","screen_width":1920,"screen_height":1080,"browser":"Firefox","browserVersion":"162.0","browserMajorVersion":162,"mobile":false,"os":"Windows","osVersion":"NT 4.0","osMajorVersion":null,"cookies":true,"flashVersion":"no check","agent":"Firefox","appVersion":"5.0 (Windows)","userAgent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:162.0) Gecko/20100101 Firefox/162.0","appName":"Netscape","platform":"Win32"}`,
		`{"screen":"1440 x 900","screen_width":1440,"screen_height":900,"browser":"Chrome","browserVersion":"160.0.0.0","browserMajorVersion":160,"mobile":false,"os":"Mac OS X","osVersion":"10_15_7","osMajorVersion":10,"cookies":true,"flashVersion":"no check","agent":"Chrome","appVersion":"5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Safari/537.36","userAgent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Safari/537.36","appName":"Netscape","platform":"MacIntel"}`,
	}
	for i, k := range boardsBrowserKinds {
		s := boardsWindowsScreens[0]
		if k.mac {
			s = boardsMacScreens[0]
		}
		got, _ := json.Marshal(boardsBrowser{kind: k, major: k.major, width: s.width, height: s.height}.device())
		if string(got) != want[i] {
			t.Errorf("%s:\n got  %s\n want %s", k.name, got, want[i])
		}
	}
}

// The lists Chrome itself has sent.
func TestChromiumBrands(t *testing.T) {
	for major, want := range map[int]string{
		120: `"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"`,
		121: `"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"`,
		122: `"Chromium";v="122", "Not(A:Brand";v="24", "Google Chrome";v="122"`,
		123: `"Google Chrome";v="123", "Not:A-Brand";v="8", "Chromium";v="123"`,
		124: `"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"`,
		125: `"Google Chrome";v="125", "Chromium";v="125", "Not.A/Brand";v="24"`,
		131: `"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"`,
	} {
		if got := chromiumBrands("Google Chrome", major); got != want {
			t.Errorf("%d:\n got  %s\n want %s", major, got, want)
		}
	}
}

// The version grows with the calendar, slower than the real one, and a clock
// set wrong does not make a version nobody has seen.
func TestBoardsBrowserVersionFollowsTheCalendar(t *testing.T) {
	day := func(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 12, 0, 0, 0, time.UTC) }
	chrome, edge, firefox := boardsBrowserKinds[0], boardsBrowserKinds[1], boardsBrowserKinds[2]
	for _, c := range []struct {
		kind *boardsBrowserKind
		now  time.Time
		want int
	}{
		{chrome, day(2026, 12, 12), 160}, {edge, day(2026, 12, 12), 159}, {firefox, day(2026, 12, 12), 162},
		{chrome, day(2026, 12, 29), 160}, {chrome, day(2026, 12, 31), 161},
		{chrome, day(2027, 12, 12), 177}, {edge, day(2027, 12, 12), 176}, {firefox, day(2027, 12, 12), 172},
		{chrome, day(1970, 1, 1), 160}, {firefox, day(2020, 1, 1), 162}, {chrome, day(2090, 1, 1), 260},
	} {
		if got := c.kind.stable(c.now); got != c.want {
			t.Errorf("%s on %s: %d, want %d", c.kind.name, c.now.Format("2006-01-02"), got, c.want)
		}
	}
}

// With a seed a side of a board looks the same at every start; another side,
// board or channel looks different; without a seed every start does.
func TestBoardsLookBelongsToTheChannel(t *testing.T) {
	const hash = testBoardHash
	say := func(l boardsLook) string { d, _ := json.Marshal(l.browser.device()); return l.name + string(d) }
	same, names, kinds := 0, map[string]bool{}, map[string]int{}
	for i := 0; i < 500; i++ {
		seed := fmt.Sprintf("channel %d", i)
		l := newBoardsLook(seed, hash, true)
		if again := newBoardsLook(seed, hash, true); say(again) != say(l) {
			t.Fatalf("the same side came back as %s, was %s", say(again), say(l))
		}
		for _, other := range []boardsLook{newBoardsLook(seed, hash, false),
			newBoardsLook(seed, "f"+hash[1:], true), newBoardsLook(seed+"0", hash, true)} {
			if say(other) == say(l) {
				same++
			}
		}
		names[l.name] = true
		kinds[l.browser.kind.name]++
	}
	if same > 5 {
		t.Errorf("%d of 1500 other sides, boards and channels look the same", same)
	}
	if len(names) < 200 {
		t.Errorf("only %d names in 500 channels", len(names))
	}
	// 72, 12, 10 and 6 of a hundred.
	for name, within := range map[string][2]int{"Chrome, Windows": {310, 410}, "Edge, Windows": {30, 95},
		"Firefox, Windows": {22, 85}, "Chrome, Mac": {8, 60}} {
		if n := kinds[name]; n < within[0] || n > within[1] {
			t.Errorf("%s: %d of 500, want %v", name, n, within)
		}
	}
	names = map[string]bool{}
	for i := 0; i < 100; i++ {
		names[newBoardsLook("", hash, true).name] = true
	}
	if len(names) < 40 {
		t.Errorf("only %d names in 100 starts without a seed", len(names))
	}
}

// The shares and the screens' shares are out of a hundred, or the last of them
// would get too much or nothing.
func TestBoardsSharesAddUp(t *testing.T) {
	sum := 0
	for _, k := range boardsBrowserKinds {
		sum += k.share
	}
	windows, mac := 0, 0
	for _, s := range boardsWindowsScreens {
		windows += s.share
	}
	for _, s := range boardsMacScreens {
		mac += s.share
	}
	if sum != 100 || windows != 100 || mac != 100 {
		t.Fatalf("browsers %d, Windows screens %d, Mac screens %d", sum, windows, mac)
	}
}

// Every kind says the same of itself in every request, and only what such a
// browser sends: Firefox has no client hints, and no one sends them with a
// socket's handshake.
func TestBoardsHeadersOfABrowser(t *testing.T) {
	for _, k := range boardsBrowserKinds {
		b := boardsBrowser{kind: k, major: k.major, width: 1, height: 1}
		page, api, socket := http.Header{}, http.Header{}, http.Header{}
		b.openPage(page)
		b.callAPI(api)
		b.openSocket(socket)
		for where, h := range map[string]http.Header{"page": page, "api": api, "socket": socket} {
			if h.Get("User-Agent") != b.device().UserAgent {
				t.Errorf("%s, %s: User-Agent %q, the device says %q", k.name, where, h.Get("User-Agent"), b.device().UserAgent)
			}
			if h.Get("Accept-Language") != boardsLanguages {
				t.Errorf("%s, %s: Accept-Language %q", k.name, where, h.Get("Accept-Language"))
			}
			hints := where != "socket" && !k.firefox
			system := map[bool]string{false: `"Windows"`, true: `"macOS"`}[k.mac]
			if !hints {
				system = ""
			}
			if got := strings.Join(h["sec-ch-ua-platform"], ""); got != system {
				t.Errorf("%s, %s: sec-ch-ua-platform %q, want %q", k.name, where, got, system)
			}
			if got := strings.Join(h["sec-ch-ua"], ""); (got != "") != hints || (hints && !strings.Contains(got, k.brand)) {
				t.Errorf("%s, %s: sec-ch-ua %q", k.name, where, got)
			}
		}
	}
}

// oneBoard is a whole board.yandex.ru: the page, the API a guest signs in with
// and the socket, and the headers each was asked with.
type oneBoard struct {
	*fakeSocketBoard
	host string

	mu      sync.Mutex
	asked   map[string]http.Header
	device  json.RawMessage
	guestAs string
}

func (o *oneBoard) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	what := "socket"
	var body struct{ Action, Content string }
	switch {
	case strings.HasPrefix(r.URL.Path, "/whiteboard"):
		what = "page"
	case r.URL.Path == "/api":
		_ = json.NewDecoder(r.Body).Decode(&body)
		what = body.Action
	}
	o.mu.Lock()
	o.asked[what] = r.Header.Clone()
	o.mu.Unlock()
	switch what {
	case "socket":
		o.fakeSocketBoard.ServeHTTP(w, r)
	case "request-guest-token":
		raw, _ := base64.StdEncoding.DecodeString(body.Content)
		var c struct{ Name string }
		_ = json.Unmarshal(raw, &c)
		o.mu.Lock()
		o.guestAs = c.Name
		o.mu.Unlock()
		http.SetCookie(w, &http.Cookie{Name: "token_" + testBoardHash, Path: "/",
			Value: "x." + base64.RawURLEncoding.EncodeToString([]byte(`{"u":"00000000000000000000000000000001"}`)) + ".x"})
		_, _ = w.Write([]byte(`{}`))
	case "get-whiteboard-info":
		_, _ = fmt.Fprintf(w, `{"presentation":{"properties":{"current_slide":"dash"}},"socket_servers":[{"ip":%q}]}`, o.host)
	}
}

// A carrier from Start to the board: the page, the API, the socket and what
// the board is told of the device all show one browser, the channel's own, and
// the same one after a restart.
func TestBoardsCarrierShowsOneBrowser(t *testing.T) {
	one := &oneBoard{fakeSocketBoard: newFakeSocketBoard(), asked: map[string]http.Header{}}
	one.subscribed = func(data json.RawMessage) {
		var d struct {
			Options struct{ Device json.RawMessage }
		}
		_ = json.Unmarshal(data, &d)
		one.mu.Lock()
		one.device = d.Options.Device
		one.mu.Unlock()
	}
	one.host = startFakeBoardWith(t, one)
	api := httptest.NewServer(one)
	defer api.Close()
	prev := boardsAPITransport
	boardsAPITransport = toServer{api}
	t.Cleanup(func() { boardsAPITransport = prev })

	run := func(seed string) (look string) {
		cfg := transport.DefaultConfig()
		cfg.LookSeed = seed
		tr := NewBoardsTransport("https://"+boardsBase+"/whiteboard/?hash="+testBoardHash, cfg)
		tr.SetExit(true)
		if err := tr.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tr.Stop() }()
		waitFor(t, 5*time.Second, "carrier up", tr.IsConnected)
		one.mu.Lock()
		defer one.mu.Unlock()
		var d boardsDevice
		if err := json.Unmarshal(one.device, &d); err != nil {
			t.Fatalf("device %s: %v", one.device, err)
		}
		if want, _ := json.Marshal(tr.look.browser.device()); string(want) != string(one.device) {
			t.Errorf("the board was told of %s, want %s", one.device, want)
		}
		for _, what := range []string{"page", "request-guest-token", "get-whiteboard-info", "socket"} {
			h := one.asked[what]
			if h == nil {
				t.Fatalf("%s was not asked for", what)
			}
			if h.Get("User-Agent") != d.UserAgent || h.Get("Accept-Language") != boardsLanguages {
				t.Errorf("%s: asked by %q in %q, the device says %q", what, h.Get("User-Agent"), h.Get("Accept-Language"), d.UserAgent)
			}
		}
		if one.guestAs != tr.GuestName() {
			t.Errorf("signed in as %q, want %q", one.guestAs, tr.GuestName())
		}
		return one.guestAs + " " + string(one.device)
	}
	first := run("a channel's secret")
	if again := run("a channel's secret"); again != first {
		t.Errorf("after a restart the board sees\n %s\nbefore it\n %s", again, first)
	}
	if other := run("another channel's secret"); other == first {
		t.Errorf("another channel looks the same: %s", other)
	}
}

// Somebody else of our name coming to the board - a second device with the
// channel's key - does not change who we are there.
func TestBoardsNamesakeIsNotUs(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := fakeCarrier(t)
	go a.connectLoop(fakeGuest(host, a.GuestName()))
	waitFor(t, 5*time.Second, "carrier up", a.IsConnected)
	sess := a.session.Load()
	us := *sess.creatorHash.Load()
	for _, p := range f.peers() {
		p.send(fmt.Sprintf(`42["dashboard",{"action":"participant-connected","data":{"participant":{"session":"","hash":%q,"name":%q,"editor":true}}}]`,
			strings.Repeat("e", 32), a.GuestName()))
		p.send(`42["dashboard",{"action":"participant-connected","data":{"participant":{"session":"after","hash":"x","name":"another","editor":true}}}]`)
		p.send("2")
	}
	// The carrier answers a ping on the goroutine that reads the socket, so
	// the pong means both arrivals were handled before it.
	waitFor(t, 3*time.Second, "the arrivals", func() bool {
		for _, p := range f.peers() {
			if p.pongs.Load() == 0 {
				return false
			}
		}
		return true
	})
	if got := *sess.creatorHash.Load(); got != us {
		t.Fatalf("we are %s now, were %s", got, us)
	}
}

// The wizard is two people: the owner in the commonest browser and the guest
// who tries the link in some other, neither of them a phone.
func TestCreateBoardLooksLikePeople(t *testing.T) {
	wait := boardsGuestWait
	boardsGuestWait = time.Millisecond
	t.Cleanup(func() { boardsGuestWait = wait })
	var mu sync.Mutex
	agents := map[bool]map[string]int{true: {}, false: {}} // by "is the owner"
	f := &fakeBoards{openOn: "update-dashboard-presentation", lag: 2, csrfIn: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		agents[r.Header.Get("Referer") == "https://"+boardsBase+"/cabinet/"][r.Header.Get("User-Agent")]++
		mu.Unlock()
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	jar, _ := cookiejar.New(nil)
	if _, err := createBoard(context.Background(), &http.Client{Jar: jar, Transport: toServer{srv}},
		&http.Client{Transport: toServer{srv}}, ""); err != nil {
		t.Fatal(err)
	}
	if n := agents[true][commonBoardsBrowser(time.Now()).userAgent()]; n != 4 || len(agents[true]) != 1 {
		t.Errorf("the owner's calls came from %v", agents[true])
	}
	if len(agents[false]) != 1 {
		t.Errorf("the guest's calls came from %v", agents[false])
	}
	for ua := range agents[false] {
		if strings.Contains(ua, "Android") || !strings.HasPrefix(ua, "Mozilla/5.0 (") {
			t.Errorf("the guest is %q", ua)
		}
	}
}

// Drawn from any source a browser is whole: a known kind, a version no newer
// than the maker's, a screen of its system.
func TestNewBoardsBrowserIsWhole(t *testing.T) {
	rng, now := mrand.New(mrand.NewSource(7)), time.Now()
	old := 0
	for i := 0; i < 2000; i++ {
		b := newBoardsBrowser(rng, now)
		if d := b.kind.stable(now) - b.major; d == 1 {
			old++
		} else if d != 0 {
			t.Fatalf("%s: the stable one is %d", b, b.kind.stable(now))
		}
		ok := false
		for _, s := range map[bool][]boardsScreen{false: boardsWindowsScreens, true: boardsMacScreens}[b.kind.mac] {
			ok = ok || (s.width == b.width && s.height == b.height)
		}
		if !ok {
			t.Fatalf("%s with a screen of %d x %d", b, b.width, b.height)
		}
	}
	if old < 400 || old > 600 {
		t.Errorf("%d of 2000 a version behind, want about a quarter", old)
	}
}
