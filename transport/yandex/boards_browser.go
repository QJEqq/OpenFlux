package yandex

import (
	"fmt"
	mrand "math/rand"
	"net/http"
	"strings"
	"time"
)

// boardsBrowser is the browser a side of a board says it is.
//
// The carrier used to say one thing everywhere: "Android 15; Pixel 9", Chrome
// 153, next to the platform of a Mac and a screen of 674 x 619. That is what
// Chrome's own phone view showed in September 2026, on a Mac, in a window of
// that size: the view changes the browser's string and not its platform. No
// browser people use says it, and every OpenFlux did. Now a side has a
// browser out of a few kinds people do use, and all it says of itself - the
// headers, the device the board is told of - comes from here, so that no two
// places disagree.
//
// Desktops only: the captcha's answer (buildCaptchaFingerprint) describes one.
// No Yandex Browser: Yandex knows best what its own looks like.
type boardsBrowser struct {
	kind          *boardsBrowserKind
	major         int // the version, "160" of 160.0.0.0
	width, height int // the screen
}

// boardsBrowserKind is a browser on a system.
type boardsBrowserKind struct {
	name    string // for the log
	share   int    // how many of a hundred sides get it
	mac     bool   // else Windows
	firefox bool   // else of Chromium
	brand   string // what a Chromium calls itself in sec-ch-ua
	suffix  string // what it adds to Chrome's string, with %d for the version

	// The stable version on a day, and how often to count another one since.
	// The real ones come oftener (Chrome every two weeks, Firefox every
	// four): a browser a few versions behind is an ordinary sight, one ahead
	// of its maker is not.
	major int
	since time.Time
	every time.Duration
}

const boardsWeek = 7 * 24 * time.Hour

// boardsBrowserKinds is roughly what desktops in Russia run (StatCounter,
// November 2026), without Yandex Browser and Opera.
var boardsBrowserKinds = []*boardsBrowserKind{
	{name: "Chrome, Windows", share: 72, brand: "Google Chrome",
		major: 160, since: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC), every: 3 * boardsWeek},
	{name: "Edge, Windows", share: 12, brand: "Microsoft Edge", suffix: " Edg/%d.0.0.0",
		major: 159, since: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), every: 3 * boardsWeek},
	{name: "Firefox, Windows", share: 10, firefox: true,
		major: 162, since: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC), every: 5 * boardsWeek},
	{name: "Chrome, Mac", share: 6, mac: true, brand: "Google Chrome",
		major: 160, since: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC), every: 3 * boardsWeek},
}

// boardsScreen is a screen and how many of a hundred have it.
type boardsScreen struct{ width, height, share int }

var (
	boardsWindowsScreens = []boardsScreen{{1920, 1080, 54}, {1536, 864, 15}, {1366, 768, 11},
		{2560, 1440, 9}, {1600, 900, 5}, {1280, 720, 4}, {1440, 900, 2}}
	boardsMacScreens = []boardsScreen{{1440, 900, 35}, {1512, 982, 25}, {1470, 956, 20},
		{1728, 1117, 12}, {1680, 1050, 8}}
)

// newBoardsBrowser draws a browser: its kind, its version on the given day
// (one in four has not updated yet) and its screen.
func newBoardsBrowser(rng *mrand.Rand, now time.Time) boardsBrowser {
	b := boardsBrowser{kind: boardsBrowserKinds[0]}
	n := rng.Intn(100)
	for _, k := range boardsBrowserKinds {
		if n -= k.share; n < 0 {
			b.kind = k
			break
		}
	}
	b.major = b.kind.stable(now)
	if rng.Intn(4) == 0 {
		b.major--
	}
	screens := boardsWindowsScreens
	if b.kind.mac {
		screens = boardsMacScreens
	}
	b.width, b.height = screens[0].width, screens[0].height
	n = rng.Intn(100)
	for _, s := range screens {
		if n -= s.share; n < 0 {
			b.width, b.height = s.width, s.height
			break
		}
	}
	return b
}

// commonBoardsBrowser is the browser most people have.
func commonBoardsBrowser(now time.Time) boardsBrowser {
	k, s := boardsBrowserKinds[0], boardsWindowsScreens[0]
	return boardsBrowser{kind: k, major: k.stable(now), width: s.width, height: s.height}
}

// stable is the version to claim on the given day. A clock set wrong moves it
// by no more than a hundred.
func (k *boardsBrowserKind) stable(now time.Time) int {
	n := int(now.Sub(k.since) / k.every)
	if n < 0 {
		n = 0
	} else if n > 100 {
		n = 100
	}
	return k.major + n
}

// String names the browser for the log.
func (b boardsBrowser) String() string {
	name, system, _ := strings.Cut(b.kind.name, ", ")
	return fmt.Sprintf("%s %d, %s", name, b.major, system)
}

// userAgent is the browser's string. Chrome and Edge give no more than this
// whatever the system's real version is; so does Firefox.
func (b boardsBrowser) userAgent() string {
	if b.kind.firefox {
		return fmt.Sprintf("Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:%d.0) Gecko/20100101 Firefox/%d.0", b.major, b.major)
	}
	system := "Windows NT 10.0; Win64; x64"
	if b.kind.mac {
		system = "Macintosh; Intel Mac OS X 10_15_7"
	}
	ua := fmt.Sprintf("Mozilla/5.0 (%s) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%d.0.0.0 Safari/537.36", system, b.major)
	if b.kind.suffix != "" {
		ua += fmt.Sprintf(b.kind.suffix, b.major)
	}
	return ua
}

// boardsLanguages is what a browser with a Russian interface asks for, Chrome
// and Firefox alike.
const boardsLanguages = "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"

// identify puts into a request's headers what the browser says of itself.
// Client hints are Chromium's; Firefox sends none, and nobody sends them with
// a socket's handshake. The site speaks HTTP/1.1, where Chrome writes their
// names in small letters.
func (b boardsBrowser) identify(h http.Header, hints bool) {
	h.Set("User-Agent", b.userAgent())
	h.Set("Accept-Language", boardsLanguages)
	if !hints || b.kind.firefox {
		return
	}
	system := `"Windows"`
	if b.kind.mac {
		system = `"macOS"`
	}
	h["sec-ch-ua"] = []string{chromiumBrands(b.kind.brand, b.major)}
	h["sec-ch-ua-mobile"] = []string{"?0"}
	h["sec-ch-ua-platform"] = []string{system}
}

// openPage are the headers a page is opened with, from another one of the
// same site.
func (b boardsBrowser) openPage(h http.Header) {
	b.identify(h, true)
	accept := "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7"
	if b.kind.firefox {
		accept = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
	}
	h.Set("Accept", accept)
	h.Set("Upgrade-Insecure-Requests", "1")
	h.Set("Sec-Fetch-Dest", "document")
	h.Set("Sec-Fetch-Mode", "navigate")
	h.Set("Sec-Fetch-Site", "same-origin")
	h.Set("Sec-Fetch-User", "?1")
}

// callAPI are the headers of the page's own calls (jQuery's, with JSON).
func (b boardsBrowser) callAPI(h http.Header) {
	b.identify(h, true)
	h.Set("Accept", "application/json, text/javascript, */*; q=0.01")
	h.Set("Content-Type", "application/json")
	h.Set("X-Requested-With", "XMLHttpRequest")
	h.Set("Origin", "https://"+boardsBase)
	h.Set("Sec-Fetch-Dest", "empty")
	h.Set("Sec-Fetch-Mode", "cors")
	h.Set("Sec-Fetch-Site", "same-origin")
}

// openSocket are the headers of the socket's handshake.
func (b boardsBrowser) openSocket(h http.Header) {
	b.identify(h, false)
	h.Set("Origin", "https://"+boardsBase)
	h.Set("Pragma", "no-cache")
	h.Set("Cache-Control", "no-cache")
}

// chromiumBrands is the sec-ch-ua header of a Chromium of the given version:
// its brand, "Chromium" and a made-up one that keeps sites from relying on the
// list. The made-up name and the order follow from the version
// (GetGreasedUserAgentBrandVersion and ShuffleBrandList in Chromium's
// components/embedder_support/user_agent_utils.cc).
func chromiumBrands(brand string, major int) string {
	signs := []string{" ", "(", ":", "-", ".", "/", ")", ";", "=", "?", "_"}
	orders := [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	madeUp := "Not" + signs[major%len(signs)] + "A" + signs[(major+1)%len(signs)] + "Brand"
	list := [3]string{
		fmt.Sprintf(`"%s";v="%s"`, madeUp, []string{"8", "99", "24"}[major%3]),
		fmt.Sprintf(`"Chromium";v="%d"`, major),
		fmt.Sprintf(`"%s";v="%d"`, brand, major),
	}
	var out [3]string
	for i, at := range orders[major%len(orders)] {
		out[at] = list[i]
	}
	return strings.Join(out[:], ", ")
}

// boardsDevice is what the board's page tells the board about the browser it
// runs in (browserVersion() in its any.js), in the page's order.
type boardsDevice struct {
	Screen              string `json:"screen"`
	ScreenWidth         int    `json:"screen_width"`
	ScreenHeight        int    `json:"screen_height"`
	Browser             string `json:"browser"`
	BrowserVersion      string `json:"browserVersion"`
	BrowserMajorVersion int    `json:"browserMajorVersion"`
	Mobile              bool   `json:"mobile"`
	OS                  string `json:"os"`
	OSVersion           string `json:"osVersion"`
	OSMajorVersion      *int   `json:"osMajorVersion"`
	Cookies             bool   `json:"cookies"`
	FlashVersion        string `json:"flashVersion"`
	Agent               string `json:"agent"`
	AppVersion          string `json:"appVersion"`
	UserAgent           string `json:"userAgent"`
	AppName             string `json:"appName"`
	Platform            string `json:"platform"`
}

// device is the browser as the board's page sees it, the page's quirks kept:
// its list of systems ends with NT 4.0, so every Windows since is "NT 4.0"
// with no major version (NaN, null in JSON), and Edge is "Chrome".
func (b boardsBrowser) device() boardsDevice {
	ua := b.userAgent()
	d := boardsDevice{
		Screen:              fmt.Sprintf("%d x %d", b.width, b.height),
		ScreenWidth:         b.width,
		ScreenHeight:        b.height,
		Browser:             "Chrome",
		BrowserVersion:      fmt.Sprintf("%d.0.0.0", b.major),
		BrowserMajorVersion: b.major,
		OS:                  "Windows",
		OSVersion:           "NT 4.0",
		Cookies:             true,
		FlashVersion:        "no check",
		Agent:               "Chrome",
		AppVersion:          strings.TrimPrefix(ua, "Mozilla/"),
		UserAgent:           ua,
		AppName:             "Netscape",
		Platform:            "Win32",
	}
	if b.kind.mac {
		major := 10
		d.OS, d.OSVersion, d.OSMajorVersion, d.Platform = "Mac OS X", "10_15_7", &major, "MacIntel"
	}
	if b.kind.firefox {
		d.Browser, d.Agent = "Firefox", "Firefox"
		d.BrowserVersion = fmt.Sprintf("%d.0", b.major)
		d.AppVersion = "5.0 (Windows)"
	}
	return d
}
