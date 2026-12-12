package yandex

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/viaproxy"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	boardsBase              = "boards.yandex.ru"
	boardsSocketHostDefault = "socket33.boards.yandex.ru"

	// Heartbeat. Сервер шлёт engine.io ping "2" (pingInterval=25000,
	// pingTimeout=30000), мы отвечаем "3". Сами шлём только heartbeat в
	// namespace dashboard каждые 20с, чтобы NAT не рвал idle-соединение;
	// клиентский "2" сервер EIO=4 считает ошибкой и закрывает сокет.
	boardsPingInterval = 20 * time.Second

	// How long a socket may go without a byte arriving, well above the
	// server's 25 s ping. It is idle time, not a bound on a whole message: a
	// frame keeps the socket alive while it streams in, however big (the
	// join snapshot holds every object on the board).
	boardsReadDeadline = 90 * time.Second

	// How long the server has to confirm a subscription.
	boardsHandshakeWait = 15 * time.Second

	// boardsPacketStyle is the style of the one-off text objects that carry
	// packets (a new object a packet, dropped by its reader); a snapshot's
	// objects of any other style are not swept on join.
	boardsPacketStyle = "text;html=1;strokeColor=none;fillColor=none;align=left;verticalAlign=middle;whiteSpace=wrap;rounded=0;fontSize=1;"

	// The permanent blocks (2026-12-12). A board that carried a tunnel was
	// deleted ~30 minutes in, with its account, whatever the pace and from a
	// mobile IP too: what gives the tunnel away is likely what it leaves on
	// the board - thousands of invisible 1x1 objects with base64 appearing
	// and vanishing a minute. So two sides of this build write each packet
	// into the next of boardsSlots text blocks of their own, of an ordinary
	// look, over and over (sendPacket), and the reader leaves them be: the
	// board holds a few blocks that keep changing, as when people type.
	//
	// A side of an older build drops whatever it reads and only reads the
	// text, so the blocks wait for proof that the other side knows them:
	// boardsMark at the end of the style of every object a side of this
	// build puts on the board. Its data property (boardsDataAttr) rides on
	// every object too; once the other side's arrives, the board is known to
	// keep it, and the packets go there, the text staying empty.
	boardsSlots      = 8
	boardsSlotStyle  = "text;html=1;strokeColor=none;fillColor=none;align=left;verticalAlign=top;whiteSpace=wrap;rounded=0;fontSize=14;" + boardsMark
	boardsSlotWidth  = 320
	boardsSlotHeight = 200
	boardsSlotGap    = 40
	boardsMark       = "spacingLeft=4;"
	boardsDataAttr   = "tooltip"

	// Board cleanup. A packet object stays on the board until a participant
	// drops it, and every participant that joins is sent the whole board
	// (the snapshot, ack 431). Live, an exit that kept pinging a carrier with
	// no client on it left ~8 600 objects a day nobody dropped; after a week
	// the snapshot was 44 MB and took longer than a phone's join could wait.
	// So the objects a side receives are dropped in batches, by hash alone
	// (the server needs nothing else, and sending a packet's value back made
	// a receiver upload as much as it downloaded), its own objects that the
	// peer has not dropped within boardsOwnTTL are dropped by itself, and
	// what a snapshot shows of earlier packets is swept on join (the tick
	// is boardsDropTick).
	boardsDropBatch = 300 // hashes per drop-objects: ~13 KB; the server refuses a message above ~45 KB (PAYLOAD_TOO_LARGE)
	boardsDropBurst = 2   // drop-objects events per tick: a sweep of 60 000 objects takes ~50 s
	boardsOwnMax    = 100000

	// boardsBatchBytes is the batch the layer above should fill one event
	// with (transport.BatchSizeHinter). Events, not bytes, are what the
	// board limits (see boardsEventRate); 16 KB is ~22 KB of base64, half
	// the largest message the server takes.
	boardsBatchBytes = 16 << 10

	// boardsQueueEvents is how many events may wait for the socket's writer.
	boardsQueueEvents = 64
)

// The board answers RATE_LIMITED - and drops the event - once events keep
// much above ~100 a second (live 2026-11-17, one participant sending: 160/s
// held for 5 s, then refusals from ~1 500 events on; ~98/s got through on
// average). Whether that is a participant's budget or the whole board's is
// not known. Both ends of a tunnel paced at 60/s with a burst of 200 still
// drew three RATE_LIMITED in December 2026 (YouTube through the tunnel), and
// the account owning that board was banned ~50 min later, every board of it
// deleted. So a socket's modify-objects and drop-objects together keep to a
// quarter of the limit: the two ends stay at half of it even if the budget
// is the board's. A tunnel's speed is not set by this pace (reordering
// keeps TCP inside near 80 KB/s, while 25 events of up to 16 KB are
// 400 KB/s): Send waits for the budget, so a busy carrier packs more into
// each event. OPENFLUX_BOARDS_RATE (2-100) and OPENFLUX_BOARDS_BURST (4-400)
// override the defaults; vars for tests.
var (
	boardsEventRate  = boardsEnvFloat("OPENFLUX_BOARDS_RATE", 25, 2, 100)
	boardsEventBurst = boardsEnvFloat("OPENFLUX_BOARDS_BURST", 40, 4, 400)
)

// boardsProxy carries every connection to the board when
// OPENFLUX_BOARDS_PROXY names a proxy (socks5://user:pass@host:port or
// http://user:pass@host:port): the guest sign-in, the captcha and the socket,
// so Yandex sees the proxy's address, a home or mobile one, instead of the
// node's hosting address. nil dials directly. A bad value is ignored, and
// the first carrier made says so; vars for tests.
var boardsProxy, boardsProxyErr = boardsEnvProxy("OPENFLUX_BOARDS_PROXY")

func boardsEnvProxy(name string) (*url.URL, error) {
	v := os.Getenv(name)
	if strings.TrimSpace(v) == "" {
		return nil, nil
	}
	return viaproxy.Parse(v)
}

// boardsDialer is how a carrier bound to bind reaches the board: through
// boardsProxy when one is set (the proxy itself dialed IPv4 first on bind),
// else IPv4 first on bind.
func boardsDialer(bind string) func(context.Context, string, string) (net.Conn, error) {
	direct := dialIPv4FirstOn(bind)
	if boardsProxy == nil {
		return direct
	}
	d, err := viaproxy.Dialer(boardsProxy, direct)
	if err != nil { // Parse took the scheme, so Dialer does too
		return func(context.Context, string, string) (net.Conn, error) { return nil, err }
	}
	return d
}

// boardsHTTPTransport is carrierTransport(bind) dialing through boardsDialer.
// With boardsProxy set it is the only proxy: none from the environment on top.
func boardsHTTPTransport(bind string) *http.Transport {
	rt := carrierTransport(bind)
	if boardsProxy != nil {
		rt.Proxy = nil
		rt.DialContext = boardsDialer(bind)
	}
	return rt
}

// boardsDropTick is how often a socket drops what it received. A drop is an
// event of the same budget as a packet, so received objects wait for a tick
// of their own: at 150 ms the drops of a busy carrier took 6-7 events a
// second of it, now 2 (a var for tests).
var boardsDropTick = 500 * time.Millisecond

// boardsEnvFloat reads a knob from the environment: def when unset, not a
// number or outside [lo, hi].
func boardsEnvFloat(name string, def, lo, hi float64) float64 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || f < lo || f > hi {
		boardsEnvIgnored = append(boardsEnvIgnored, fmt.Sprintf("%s=%q (takes %g-%g)", name, v, lo, hi))
		return def
	}
	return f
}

// boardsEnvIgnored lists the knobs set to a value the carrier does not take;
// the first carrier made says so.
var (
	boardsEnvIgnored    []string
	boardsEnvIgnoredLog sync.Once
)

// When the board does refuse an event as too frequent (RATE_LIMITED), the
// carrier brakes hard and lets go slowly (transport.RateBrake): nothing for
// boardsBrakeHold, then boardsBrakeKeep of the rate that drew the refusal;
// once boardsBrakeCalm has passed without another one it grows back by an
// event a second every boardsBrakeRaiseEvery, and at the pace it stops
// braking. From the pace that is about a minute after the last refusal: if
// a refusal is what marks the account, there should be as few as possible
// (vars for tests).
var (
	boardsBrakeHold       = 2 * time.Second
	boardsBrakeKeep       = 0.5
	boardsBrakeCalm       = 30 * time.Second
	boardsBrakeRaiseEvery = 2 * time.Second
	boardsBrakeMinRate    = 2.0
)

// boardsGoneBackoff is how long a carrier whose board was deleted waits
// before it looks again, by how many looks in a row found it gone; the last
// step repeats. A look is a guest sign-in, two requests. Before, a deleted
// board drew a socket every few seconds for as long as the carrier ran (a
// var for tests).
var boardsGoneBackoff = []time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute}

// goneBackoff is the wait after the streak-th look in a row that found the
// board gone, with up to a fifth more at random so carriers spread out.
func goneBackoff(streak int) time.Duration {
	i := min(max(streak, 1), len(boardsGoneBackoff)) - 1
	d := boardsGoneBackoff[i]
	return d + time.Duration(mrand.Int63n(int64(d/5)+1))
}

// boardsGoneError says the board no longer exists: the socket answered 213
// ("Presentation deleted") or 250, or the guest sign-in answered 250 ("no
// such board"). Yandex deletes the boards of an account it bans; the
// channel needs a new board, which only the panel can make.
type boardsGoneError struct {
	why  string
	wait time.Duration // when not zero: the carrier did not look, the next look is this far off
}

func (e *boardsGoneError) Error() string {
	if e.wait > 0 {
		return fmt.Sprintf("the board is gone (%s); not looking again for %v", e.why, e.wait.Round(time.Second))
	}
	return "the board is gone (" + e.why + ")"
}

func isBoardsGone(err error) bool {
	var g *boardsGoneError
	return errors.As(err, &g)
}

// boardsGoneCode: the board's error codes that mean it was deleted.
func boardsGoneCode(code int) bool { return code == 213 || code == 250 }

// errBoardsSocketNotFound: the board's socket server answered the WebSocket
// handshake 404. Live (2026-12-11), after a 213 "Presentation deleted" the
// guest sign-in still handed out tokens while the socket said 404: to a
// fresh sign-in that means the board is gone; to an old one, maybe only that
// its token or socket server is stale.
var errBoardsSocketNotFound = errors.New("the board's socket does not know it")

// boardsPace is a socket's event budget: a token bucket.
type boardsPace struct {
	mu          sync.Mutex
	rate, burst float64
	tokens      float64
	last        time.Time
}

func newBoardsPace(rate, burst float64) *boardsPace {
	return &boardsPace{rate: rate, burst: burst, tokens: burst}
}

// boardsPaceReserve is what data leaves in the budget for the drops, so a
// socket saturated with data still clears the board as it goes.
const boardsPaceReserve = 3

// take spends one event if the budget holds more than reserve beyond it
// (0), or says how long until it will.
func (p *boardsPace) take(now time.Time, reserve float64) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.last.IsZero() {
		p.tokens = min(p.burst, p.tokens+now.Sub(p.last).Seconds()*p.rate)
	}
	p.last = now
	if p.tokens >= 1+reserve {
		p.tokens--
		return 0
	}
	return time.Duration((1 + reserve - p.tokens) / p.rate * float64(time.Second))
}

// ready says how long until take with this reserve would spend an event (0:
// now), spending nothing.
func (p *boardsPace) ready(now time.Time, reserve float64) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	tokens := p.tokens
	if !p.last.IsZero() {
		tokens = min(p.burst, tokens+now.Sub(p.last).Seconds()*p.rate)
	}
	if tokens >= 1+reserve {
		return 0
	}
	return time.Duration((1 + reserve - tokens) / p.rate * float64(time.Second))
}

// boardsOwnTTL is how long an object of ours may wait for the peer to drop
// it before we drop it ourselves (a var for tests).
var boardsOwnTTL = 10 * time.Second

// boardsReauthAfter is how many short-lived connections in a row make the
// carrier sign in to the board again (a fresh guest token, maybe another
// socket server) instead of retrying the old one (a var for tests).
var boardsReauthAfter = 4

// boardsTLS is the TLS configuration of the board socket; nil is the
// default. Tests point it at their server.
var boardsTLS *tls.Config

// boardsAPITransport carries the guest sign-in's requests; nil is the
// carrier's own network. Tests point it at their server.
var boardsAPITransport http.RoundTripper

// ---- внутренние типы ----

type boardsInfo struct {
	hash         string
	name         string
	userHash     string // payload.u из JWT
	jwt          string
	cookies      []*http.Cookie
	wsHost       string
	session      string // пустой до participant-connected/431
	dashboard    string
	currentSlide string
}

type boardsSession struct {
	Info    boardsInfo
	Conn    *websocket.Conn
	Queue   chan []byte
	writeMu sync.Mutex
	ack     atomic.Int64

	// participant — тот, что мы отправили в subscribe. Это userHash из JWT.
	participant atomic.Pointer[string]

	// creatorHash — серверный хэш (из participant-connected/431).
	creatorHash atomic.Pointer[string]

	// joined: the server confirmed the subscription (our own
	// participant-connected, or the snapshot).
	joined atomic.Bool

	// closed is closed when this socket is done: its writer and dropper stop
	// and Send stops queueing for it. ctx ends with it, for the waits on the
	// carrier's brake.
	closed    chan struct{}
	closeOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc

	// Objects to drop from the board, in order, without repeats.
	dropMu  sync.Mutex
	dropQ   []string
	dropSet map[string]struct{}

	// pace is this socket's budget of modify-objects and drop-objects.
	pace *boardsPace

	// gone is set when the board answered on this socket that it no longer
	// exists (213, 250): why, for the log.
	gone atomic.Pointer[string]
}

func newBoardsSession(info boardsInfo, conn *websocket.Conn, queue int, pace *boardsPace) *boardsSession {
	ctx, cancel := context.WithCancel(context.Background())
	return &boardsSession{
		Info:    info,
		Conn:    conn,
		Queue:   make(chan []byte, queue),
		closed:  make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
		dropSet: map[string]struct{}{},
		pace:    pace,
	}
}

func (s *boardsSession) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.cancel()
	})
}

func (s *boardsSession) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

// queueDrop asks for objects to be dropped from the board.
func (s *boardsSession) queueDrop(hashes ...string) {
	s.dropMu.Lock()
	defer s.dropMu.Unlock()
	for _, h := range hashes {
		if h == "" {
			continue
		}
		if _, dup := s.dropSet[h]; dup {
			continue
		}
		s.dropSet[h] = struct{}{}
		s.dropQ = append(s.dropQ, h)
	}
}

// pendingDrops is how many objects wait to be dropped.
func (s *boardsSession) pendingDrops() int {
	s.dropMu.Lock()
	defer s.dropMu.Unlock()
	return len(s.dropQ)
}

// takeDrops takes up to n objects to drop.
func (s *boardsSession) takeDrops(n int) []string {
	s.dropMu.Lock()
	defer s.dropMu.Unlock()
	n = min(n, len(s.dropQ))
	if n == 0 {
		return nil
	}
	out := append([]string(nil), s.dropQ[:n]...)
	s.dropQ = s.dropQ[n:]
	for _, h := range out {
		delete(s.dropSet, h)
	}
	if len(s.dropQ) == 0 {
		s.dropQ = nil // let a swept backlog go
	}
	return out
}

func (s *boardsSession) safeWrite(msgType int, data []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.Conn.WriteMessage(msgType, data)
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func (s *boardsSession) writeEventObj(ns string, obj interface{}) error {
	ack := s.ack.Add(1) - 1
	payload, err := json.Marshal([]interface{}{ns, obj})
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("42%d%s", ack, payload)
	return s.safeWrite(websocket.TextMessage, []byte(msg))
}

func (s *boardsSession) writeRaw(raw string) error {
	return s.safeWrite(websocket.TextMessage, []byte(raw))
}

// ---- транспорт ----

type BoardsTransport struct {
	*transport.BaseTransport

	url string

	session atomic.Pointer[boardsSession]

	onDataMu sync.RWMutex
	onData   func([]byte)

	closeOnce sync.Once
	done      chan struct{}

	cookieJar *cookiejar.Jar
	jarMu     sync.RWMutex

	errNotifier func(err error, transportName, url, html, reason string)

	// own: the objects we put on the board that nobody has dropped yet, and
	// when. They outlive a socket: the next one drops what the last left.
	ownMu sync.Mutex
	own   map[string]time.Time

	// This side's permanent blocks (see boardsSlots and newBoardsSlots).
	// peerSlots: the other side's mark came, so it reads them; peerData: its
	// data property came too, so the packets go there. They outlive a socket,
	// as the other side does. slotLines counts the log lines about it all,
	// slotsSeen: one of them told what the first join found on the board.
	slotMu    sync.Mutex
	slots     boardsSlotSet
	peerSlots atomic.Bool
	peerData  atomic.Bool
	slotLines atomic.Int32
	slotsSeen atomic.Bool

	// look is the guest this side comes to the board as, for as long as the
	// carrier lives (see newBoardsLook); the side comes from SetExit.
	look     boardsLook
	lookSeed string
	lookSaid bool // in the log

	// oldBuild makes the carrier act as a build before the permanent blocks:
	// no mark on its objects, and it drops whatever it reads (tests).
	oldBuild bool

	// The package knobs, as they were when the carrier was made.
	ownTTL                time.Duration
	reauthAfter           int
	wsTLS                 *tls.Config
	eventRate, eventBurst float64
	dropTick              time.Duration

	// brake slows every event of the carrier down after the board refuses
	// one as too frequent (RATE_LIMITED, see rateLimited). It outlives a
	// socket: a reconnect does not let go of it. braked: a cut has not been
	// let go of yet (for the log line when it is). refusedRate counts the
	// RATE_LIMITED answers.
	brake       *transport.RateBrake
	braked      atomic.Bool
	refusedRate atomic.Int64

	// auth signs in to the board as a guest (authorize; tests replace it).
	auth func(hash, name string) (boardsInfo, error)

	// The board found deleted: after goneStreak looks in a row that found
	// it gone, nothing touches it before goneUntil, and then a sign-in looks
	// before a socket does (goneLook). A socket that joins ends the streak.
	goneMu     sync.Mutex
	goneStreak int
	goneUntil  time.Time
	goneLook   bool
	goneWhy    string
}

// PreferredBatchBytes implements transport.BatchSizeHinter: the board limits
// events, so each should carry as much as the layer above has.
func (t *BoardsTransport) PreferredBatchBytes() int { return boardsBatchBytes }

// errBoardsNotConnected is Send's answer while the board socket is down;
// the batching layer above keeps the packets and retries.
var errBoardsNotConnected = errors.New("boards: not connected")

// trackOwn notes an object of ours on the board.
func (t *BoardsTransport) trackOwn(hash string, now time.Time) {
	t.ownMu.Lock()
	defer t.ownMu.Unlock()
	if t.own == nil {
		t.own = map[string]time.Time{}
	}
	if len(t.own) < boardsOwnMax {
		t.own[hash] = now
	}
}

// isOwn tells whether an object is one this carrier put on the board and
// still knows: a one-off nobody has dropped yet, or a permanent block.
func (t *BoardsTransport) isOwn(hash string) bool {
	t.ownMu.Lock()
	_, ok := t.own[hash]
	t.ownMu.Unlock()
	return ok || t.isSlot(hash)
}

// forgetOwn is told the objects someone dropped.
func (t *BoardsTransport) forgetOwn(hashes []string) {
	t.ownMu.Lock()
	defer t.ownMu.Unlock()
	for _, h := range hashes {
		delete(t.own, h)
	}
}

// expiredOwn takes our objects put on the board before cutoff: the peer did
// not drop them (it is not there, or lost them), so we will.
func (t *BoardsTransport) expiredOwn(cutoff time.Time) []string {
	t.ownMu.Lock()
	defer t.ownMu.Unlock()
	var out []string
	for h, at := range t.own {
		if at.Before(cutoff) {
			out = append(out, h)
			delete(t.own, h)
		}
	}
	return out
}

func NewBoardsTransport(rawURL string, config transport.TransportConfig) *BoardsTransport {
	jar, _ := cookiejar.New(nil)
	t := &BoardsTransport{
		BaseTransport: transport.NewBaseTransport(config),
		url:           rawURL,
		done:          make(chan struct{}),
		cookieJar:     jar,
		ownTTL:        boardsOwnTTL,
		reauthAfter:   boardsReauthAfter,
		wsTLS:         boardsTLS,
		eventRate:     boardsEventRate,
		eventBurst:    boardsEventBurst,
		dropTick:      boardsDropTick,
		brake: &transport.RateBrake{Tuning: transport.BrakeTuning{
			Hold:       boardsBrakeHold,
			Keep:       boardsBrakeKeep,
			Calm:       boardsBrakeCalm,
			RaiseEvery: boardsBrakeRaiseEvery,
			MinRate:    boardsBrakeMinRate,
			OffRate:    boardsEventRate, // grown back to the pace, the brake has nothing left to do
		}},
	}
	t.auth = t.authorize
	t.lookSeed = config.LookSeed
	t.SetExit(false)
	boardsEnvIgnoredLog.Do(func() {
		for _, knob := range boardsEnvIgnored {
			utils.Infof("[BOARDS] ignoring %s: keeping %.0f events a second, burst %.0f", knob, boardsEventRate, boardsEventBurst)
		}
		if boardsProxyErr != nil {
			utils.Infof("[BOARDS] ignoring OPENFLUX_BOARDS_PROXY (%v): the board is reached directly", boardsProxyErr)
		} else if boardsProxy != nil {
			utils.Infof("[BOARDS] the board is reached through the proxy %s", viaproxy.Redacted(boardsProxy))
		}
	})
	return t
}

// SendBlocked implements transport.SendBlocker: while the brake holds every
// event back after a RATE_LIMITED, the session sends through another
// carrier the peer is heard on, if there is one.
func (t *BoardsTransport) SendBlocked() bool { return t.brake.Holding(time.Now()) }

// rateLimited takes a RATE_LIMITED answer: the board dropped an event of ours
// for coming too often. The first of a burst cuts the carrier's rate (the
// brake ignores the rest while it holds), and each cut is a log line: the
// refusals may be what gets the board's account banned.
func (t *BoardsTransport) rateLimited(now time.Time) {
	n := t.refusedRate.Add(1)
	rate, cut := t.brake.Hit(now)
	if !cut {
		utils.Debugf("[BOARDS] RATE_LIMITED during the hold (%d in all)", n)
		return
	}
	t.braked.Store(true)
	back := boardsBrakeCalm + time.Duration(max(0, t.eventRate-rate)*float64(boardsBrakeRaiseEvery))
	utils.Infof("[BOARDS] the board refused an event as too frequent (RATE_LIMITED, %d so far): nothing for %v, then at most %.1f events a second; the full %.0f a second ~%v after the last refusal",
		n, boardsBrakeHold, rate, t.eventRate, back.Round(time.Second))
}

// brakeReleased writes the log line for a brake that has let go: the carrier
// is back at its pace.
func (t *BoardsTransport) brakeReleased() {
	if t.braked.Load() && t.brake.Rate() == 0 && t.braked.CompareAndSwap(true, false) {
		utils.Infof("[BOARDS] the brake let go: %.0f events a second again", t.eventRate)
	}
}

// markGone takes a look that found the board deleted: the next is
// goneBackoff away, longer for every look in a row that finds it gone.
func (t *BoardsTransport) markGone(why string) {
	t.goneMu.Lock()
	t.goneStreak++
	wait := goneBackoff(t.goneStreak)
	t.goneUntil = time.Now().Add(wait)
	t.goneLook = true
	t.goneWhy = why
	streak := t.goneStreak
	t.goneMu.Unlock()
	utils.Infof("[BOARDS] the board is gone (%s, %d look(s) in a row): it needs a new one from the panel; looking again in %v",
		why, streak, wait.Round(time.Second))
}

// goneWait says whether the board was found gone and has to be looked at
// (a sign-in) before a socket, and how long until that look is due.
func (t *BoardsTransport) goneWait(now time.Time) (wait time.Duration, look bool) {
	t.goneMu.Lock()
	defer t.goneMu.Unlock()
	if !t.goneLook {
		return 0, false
	}
	return max(0, t.goneUntil.Sub(now)), true
}

// signIn signs in to the board as a guest, unless the board was found gone
// and the next look is not due: that it says without asking anyone. What a
// sign-in says moves the look: gone again, the next look further off; any
// other failure, the same wait again; a token, the socket may try.
func (t *BoardsTransport) signIn(hash, name string) (boardsInfo, error) {
	if wait, look := t.goneWait(time.Now()); look && wait > 0 {
		t.goneMu.Lock()
		why := t.goneWhy
		t.goneMu.Unlock()
		return boardsInfo{}, &boardsGoneError{why: why, wait: wait}
	}
	info, err := t.auth(hash, name)
	_, look := t.goneWait(time.Now())
	var gone *boardsGoneError
	switch {
	case errors.As(err, &gone):
		t.markGone(gone.why)
	case err != nil && look:
		t.goneMu.Lock()
		wait := goneBackoff(t.goneStreak)
		t.goneUntil = time.Now().Add(wait)
		t.goneMu.Unlock()
		utils.Debugf("[BOARDS] looking at the gone board: %v; again in %v", err, wait.Round(time.Second))
	case err == nil && look:
		t.goneMu.Lock()
		t.goneLook = false
		t.goneMu.Unlock()
		utils.Infof("[BOARDS] the board lets a guest in again: trying its socket")
	}
	return info, err
}

// joinedBoard: a socket joined the board, so it exists; the next deletion
// starts the backoff from its first step.
func (t *BoardsTransport) joinedBoard() {
	t.goneMu.Lock()
	t.goneStreak, t.goneLook = 0, false
	t.goneMu.Unlock()
}

// SetErrorNotifier installs a callback for out-of-band errors. Called once
// by the manager. Boards currently never returns sentinel errors from
// fetchDocInfo (its captcha path is the old showcaptchafast, which the
// internal PoW solver handles), but the hook is wired for parity with the
// other transports.
func (t *BoardsTransport) SetErrorNotifier(fn func(err error, transportName, url, html, reason string)) {
	t.errNotifier = fn
}

func (t *BoardsTransport) Start() error {
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}
	hash := extractBoardsHash(t.url)
	if hash == "" {
		return fmt.Errorf("boards: no hash in URL %q", t.url)
	}

	if !t.lookSaid {
		t.lookSaid = true
		utils.Infof("[BOARDS] joining the board as %s (%s)", t.look.name, t.look.browser)
	}
	info, err := t.signIn(hash, t.look.name)
	if err != nil {
		return fmt.Errorf("boards auth: %w", err)
	}
	utils.Debugf("[BOARDS] auth OK: hash=%s name=%q userHash=%s dashboard=%q wsHost=%s",
		info.hash, info.name, info.userHash, info.dashboard, info.wsHost)
	utils.Debugf("[BOARDS] pace: %.0f events a second, burst %.0f", t.eventRate, t.eventBurst)

	t.closeOnce = sync.Once{}
	t.done = make(chan struct{})
	utils.SafeGo("boards.connect", func() { t.connectLoop(info) })

	return nil
}

func (t *BoardsTransport) Stop() error {
	t.closeOnce.Do(func() { close(t.done) })
	if s := t.session.Load(); s != nil && s.Conn != nil {
		s.Conn.Close()
	}
	t.SetConnected(false)
	return t.BaseTransport.Stop()
}

func (t *BoardsTransport) Send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	s := t.session.Load()
	if s == nil || s.isClosed() {
		// A socket that is gone takes nothing: what was queued for it would
		// only be lost. The batching layer holds the packets until the
		// carrier is back.
		return errBoardsNotConnected
	}
	// The board's event budget is waited for here, where the layer above
	// feels it. A TCP flow trickles in a packet at a time, and with the wait
	// further down (or none) every packet took an event of its own - 60
	// events of 1.4 KB are 84 KB/s, measured through a live tunnel. The
	// batching layer waits for the slot first (WaitSendSlot), so what comes
	// meanwhile rides in this event and this wait is then at most a short
	// one; it stays for every other sender, and for the drops' reserve.
	if !t.awaitPace(s) {
		return errBoardsNotConnected
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	select {
	case s.Queue <- cp:
		return nil
	case <-t.done:
		return fmt.Errorf("boards: closed")
	default:
		return fmt.Errorf("boards: queue full")
	}
}

func (t *BoardsTransport) Receive(cb func([]byte)) {
	t.onDataMu.Lock()
	t.onData = cb
	t.onDataMu.Unlock()
}

func (t *BoardsTransport) IsConnected() bool {
	return t.BaseTransport.IsConnected()
}

// ---- авторизация ----
//
// 1) GET /whiteboard/?hash=<hash>   → начальные cookies
//    (может редиректнуть на showcaptchafast — тогда проходим капчу)
// 2) POST /api request-guest-token  → Set-Cookie token_<hash>=<JWT>
// 3) POST /api get-whiteboard-info  → dashboard/current_slide/ws_host

// errCaptchaRequired — sentinel error: сервер требует капчу.
var errCaptchaRequired = fmt.Errorf("captcha required")

// getAllowCaptcha делает GET и, если встречает редирект на showcaptchafast,
// возвращает errCaptchaRequired.
func (t *BoardsTransport) getAllowCaptcha(client *http.Client, u, hash string) error {
	req, _ := http.NewRequest("GET", u, nil)
	t.look.browser.openPage(req.Header)
	req.Header.Set("Referer", "https://"+boardsBase+"/guest/?hash="+hash)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		loc := resp.Header.Get("Location")
		if strings.Contains(loc, "showcaptchafast") {
			utils.Debugf("[BOARDS] redirect to captcha: %s", shortStr(loc, 100))
			return errCaptchaRequired
		}
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

func (t *BoardsTransport) authorize(hash, name string) (boardsInfo, error) {
	jar := t.jar()
	var rt http.RoundTripper = boardsHTTPTransport(t.network())
	if boardsAPITransport != nil {
		rt = boardsAPITransport
	}
	client := &http.Client{
		Jar:       jar,
		Transport: rt,
		Timeout:   15 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	docURL := "https://" + boardsBase + "/whiteboard/?hash=" + hash

	// GET whiteboard — может вернуть 302 на showcaptchafast
	if err := t.getAllowCaptcha(client, docURL, hash); err != nil {
		if err == errCaptchaRequired {
			utils.Debugf("[BOARDS] captcha required, solving...")
			if _, cerr := solveCaptcha(docURL, jar, t.look.browser.userAgent()); cerr != nil {
				return boardsInfo{}, fmt.Errorf("captcha solve: %w", cerr)
			}
			utils.Debugf("[BOARDS] captcha solved, re-fetching whiteboard")

			// После капчи повторяем GET /whiteboard — сервер выдаёт
			// свежие cookies, нужные для последующих /api запросов.
			err := t.getAllowCaptcha(client, docURL, hash)
			if err != nil && err != errCaptchaRequired {
				return boardsInfo{}, fmt.Errorf("GET whiteboard (post-captcha): %w", err)
			}
			if err == nil {
				utils.Infof("[BOARDS] the board asked for a captcha and took the answer")
			} else {
				utils.Infof("[BOARDS] the board asks for a captcha again after the answer: signing in without it")
			}
		} else {
			return boardsInfo{}, err
		}
	}

	tokenBody, err := t.postAPIBody(client, hash, "request-guest-token",
		map[string]string{"name": name, "hash": hash})
	if err != nil {
		return boardsInfo{}, fmt.Errorf("request-guest-token: %w", err)
	}

	u, _ := url.Parse("https://" + boardsBase)
	var jwt string
	for _, c := range jar.Cookies(u) {
		if c.Name == "token_"+hash {
			jwt = c.Value
		}
	}
	if jwt == "" {
		// A deleted board answers HTTP 200 {"error":{"code":250}} here.
		if e := parseBoardsError(tokenBody); e != nil && boardsGoneCode(e.code) {
			return boardsInfo{}, &boardsGoneError{why: fmt.Sprintf("request-guest-token: %s", shortStr(string(tokenBody), 200))}
		}
		return boardsInfo{}, fmt.Errorf("token_%s not found", hash)
	}
	payload := jwtPayload(jwt)
	userHash, _ := payload["u"].(string)

	state, err := t.getWhiteboardInfo(client, hash)
	if err != nil {
		utils.Debugf("[BOARDS] get-whiteboard-info failed: %v", err)
	}

	var cookies []*http.Cookie
	cookies = append(cookies, jar.Cookies(u)...)

	wsHost := state["ws_host"]
	if wsHost == "" {
		wsHost = boardsSocketHostDefault
	}

	return boardsInfo{
		hash:         hash,
		name:         name,
		userHash:     userHash,
		jwt:          jwt,
		cookies:      cookies,
		wsHost:       wsHost,
		session:      "",
		dashboard:    state["dashboard"],
		currentSlide: state["current_slide"],
	}, nil
}

// apiRequest builds a POST /api call: the action and its content (JSON,
// base64-encoded) in a JSON body. The API used to take a form and now
// answers 415 "Request body must use a JSON Content-Type" to one.
func apiRequest(b boardsBrowser, hash, action string, content interface{}) *http.Request {
	body, _ := json.Marshal(map[string]string{
		"action":  action,
		"content": base64.StdEncoding.EncodeToString(asciiJSON(content)),
	})
	req, _ := http.NewRequest("POST", "https://"+boardsBase+"/api", bytes.NewReader(body))
	b.callAPI(req.Header)
	req.Header.Set("Referer", "https://"+boardsBase+"/guest/?hash="+hash)
	return req
}

// postAPIBody makes an API call and returns what an HTTP 200 answer said (up
// to 64 KB): the API reports some failures in the body of a 200.
func (t *BoardsTransport) postAPIBody(client *http.Client, hash, action string, content interface{}) ([]byte, error) {
	resp, err := client.Do(apiRequest(t.look.browser, hash, action, content))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, shortStr(string(body), 200))
	}
	return body, nil
}

// boardsError is an error the board reports: in an event's answer
// (43<ack>[{"error":{"code":200,"securityCode":"RATE_LIMITED"}}], or
// [{"error":{"code":213,"description":"Presentation deleted: ..."}}]) or in
// the body of an API answer ({"error":{"code":250}}).
type boardsError struct {
	code         int
	securityCode string
	description  string
}

// parseBoardsError finds the first error in an API body or an event's answer
// (from its "[" on); nil when there is none. The code is taken as a number
// or as a string of one.
func parseBoardsError(raw []byte) *boardsError {
	type wire struct {
		Error *struct {
			Code         json.RawMessage `json:"code"`
			SecurityCode string          `json:"securityCode"`
			Description  string          `json:"description"`
		} `json:"error"`
	}
	var list []wire
	raw = bytes.TrimSpace(raw)
	if i := bytes.IndexAny(raw, "[{"); i < 0 {
		return nil
	} else if raw[i] == '[' {
		if json.Unmarshal(raw[i:], &list) != nil {
			return nil
		}
	} else {
		var one wire
		if json.Unmarshal(raw[i:], &one) != nil {
			return nil
		}
		list = append(list, one)
	}
	for _, w := range list {
		if w.Error == nil {
			continue
		}
		code, _ := strconv.Atoi(strings.Trim(string(w.Error.Code), `"`))
		return &boardsError{code: code, securityCode: w.Error.SecurityCode, description: w.Error.Description}
	}
	return nil
}

func (t *BoardsTransport) getWhiteboardInfo(client *http.Client, hash string) (map[string]string, error) {
	resp, err := client.Do(apiRequest(t.look.browser, hash, "get-whiteboard-info", map[string]string{"hash": hash}))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	var info struct {
		Presentation struct {
			Properties struct {
				CurrentSlide string `json:"current_slide"`
			} `json:"properties"`
			Items string `json:"items"`
		} `json:"presentation"`
		SocketServers []struct {
			IP string `json:"ip"`
		} `json:"socket_servers"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, err
	}
	out := map[string]string{}
	if info.Presentation.Properties.CurrentSlide != "" {
		out["current_slide"] = info.Presentation.Properties.CurrentSlide
		out["dashboard"] = info.Presentation.Properties.CurrentSlide
	}
	if info.Presentation.Items != "" {
		if rawItems, err := base64.StdEncoding.DecodeString(info.Presentation.Items); err == nil {
			var arr []map[string]interface{}
			if json.Unmarshal(rawItems, &arr) == nil && len(arr) > 0 {
				if h, _ := arr[0]["hash"].(string); h != "" && out["dashboard"] == "" {
					out["dashboard"] = h
					out["current_slide"] = h
				}
			}
		}
	}
	if len(info.SocketServers) > 0 {
		out["ws_host"] = info.SocketServers[0].IP
	}
	return out, nil
}

func jwtPayload(jwt string) map[string]interface{} {
	parts := strings.Split(jwt, ".")
	if len(parts) < 2 {
		return nil
	}
	pad := (4 - len(parts[1])%4) % 4
	b := parts[1] + strings.Repeat("=", pad)
	raw, err := base64.URLEncoding.DecodeString(b)
	if err != nil {
		return nil
	}
	var m map[string]interface{}
	_ = json.Unmarshal(raw, &m)
	return m
}

func extractBoardsHash(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Query().Get("hash")
}

func randomHex(n int) string {
	buf := make([]byte, n/2)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%0*x", n, mrand.Int63())
	}
	return hex.EncodeToString(buf)
}

// ---- WS lifecycle ----

func (t *BoardsTransport) connectLoop(info boardsInfo) {
	attempt := 0
	short := 0    // connections in a row that did not hold
	fresh := true // info is from a sign-in no socket has tried yet (Start's, or one below)
	for {
		select {
		case <-t.done:
			return
		default:
		}
		if wait, look := t.goneWait(time.Now()); look {
			// The board was found deleted: nothing touches it until the next
			// look is due, and then a sign-in looks before a socket does.
			if !t.sleep(wait) {
				return
			}
			signed, err := t.signIn(info.hash, t.look.name)
			if err != nil {
				continue // signIn set the next look
			}
			info, fresh = signed, true
			attempt, short = 0, 0
		}
		began := time.Now()
		err := t.connectAndServe(info)
		lasted := time.Since(began)
		t.SetConnected(false)
		var gone *boardsGoneError
		if errors.As(err, &gone) {
			t.markGone(gone.why)
			continue
		}
		reauthWhy := fmt.Sprintf("after %d short connections", t.reauthAfter)
		if errors.Is(err, errBoardsSocketNotFound) {
			if fresh {
				t.markGone("its socket answers 404 to a fresh sign-in")
				continue
			}
			// The token or the socket server may only be stale: sign in again
			// now, and the socket's answer to that settles it.
			reauthWhy = "since its socket did not know the board"
			short = t.reauthAfter
		}
		fresh = false
		if err != nil {
			utils.Debugf("[BOARDS] ws error after %v: %v", lasted.Round(time.Second), err)
			if utils.Throttled("boards.drop", time.Minute) {
				utils.Infof("[BOARDS] connection to the board dropped after %v: %v; reconnecting", lasted.Round(time.Second), err)
			}
		}
		if lasted > time.Minute {
			// A session that held is not part of a failure streak.
			attempt, short = 0, 0
		} else if short++; short >= t.reauthAfter {
			// The guest token or the socket server the sign-in named may be
			// what fails: sign in again rather than retry them forever.
			short = 0
			if signed, err := t.signIn(info.hash, t.look.name); err != nil {
				if isBoardsGone(err) {
					continue // the top of the loop waits for the next look
				}
				utils.Debugf("[BOARDS] signing in to the board again: %v", err)
			} else {
				utils.Infof("[BOARDS] signed in to the board again (socket %s) %s", signed.wsHost, reauthWhy)
				info, fresh = signed, true
			}
		}
		if !t.sleep(reconnectBackoffBoards(attempt)) {
			return
		}
		attempt++
		if attempt > 10 {
			attempt = 10
		}
	}
}

// sleep waits d, or less when the carrier stops first (then false).
func (t *BoardsTransport) sleep(d time.Duration) bool {
	if d <= 0 {
		select {
		case <-t.done:
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-t.done:
		return false
	case <-timer.C:
		return true
	}
}

func reconnectBackoffBoards(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 4 {
		shift = 4
	}
	d := 500 * time.Millisecond * time.Duration(1<<uint(shift))
	if d > 15*time.Second {
		d = 15 * time.Second
	}
	d += time.Duration(mrand.Int63n(int64(d/2) + 1))
	return d
}

func (t *BoardsTransport) connectAndServe(info boardsInfo) error {
	wsURL := fmt.Sprintf("wss://%s/socket.io/?EIO=4&transport=websocket", info.wsHost)

	header := http.Header{}
	t.look.browser.openSocket(header)

	var cookieParts []string
	for _, c := range info.cookies {
		cookieParts = append(cookieParts, c.Name+"="+c.Value)
	}
	if !strings.Contains(strings.Join(cookieParts, ";"), "token_"+info.hash) {
		cookieParts = append(cookieParts, "token_"+info.hash+"="+info.jwt)
	}
	header.Set("Cookie", strings.Join(cookieParts, "; "))

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		NetDialContext:   boardsDialer(t.network()),
		TLSClientConfig:  t.wsTLS,
	}
	utils.Debugf("[BOARDS] dial %s", wsURL)
	conn, resp, err := dialer.Dial(wsURL, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		if status == http.StatusNotFound {
			return fmt.Errorf("dial %s (http %d): %w: %w", wsURL, status, errBoardsSocketNotFound, err)
		}
		return fmt.Errorf("dial %s (http %d): %w", wsURL, status, err)
	}
	utils.Debugf("[BOARDS] WS connected: %s", info.wsHost)

	participant := info.userHash
	creator := info.userHash
	// Send waits for the budget, so the queue only covers the socket's own
	// write time; a deep one would just hold seconds of data in front of
	// every flow.
	sess := newBoardsSession(info, conn, min(t.GetConfig().MaxQueueSize, boardsQueueEvents), newBoardsPace(t.eventRate, t.eventBurst))
	sess.participant.Store(&participant)
	sess.creatorHash.Store(&creator)
	t.session.Store(sess)
	defer sess.close()
	defer conn.Close()
	select {
	case <-t.done:
		// Stopped while the socket was being opened: Stop had no session to
		// close yet, and the guest would stay on the board.
		return nil
	default:
	}

	if err := t.handshake(sess); err != nil {
		conn.Close()
		t.session.CompareAndSwap(sess, nil)
		if why := sess.gone.Load(); why != nil {
			return &boardsGoneError{why: *why}
		}
		return fmt.Errorf("handshake: %w", err)
	}

	t.SetConnected(true)
	t.joinedBoard()
	utils.SafeGo("boards.writer", func() { t.writerLoop(sess) })
	utils.SafeGo("boards.dropper", func() { t.dropLoop(sess) })

	// No client-side engine.io ping: in EIO=4 the server pings ("2") and the
	// client answers ("3", see handleMessage). A client "2" is an invalid
	// heartbeat direction to an engine.io v4 server, which then closes the
	// socket, so the old pingLoop dropped the board every
	// boardsPingInterval. The dashboard heartbeat below keeps it busy.
	utils.SafeGo("boards.keepalive", func() { t.keepAliveLoop(sess) })

	for {
		select {
		case <-t.done:
			return nil
		default:
		}

		msg, snap, err := readFrame(conn, boardsReadDeadline, boardsReadDeadline)
		if err != nil {
			if why := sess.gone.Load(); why != nil {
				return &boardsGoneError{why: *why}
			}
			return fmt.Errorf("read: %w", err)
		}
		if snap != nil {
			t.handleSnapshot(sess, snap)
			continue
		}
		t.handleMessage(sess, msg)
	}
}

func (t *BoardsTransport) handshake(sess *boardsSession) error {
	conn := sess.Conn
	if _, err := readSmall(conn, 15*time.Second); err != nil {
		return fmt.Errorf("engine.io hello: %w", err)
	}

	if err := sess.writeRaw("40"); err != nil {
		return err
	}
	if _, err := readSmall(conn, 15*time.Second); err != nil {
		return fmt.Errorf("socket.io connect ack: %w", err)
	}

	if err := sess.writeEventObj("im", map[string]interface{}{
		"operation": "subscribe", "user": nil,
	}); err != nil {
		return err
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		m, err := readSmall(conn, 5*time.Second)
		if err != nil {
			return fmt.Errorf("wait subscribed: %w", err)
		}
		if bytes.Contains(m, []byte(`"subscribed"`)) {
			break
		}
		if bytes.HasPrefix(m, []byte("43")) {
			t.handleAck(sess, m) // a refusal: a deleted board, say
			if why := sess.gone.Load(); why != nil {
				return fmt.Errorf("subscribe: %s", *why)
			}
		}
	}

	part := *sess.participant.Load()
	utils.Debugf("[BOARDS] subscribe-slide-dashboard participant=%s", shortStr(part, 8))
	if err := t.sendSubscribe(sess, part); err != nil {
		return err
	}

	// Current servers confirm the subscription with our own
	// participant-connected and send the snapshot (ack 431: every object on
	// the board) when it is ready - on a board nobody had cleaned, 44 MB
	// after 25-45 s, which a join that waited for it never lived to see.
	// Older servers sent the snapshot at once. Either one confirms the
	// join; the snapshot is read when it comes.
	deadline = time.Now().Add(boardsHandshakeWait)
	for !sess.joined.Load() {
		wait := time.Until(deadline)
		if wait <= 0 {
			return fmt.Errorf("the board did not confirm the subscription in %v", boardsHandshakeWait)
		}
		m, snap, err := readFrame(conn, wait, boardsReadDeadline)
		if err != nil {
			return fmt.Errorf("wait for the subscription: %w", err)
		}
		if snap != nil {
			t.handleSnapshot(sess, snap)
			continue
		}
		t.handleMessage(sess, m)
		if bytes.Contains(m, []byte(`"subscribed":true`)) &&
			bytes.Contains(m, []byte(`"dashboard_link"`)) {
			sess.joined.Store(true)
		}
	}

	utils.Debugf("[BOARDS] handshake done")
	return nil
}

// readSmall reads one message expected within wait (handshake steps).
func readSmall(conn *websocket.Conn, wait time.Duration) ([]byte, error) {
	m, _, err := readFrame(conn, wait, wait)
	return m, err
}

// readFrame reads one socket message: wait bounds the time until it starts,
// idle the time between its bytes. The join snapshot (ack 431, every object
// on the board) is parsed as it streams in and comes back as snap, with no
// bytes: a board in a bad state makes it tens of megabytes, which a phone
// should not hold in memory, nor lose the socket over.
func readFrame(conn *websocket.Conn, wait, idle time.Duration) ([]byte, *boardsSnapshot, error) {
	_ = conn.SetReadDeadline(time.Now().Add(wait))
	_, r, err := conn.NextReader()
	if err != nil {
		return nil, nil, err
	}
	ir := &idleReader{conn: conn, r: r, idle: idle}
	br := bufio.NewReaderSize(ir, 32<<10)
	if head, _ := br.Peek(4); bytes.Equal(head, []byte("431[")) {
		_, _ = br.Discard(3)
		snap, perr := parseBoardsSnapshot(br)
		if _, err := io.Copy(io.Discard, br); err != nil {
			return nil, nil, err
		}
		if perr != nil {
			utils.Debugf("[BOARDS] join snapshot: %v", perr)
		}
		snap.size = ir.n
		return nil, snap, nil
	}
	data, err := io.ReadAll(br)
	if err != nil {
		return nil, nil, err
	}
	return data, nil, nil
}

// idleReader renews the socket's read deadline before every read, so a big
// message keeps the socket alive while its bytes keep coming.
type idleReader struct {
	conn *websocket.Conn
	r    io.Reader
	idle time.Duration
	n    int64
}

func (ir *idleReader) Read(p []byte) (int, error) {
	_ = ir.conn.SetReadDeadline(time.Now().Add(ir.idle))
	n, err := ir.r.Read(p)
	ir.n += int64(n)
	return n, err
}

// boardsSnapshot is what the join snapshot (the ack of
// subscribe-slide-dashboard) says: who we are on the board, and the packet
// objects lying on it - each one a packet nobody dropped.
type boardsSnapshot struct {
	Participant struct {
		Session         string `json:"session"`
		ParticipantHash string `json:"participantHash"`
		CreatorHash     string `json:"creatorHash"`
		Dashboard       string `json:"dashboard"`
		DashboardLink   struct {
			Session   string `json:"session"`
			Dashboard string `json:"dashboard"`
		} `json:"dashboard_link"`
	}
	objects int      // objects on the board
	stale   []string // hashes of the packet objects among them
	blocks  []string // hashes of the permanent blocks among them, either side's
	size    int64    // bytes of the snapshot
}

// parseBoardsSnapshot reads a snapshot body ([{"participant":{...},
// "objects":[...], ...}]) one object at a time, so its size costs no memory.
// On an error it returns what it read so far.
func parseBoardsSnapshot(r io.Reader) (*boardsSnapshot, error) {
	snap := &boardsSnapshot{}
	dec := json.NewDecoder(r)
	if err := expectDelim(dec, '['); err != nil {
		return snap, err
	}
	if !dec.More() {
		return snap, nil
	}
	if err := expectDelim(dec, '{'); err != nil {
		return snap, err
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return snap, err
		}
		switch key, _ := tok.(string); key {
		case "participant":
			if err := dec.Decode(&snap.Participant); err != nil {
				return snap, err
			}
		case "objects":
			tok, err := dec.Token()
			if err != nil {
				return snap, err
			}
			if tok == nil {
				continue // null
			}
			if d, ok := tok.(json.Delim); !ok || d != '[' {
				return snap, fmt.Errorf("objects: %v", tok)
			}
			for dec.More() {
				var o struct {
					Attributes struct {
						Style string `json:"style"`
					} `json:"_attributes_"`
					Hash string `json:"hash"`
				}
				if err := dec.Decode(&o); err != nil {
					return snap, err
				}
				snap.objects++
				switch {
				case o.Hash == "":
				case strings.HasPrefix(o.Attributes.Style, boardsPacketStyle):
					snap.stale = append(snap.stale, o.Hash)
				case o.Attributes.Style == boardsSlotStyle:
					snap.blocks = append(snap.blocks, o.Hash)
				}
			}
			if _, err := dec.Token(); err != nil { // ]
				return snap, err
			}
		default:
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return snap, err
			}
		}
	}
	return snap, nil
}

func expectDelim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := tok.(json.Delim); !ok || d != want {
		return fmt.Errorf("want %q, got %v", want, tok)
	}
	return nil
}

// handleSnapshot takes what the join snapshot says: the subscription is
// confirmed, who we are, and the packets left on the board, which are swept.
func (t *BoardsTransport) handleSnapshot(sess *boardsSession, snap *boardsSnapshot) {
	p := snap.Participant
	if p.DashboardLink.Session != "" && sess.Info.session == "" {
		sess.Info.session = p.DashboardLink.Session
	}
	if p.Session != "" && sess.Info.session == "" {
		sess.Info.session = p.Session
	}
	dash := p.DashboardLink.Dashboard
	if dash == "" {
		dash = p.Dashboard
	}
	if dash != "" && sess.Info.dashboard == "" {
		sess.Info.dashboard = dash
		sess.Info.currentSlide = dash
		utils.Debugf("[BOARDS] dashboard from 431: %s", shortStr(dash, 8))
	}
	for _, h := range []string{p.CreatorHash, p.ParticipantHash} {
		if h != "" {
			hh := h
			sess.creatorHash.Store(&hh)
			utils.Debugf("[BOARDS] creatorHash from 431: %s", shortStr(hh, 8))
		}
	}
	sess.joined.Store(true)
	utils.Debugf("[BOARDS] join snapshot: %d bytes, %d objects, %d of them packets left on the board, %d permanent blocks",
		snap.size, snap.objects, len(snap.stale), len(snap.blocks))
	if len(snap.blocks) > 0 && t.slotsSeen.CompareAndSwap(false, true) {
		ours := 0
		for _, h := range snap.blocks {
			if t.isSlot(h) {
				ours++
			}
		}
		t.slotLog("[BOARDS] the board holds %d permanent blocks, %d of them ours from before", len(snap.blocks), ours)
	}
	if len(snap.stale) > 0 {
		if len(snap.stale) >= 1000 {
			utils.Infof("[BOARDS] the board held %d packets nobody dropped (a join snapshot of %.1f MB): clearing them",
				len(snap.stale), float64(snap.size)/(1<<20))
		}
		sess.queueDrop(snap.stale...)
	}
}

func (t *BoardsTransport) sendSubscribe(sess *boardsSession, participant string) error {
	data := map[string]interface{}{
		"session":      sess.Info.session,
		"dashboard":    sess.Info.dashboard,
		"presentation": sess.Info.hash,
		"properties": map[string]interface{}{
			"guest_mode":                     true,
			"guest_role":                     1,
			"guest_password":                 nil,
			"guest_password_expiration_date": nil,
			"current_slide":                  sess.Info.currentSlide,
		},
		"participant_team_role": -1,
		"participant":           participant,
		"options": map[string]interface{}{
			"type": "landing",
			"participant": map[string]interface{}{
				"hash":         participant,
				"partner":      "yandex",
				"userHash":     sess.Info.userHash,
				"name":         sess.Info.name,
				"additional":   map[string]interface{}{"guest": true},
				"module":       "yandex",
				"presentation": sess.Info.hash,
				"identityCandidates": map[string]interface{}{
					"uidHash":    nil,
					"legacyHash": participant,
					"uid":        nil,
					"partner":    "yandex",
				},
				"module_type":            "yandex",
				"participantCaptionName": sess.Info.name,
			},
			"intermediate": "",
			"device":       t.look.browser.device(),
		},
	}
	return sess.writeEventObj("dashboard", map[string]interface{}{
		"action":      "subscribe-slide-dashboard",
		"data":        data,
		"participant": participant,
	})
}

// ---- отправка ----
//
// Канал — modify-objects. Создаём текстовый объект с payload в value.
// Сервер broadcast'ит как server-modify-objects, который обрабатывается
// в handleServerModifyObjects.

func (t *BoardsTransport) writerLoop(sess *boardsSession) {
	queue := sess.Queue
	for {
		select {
		case <-t.done:
			return
		case <-sess.closed:
			return
		case pkt := <-queue:
			if err := t.sendPacket(sess, pkt); err != nil {
				utils.Debugf("[BOARDS] send: %v", err)
			} else {
				t.RecordSend(len(pkt))
			}
		}
	}
}

// sendPacket puts one packet on the board as a modify-objects event, which
// the server hands every participant as server-modify-objects. Until the
// other side's mark has come, the packet is a new one-off object, base64 in
// its text, that the reader drops (and, past boardsOwnTTL, we do); it bears
// our mark and data property, so a side of this build learns we know the
// permanent blocks. After, the packet rewrites the next of our blocks, in
// the text or, once the board is known to keep it, in the data property.
func (t *BoardsTransport) sendPacket(sess *boardsSession, pkt []byte) error {
	b64 := base64.StdEncoding.EncodeToString(pkt)
	creator, part := *sess.creatorHash.Load(), *sess.participant.Load()
	if t.oldBuild || !t.peerSlots.Load() {
		o := boardsObject{id: randomHex(32), text: b64, style: boardsPacketStyle,
			x: mrand.Intn(2000), y: mrand.Intn(1200), w: 1, h: 1}
		if !t.oldBuild {
			o.style += boardsMark
			o.data = randomHex(6)
		}
		t.trackOwn(o.id, time.Now()) // before its echo can come (isOwn)
		return sess.writeEventObj("dashboard", buildObjectEvent(o, creator, part))
	}
	o := t.nextSlot()
	o.text, o.data = b64, randomHex(6)
	if t.peerData.Load() {
		o.text, o.data = "", b64
	}
	return sess.writeEventObj("dashboard", buildObjectEvent(o, creator, part))
}

// nextSlot is the permanent block the next packet goes into, round this
// side's blocks, with its look and place.
func (t *BoardsTransport) nextSlot() boardsObject {
	t.slotMu.Lock()
	defer t.slotMu.Unlock()
	i := t.slots.next
	t.slots.next = (i + 1) % len(t.slots.ids)
	return boardsObject{id: t.slots.ids[i], style: boardsSlotStyle,
		x: t.slots.x + (i%4)*(boardsSlotWidth+boardsSlotGap),
		y: t.slots.y + (i/4)*(boardsSlotHeight+boardsSlotGap),
		w: boardsSlotWidth, h: boardsSlotHeight}
}

// isSlot tells whether an object is one of this side's permanent blocks.
func (t *BoardsTransport) isSlot(hash string) bool {
	t.slotMu.Lock()
	defer t.slotMu.Unlock()
	return t.slots.has(hash)
}

// slotLog writes a log line about the permanent blocks. Two devices on one
// key, one of an older build, may turn them on and off for as long as both
// run: past the first 20 lines the rest are for a debug log.
func (t *BoardsTransport) slotLog(format string, args ...interface{}) {
	if t.slotLines.Add(1) <= 20 {
		utils.Infof(format, args...)
		return
	}
	utils.Debugf(format, args...)
}

// slotsDropped is told the objects someone dropped. Only a side that does
// not know the permanent blocks drops one of ours (an older build drops
// whatever it reads), so the packets go back to new objects until a mark
// comes again, and the blocks get new ids: a dropped one is not written to
// again.
func (t *BoardsTransport) slotsDropped(hashes []string) {
	hit := false
	for _, h := range hashes {
		if t.isSlot(h) {
			hit = true
			break
		}
	}
	if !hit {
		return
	}
	t.slotMu.Lock()
	t.slots = t.slots.another()
	t.slotMu.Unlock()
	t.peerData.Store(false)
	if t.peerSlots.Swap(false) {
		t.slotLog("[BOARDS] the other side dropped one of our permanent blocks, so it does not know them: a new object a packet again")
	}
}

// peerPlain is told that a packet came in an object without our mark: whoever
// is on the other side now is of an older build - an app not updated yet, on a
// key a newer one used before it, or a node put back to an older core. It
// looks for packets in the text alone, so it neither reads our blocks nor
// drops them, and nothing else would tell: the packets go back to new objects
// until a mark comes again.
func (t *BoardsTransport) peerPlain() {
	t.peerData.Store(false)
	if t.peerSlots.Swap(false) {
		t.slotLog("[BOARDS] the other side is of an older build now and does not read permanent blocks: a new object a packet again")
	}
}

// peerMarked is told what the other side's objects bore: its mark, and its
// data property. The first mark turns the permanent blocks on.
func (t *BoardsTransport) peerMarked(mark, data bool) {
	if !mark || t.oldBuild {
		return
	}
	if data {
		t.peerData.Store(true)
	}
	if t.peerSlots.CompareAndSwap(false, true) {
		where := "text"
		if t.peerData.Load() {
			where = "data property (the text stays empty)"
		}
		t.slotLog("[BOARDS] the other side knows permanent blocks: our packets now rewrite %d blocks of ours instead of new objects, in their %s", boardsSlots, where)
	}
}

// WaitSendSlot implements transport.SendPacer: it returns once the socket's
// budget, with the drops' reserve, and the brake would let an event go at
// once, so the batching layer builds its batch then and not before the wait.
// With no socket up it returns at once: Send then fails as it would, and the
// batching layer retries the batch.
func (t *BoardsTransport) WaitSendSlot(stop <-chan struct{}) bool {
	waited := false
	for {
		sess := t.session.Load()
		if sess == nil || sess.isClosed() {
			return waited
		}
		now := time.Now()
		wait := max(sess.pace.ready(now, boardsPaceReserve), t.brake.Delay(now))
		if wait <= 0 {
			return waited
		}
		waited = true
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-stop:
			timer.Stop()
			return waited
		case <-sess.closed:
			timer.Stop()
			return waited
		case <-t.done:
			timer.Stop()
			return waited
		}
	}
}

// awaitPace waits until the socket's budget allows a packet, leaving the
// drops their reserve, and then for the brake, which after a RATE_LIMITED has
// the last word; false if the socket or the carrier closed meanwhile.
func (t *BoardsTransport) awaitPace(sess *boardsSession) bool {
	for {
		wait := sess.pace.take(time.Now(), boardsPaceReserve)
		if wait == 0 {
			break
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-sess.closed:
			timer.Stop()
			return false
		case <-t.done:
			timer.Stop()
			return false
		}
	}
	return t.brake.Wait(sess.ctx) && !sess.isClosed()
}

// dropLoop clears the board for this socket: the objects queued to drop
// (received packets, a join snapshot's leftovers) and our own objects the
// peer has left lying past boardsOwnTTL, in drop-objects events of up to
// boardsDropBatch hashes, boardsDropBurst of them per tick.
func (t *BoardsTransport) dropLoop(sess *boardsSession) {
	tick := time.NewTicker(t.dropTick)
	defer tick.Stop()
	lastOwn := time.Now()
	for {
		select {
		case <-t.done:
			return
		case <-sess.closed:
			return
		case <-tick.C:
		}
		if now := time.Now(); now.Sub(lastOwn) >= time.Second {
			lastOwn = now
			if left := t.expiredOwn(now.Add(-t.ownTTL)); len(left) > 0 {
				utils.Debugf("[BOARDS] dropping %d own objects nobody dropped in %v", len(left), t.ownTTL)
				sess.queueDrop(left...)
			}
			t.brakeReleased()
		}
		for i := 0; i < boardsDropBurst && sess.pendingDrops() > 0; i++ {
			if sess.pace.take(time.Now(), 0) > 0 {
				break // the budget is spent; the next tick
			}
			// A drop is an event like any other: the brake holds it too.
			if !t.brake.Wait(sess.ctx) {
				return
			}
			hashes := sess.takeDrops(boardsDropBatch)
			if err := sess.writeEventObj("dashboard", buildDropObjects(hashes, *sess.participant.Load())); err != nil {
				utils.Debugf("[BOARDS] drop-objects: %v", err)
				return
			}
			utils.Debugf("[BOARDS] dropped %d objects", len(hashes))
		}
	}
}

// buildDropObjects is the drop-objects event for the given objects. The
// server finds an object by its hash alone.
func buildDropObjects(hashes []string, participant string) map[string]interface{} {
	objs := make([]map[string]string, len(hashes))
	for i, h := range hashes {
		objs[i] = map[string]string{"hash": h}
	}
	return map[string]interface{}{
		"action":      "drop-objects",
		"data":        map[string]interface{}{"objects": objs},
		"participant": participant,
	}
}

// boardsObject is one text object of ours: its id (the server's hash for
// it too), its text, its data property (none if empty), its style, and its
// place and size.
type boardsObject struct {
	id, text, data, style string
	x, y, w, h            int
}

// buildObjectEvent is the modify-objects event that puts the object on the
// board, or rewrites it if its id is there already.
func buildObjectEvent(o boardsObject, creator, participant string) map[string]interface{} {
	attrs := map[string]interface{}{
		"id":          o.id,
		"value":       o.text,
		"style":       o.style,
		"vertex":      "1",
		"type":        "textbox",
		"creatorHash": creator,
		"parent":      "DASHBOARD",
		"index":       "1",
	}
	if o.data != "" {
		attrs[boardsDataAttr] = o.data
	}
	return map[string]interface{}{
		"action": "modify-objects",
		"data": map[string]interface{}{
			"objects": []map[string]interface{}{
				{
					"_attributes_": attrs,
					"mxGeometry": []map[string]interface{}{
						{
							"_attributes_": map[string]interface{}{
								"x":      fmt.Sprintf("%d", o.x),
								"y":      fmt.Sprintf("%d", o.y),
								"width":  fmt.Sprintf("%d", o.w),
								"height": fmt.Sprintf("%d", o.h),
								"as":     "geometry",
							},
						},
					},
					"hash": o.id,
				},
			},
			"valueChanges": map[string]bool{
				o.id: true,
			},
		},
		"participant": participant,
	}
}

// buildModifyObjects is the modify-objects event carrying one packet as a
// one-off text object whose value is the base64 payload, as a side of an
// older build sends it (without our mark). Pure, and exported through
// BoardsModifyObjects so the JS port can be compared with it byte for byte.
func buildModifyObjects(b64, objID string, x, y int, creator, participant string) map[string]interface{} {
	return buildObjectEvent(boardsObject{id: objID, text: b64, style: boardsPacketStyle, x: x, y: y, w: 1, h: 1},
		creator, participant)
}

// BoardsModifyObjects is the JSON of the dashboard event buildModifyObjects
// makes: ["dashboard", {...}], as it goes on the wire after the "42<ack>"
// prefix.
func BoardsModifyObjects(b64, objID string, x, y int, creator, participant string) []byte {
	body, _ := json.Marshal([]interface{}{"dashboard", buildModifyObjects(b64, objID, x, y, creator, participant)})
	return body
}

// ---- keepalive ----

func (t *BoardsTransport) keepAliveLoop(sess *boardsSession) {
	tick := time.NewTicker(boardsPingInterval)
	defer tick.Stop()
	for {
		select {
		case <-sess.closed:
			return
		case <-t.done:
			return
		case <-tick.C:
			obj := map[string]interface{}{
				"action":      "heartbeat",
				"data":        map[string]interface{}{},
				"participant": *sess.participant.Load(),
			}
			if err := sess.writeEventObj("dashboard", obj); err != nil {
				utils.Debugf("[BOARDS] heartbeat: %v", err)
				return
			}
		}
	}
}

// ---- приём ----

func (t *BoardsTransport) handleMessage(sess *boardsSession, raw []byte) {
	if len(raw) == 1 && raw[0] == '2' {
		utils.Debugf("[BOARDS] ping -> pong")
		_ = sess.writeRaw("3")
		return
	}
	if len(raw) == 1 && raw[0] == '3' {
		return
	}

	if bytes.HasPrefix(raw, []byte("431[")) {
		// A snapshot handed over whole; readFrame parses a streamed one.
		snap, err := parseBoardsSnapshot(bytes.NewReader(raw[3:]))
		if err != nil {
			utils.Debugf("[BOARDS] join snapshot: %v", err)
		}
		snap.size = int64(len(raw))
		t.handleSnapshot(sess, snap)
		return
	}
	if bytes.HasPrefix(raw, []byte("43")) {
		t.handleAck(sess, raw)
		return
	}
	if bytes.HasPrefix(raw, []byte("41")) || bytes.HasPrefix(raw, []byte("44")) {
		// socket.io DISCONNECT / CONNECT_ERROR: the server let go of us and
		// will deliver nothing more on this socket; reconnect.
		utils.Infof("[BOARDS] the board ended the subscription: %s", shortStr(string(raw), 200))
		_ = sess.Conn.Close()
		return
	}
	if !bytes.HasPrefix(raw, []byte("42[")) {
		return
	}
	idx := bytes.IndexByte(raw, '[')
	if idx < 0 {
		return
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw[idx:], &arr); err != nil {
		return
	}
	if len(arr) < 2 {
		return
	}

	var envelope struct {
		Action      string          `json:"action"`
		Data        json.RawMessage `json:"data"`
		Participant string          `json:"participant"`
	}
	if err := json.Unmarshal(arr[1], &envelope); err != nil {
		return
	}

	switch envelope.Action {
	case "participant-connected":
		t.handleParticipantConnected(sess, envelope.Data)
	case "server-modify-objects", "modify-objects":
		t.handleServerModifyObjects(sess, envelope.Data, envelope.Action)
	case "server-drop-objects", "drop-objects":
		// Someone (the peer, or we) dropped objects: ours among them need
		// no dropping by us, and a permanent block of ours among them means
		// the other side does not know the blocks.
		dropped := droppedHashes(envelope.Data)
		t.forgetOwn(dropped)
		t.slotsDropped(dropped)
	case "participant-disconnected", "participant-rights-snapshot-supported", "in", "heartbeat":
	default:
		if utils.Throttled("boards.event."+envelope.Action, time.Hour) {
			utils.Debugf("[BOARDS] board event %q not handled: %s", envelope.Action, shortStr(string(arr[1]), 300))
		}
	}
}

// droppedHashes lists the objects a (server-)drop-objects event removed.
func droppedHashes(raw json.RawMessage) []string {
	var d struct {
		Objects []struct {
			Hash string `json:"hash"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil
	}
	out := make([]string, 0, len(d.Objects))
	for _, o := range d.Objects {
		if o.Hash != "" {
			out = append(out, o.Hash)
		}
	}
	return out
}

// handleAck reads the server's answer to one of our events. It is
// [{"result":true}] or, say, [{"error":{"code":200,"securityCode":
// "PAYLOAD_TOO_LARGE"}}] for a message over the server's limit - refusals
// that used to vanish here, so the logs could not show them. RATE_LIMITED
// brakes the carrier; 213 ("Presentation deleted") or 250 means the board
// is no more: the socket is closed, and connectLoop waits minutes before it
// looks again.
func (t *BoardsTransport) handleAck(sess *boardsSession, raw []byte) {
	if !bytes.Contains(raw, []byte(`"error"`)) {
		return
	}
	e := parseBoardsError(raw)
	if (e != nil && e.securityCode == "RATE_LIMITED") || bytes.Contains(raw, []byte(`"RATE_LIMITED"`)) {
		t.rateLimited(time.Now())
		return
	}
	if e != nil && boardsGoneCode(e.code) {
		why := fmt.Sprintf("code %d", e.code)
		if e.description != "" {
			why += ": " + shortStr(e.description, 120)
		}
		if sess.gone.CompareAndSwap(nil, &why) {
			utils.Infof("[BOARDS] the board refused a message: %s", shortStr(string(raw), 200))
			_ = sess.Conn.Close()
		}
		return
	}
	if utils.Throttled("boards.refused", time.Minute) {
		utils.Infof("[BOARDS] the board refused a message: %s", shortStr(string(raw), 200))
	}
}

func (t *BoardsTransport) handleParticipantConnected(sess *boardsSession, raw json.RawMessage) {
	var d struct {
		Participant struct {
			Hash    string `json:"hash"`
			Session string `json:"session"`
			Name    string `json:"name"`
		} `json:"participant"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return
	}
	utils.Debugf("[BOARDS] participant-connected: name=%q hash=%s session=%s",
		d.Participant.Name, shortStr(d.Participant.Hash, 8), shortStr(d.Participant.Session, 8))

	if d.Participant.Session != "" && sess.Info.session == "" {
		sess.Info.session = d.Participant.Session
	}

	// Our own arrival: the server has us on the dashboard. One of our name
	// after that is somebody else - another device with the same key has the
	// same name (newBoardsLook).
	if d.Participant.Name == sess.Info.name && d.Participant.Hash != "" && !sess.joined.Load() {
		h := d.Participant.Hash
		sess.creatorHash.Store(&h)
		utils.Debugf("[BOARDS] creatorHash from participant-connected: %s", shortStr(h, 8))
		sess.joined.Store(true)
	}
}

func (t *BoardsTransport) handleServerModifyObjects(sess *boardsSession, raw json.RawMessage, action string) {
	own := t.isOwn
	if t.oldBuild {
		own = nil
	}
	r := readPacketObjects(raw, *sess.participant.Load(), sess.Info.userHash, sess.Info.name, own, !t.oldBuild)
	payloads, toDelete := r.payloads, r.toDelete
	t.peerMarked(r.mark, r.data)
	if r.plain {
		t.peerPlain()
	}

	for _, decoded := range payloads {
		utils.Debugf("[BOARDS<-] %s pktlen=%d", action, len(decoded))
		t.RecordReceive(len(decoded))
		t.onDataMu.RLock()
		cb := t.onData
		t.onDataMu.RUnlock()
		if cb != nil {
			cb(decoded)
		}
	}

	// Received objects leave the board with the next drop batch, by hash.
	for _, o := range toDelete {
		if h, _ := o["hash"].(string); h != "" {
			sess.queueDrop(h)
		}
	}
}

// ModifyObjectsPayloads reads a (server-)modify-objects event as a side of
// an older build does: the packets carried by objects that are not our own
// echo (decoded, in order), and the drop-objects entries that delete exactly
// those objects from the board. Pure, and exported so the JS port can be
// compared with it.
func ModifyObjectsPayloads(raw json.RawMessage, myPart, myUser, myName string) (payloads [][]byte, toDelete []map[string]interface{}) {
	r := readPacketObjects(raw, myPart, myUser, myName, nil, false)
	return r.payloads, r.toDelete
}

// boardsRead is what one (server-)modify-objects event brought: the packets
// in the other side's objects (decoded, in order), the drop-objects entries
// for the one-off objects among them, and whether one of them bore the
// other side's mark (mark) and its data property (data), or a packet came
// without the mark (plain).
type boardsRead struct {
	payloads          [][]byte
	toDelete          []map[string]interface{}
	mark, data, plain bool
}

// readPacketObjects reads a (server-)modify-objects event. A packet is the
// base64 in an object's text or, when the text is empty, in its data
// property. With blocks (this build) the other side's permanent blocks (its
// mark on a style other than a one-off object's) stay on the board; without,
// as a side of an older build, the text alone is read and every object read
// is to be dropped. Our own echo is told by who made the object (myPart,
// myUser), by the name the event bears, and by the object itself: own (nil:
// not asked) knows the ids we gave ours, so an echo is one even on a board
// that tells our name differently.
func readPacketObjects(raw json.RawMessage, myPart, myUser, myName string, own func(hash string) bool, blocks bool) (r boardsRead) {
	var d struct {
		Dashboard string `json:"dashboard"`
		Name      string `json:"name"`
		Session   string `json:"session"`
		Objects   []struct {
			Attributes map[string]interface{}   `json:"_attributes_"`
			Hash       string                   `json:"hash"`
			Geometry   []map[string]interface{} `json:"mxGeometry"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return r
	}
	for _, o := range d.Objects {
		val, _ := o.Attributes["value"].(string)
		data, _ := o.Attributes[boardsDataAttr].(string)
		if !blocks {
			data = ""
		}
		if val == "" && data == "" {
			continue
		}
		creator, _ := o.Attributes["creatorHash"].(string)

		if creator != "" && (creator == myPart || creator == myUser) {
			continue // own echo
		}
		if d.Name != "" && d.Name == myName {
			continue // own echo
		}
		if own != nil && own(o.Hash) {
			continue // own echo
		}

		style, _ := o.Attributes["style"].(string)
		marked := strings.Contains(style, boardsMark)
		if marked {
			r.mark = true
			r.data = r.data || data != ""
		}
		packet := val
		if packet == "" {
			packet = data
		}
		decoded, err := base64.StdEncoding.DecodeString(packet)
		if err != nil || len(decoded) == 0 {
			continue
		}
		r.payloads = append(r.payloads, decoded)
		r.plain = r.plain || !marked

		if blocks && marked && !strings.HasPrefix(style, boardsPacketStyle) {
			continue // the other side's permanent block: it stays, to be rewritten
		}
		r.toDelete = append(r.toDelete, map[string]interface{}{
			"_attributes_": o.Attributes,
			"mxGeometry":   o.Geometry,
			"hash":         o.Hash,
		})
	}
	return r
}

// jar returns the transport's shared cookie jar (never nil).
func (t *BoardsTransport) jar() *cookiejar.Jar {
	t.jarMu.RLock()
	jar := t.cookieJar
	t.jarMu.RUnlock()
	if jar == nil {
		jar, _ = cookiejar.New(nil)
		t.jarMu.Lock()
		t.cookieJar = jar
		t.jarMu.Unlock()
	}
	return jar
}

// ---- CookieExchanger ----

// FetchCookies returns a snapshot of the transport's current cookie jar as
// name -> value for boards.yandex.ru.
func (t *BoardsTransport) FetchCookies() (map[string]string, error) {
	u, err := url.Parse("https://" + boardsBase + "/")
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, c := range t.jar().Cookies(u) {
		out[c.Name] = c.Value
	}
	return out, nil
}

// ApplyCookies replaces the transport's cookie jar and forces the current WS
// session to reconnect.
func (t *BoardsTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	u, _ := url.Parse("https://" + boardsBase + "/")
	jar, _ := cookiejar.New(nil)
	cookies := make([]*http.Cookie, 0, len(values))
	for k, v := range values {
		cookies = append(cookies, &http.Cookie{Name: k, Value: v, Path: "/"})
	}
	jar.SetCookies(u, cookies)

	t.jarMu.Lock()
	t.cookieJar = jar
	t.jarMu.Unlock()

	utils.Debugf("[BOARDS] applied %d cookies, forcing reconnect", len(cookies))

	if s := t.session.Load(); s != nil && s.Conn != nil {
		_ = s.Conn.Close()
	}
	return nil
}

// network is the network this carrier dials through (TransportConfig.Network).
func (t *BoardsTransport) network() string {
	if t.BaseTransport == nil {
		return ""
	}
	return t.GetConfig().Network
}
