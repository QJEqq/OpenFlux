package cupsonline

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/sergi/go-diff/diffmatchpatch"

	"github.com/p1neappleXpress/OpenFlux/netbind"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// baseRoomURL is where the rooms live. It's a variable only so tests can aim
// the transport at a local stand-in for cups.online.
var baseRoomURL = "https://interview.cups.online/live-coding/"

// SetBaseRoomURL aims the transport at another server and returns what puts
// the old address back. For tests only (a fake cups.online, in this package's
// tests and in the native-vs-JS interop tests of transport/script).
func SetBaseRoomURL(u string) (restore func()) {
	old := baseRoomURL
	baseRoomURL = u
	return func() { baseRoomURL = old }
}

const cupsUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"

type CupsonlineConfig struct {
	WSHandshakeTimeout  time.Duration
	WSReadTimeout       time.Duration
	WSWriteTimeout      time.Duration
	KeepAliveInterval   time.Duration
	ReconnectMinDelay   time.Duration
	ReconnectMaxDelay   time.Duration
	ReconnectMultiplier float64
	HTTPTimeout         time.Duration

	// Комнату, похожую на закрытую, проверяем не чаще этого: от Min с
	// удвоением до Max. Каждая такая проверка может заставить cups выдать
	// новую комнату, так что долбить её нельзя.
	RoomGoneRetryMin time.Duration
	RoomGoneRetryMax time.Duration

	// How long the rooms ask nothing after cups.online refused to let one in
	// for the address's limit (transport.AddressPause, shared by the host's
	// cores like the AddressGate). Each refused room used to come back at once
	// with fresh tokens, five times in as many seconds, and was then taken for
	// closed: some 240 requests for eight rooms, which kept the address over
	// its limit, and a node's channel could not start (live, 2026-12-14). After
	// it the rooms go LimitPauseStep apart: two or three have asked before the
	// first answer is in, and a node's 64 are all back in some 13 s.
	//
	// Refused again and again, a node asks ever more rarely, down to once in
	// LimitPauseMax: that night the refusals outlasted half an hour without a
	// single request. A client stops at LimitPauseMaxClient: a phone moves to
	// another address, and nothing would tell it that it may ask from there.
	LimitPauseMin       time.Duration
	LimitPauseMax       time.Duration
	LimitPauseMaxClient time.Duration
	LimitPauseStep      time.Duration

	// EnterRate is how many of their saved rooms the exits of a host enter a
	// second, all of them together, after the first EnterBurst; 0 does not pace
	// them (transport.AddressGate, its file next to AddrGateFile). AddrRate is
	// no help there: entering a room is two page loads and a socket before the
	// first message. A node whose cores had all just been restarted loaded the
	// pages of every channel within the same second, 48 rooms on six channels.
	// A client has one channel and is not paced. CUPS_ENTER_RATE overrides it.
	EnterRate  float64
	EnterBurst int

	// Батчинг внутри одного WS. Данные едут в целых row/column курсоров
	// (bytesPerNumber байт на число, два числа на курсор): cups.online больше
	// не принимает строку в column, но массив целых курсоров ретранслирует
	// как есть, дословно и по порядку.
	//
	// BatchMaxBytes — сколько байт пакетов копится за одну отправку.
	// MaxMessageData — сколько байт едет в одном сообщении: на проводе число
	// стоит ~4× своих байт, поэтому пачка режется на несколько сообщений,
	// каждое заведомо под потолком сервера (проверено probe'ом: ~21 KB
	// проходит, ~44 KB уже нет), а приёмная сторона склеивает их по порядку.
	// MaxCursors — страховочный потолок массива в одном сообщении.
	BatchMaxPackets int
	BatchMaxBytes   int
	MaxMessageData  int
	MaxCursors      int
	BatchTimeout    time.Duration

	// SendInterval is the least time between two messages on one channel: a
	// floor against micro-bursts, not the main throttle. On the striped wire
	// the pace is set by SendWindow (ack feedback), so this only keeps two
	// messages from leaving the same instant.
	SendInterval time.Duration
	// StreamResyncAfter gives up a packet whose rest has not come for this
	// long: a message of the sender's batch was lost, and the stream would
	// stay out of sync. 0 waits forever.
	StreamResyncAfter time.Duration

	// SendWindow is how many cursor RPCs a striped lane keeps in flight
	// before it waits for a reply. cups.online relays a room only so fast
	// (benchmarked ~130-200 KB/s delivered per room, the shard decides);
	// firing faster than that is dropped silently from the relay fan-out, so
	// a lane with no feedback wastes most of what it sends (measured 71% loss
	// at the old 12 ms cadence) and the stripe then spends retransmissions on
	// the drops and stalls the tunnel's TCP head-of-line. Bounding the RPCs in
	// flight makes a slow room (or a slow uplink) push back instead: the lane
	// sends again only once the server has answered, so it self-paces to each
	// room's true rate with no relay loss. 3 was the knee in the live sweep
	// (2 underran, 4 began to overrun); 0 turns the gate off.
	SendWindow int

	SendQueueSize int

	// Буферы сокета, а не лимит на сообщение: gorilla выделяет их целиком на
	// каждое соединение. MaxMessageBytes — сколько может прийти одним фреймом.
	ReadBufferSize  int
	WriteBufferSize int
	MaxMessageBytes int

	MaxPayloadBytes int

	NumRooms        int
	RoomCreatePause time.Duration

	StatsInterval time.Duration

	// RateBrake paces all of the transport's rooms after cups.online refuses
	// a message with 429 (see sendBrake). On by default.
	RateBrake bool

	// AddrRate and AddrBurst keep cups.online's budget for the address ahead
	// of time, for every room of every core on this host (they share the
	// AddressGate in AddrGateFile). Live (2026-11-18) the address had two
	// windows, any request over either refused (429) for ~20 s, the refused
	// ones not counted:
	//   - ~2500 requests in about two minutes: at 25 a second, 100 s went
	//     through, then everything was refused for 20 s, then it went again
	//     (full 12 KB messages at 8 a second, 45 MB, went through: it is the
	//     count, not the bytes);
	//   - ~800 in 30 s: a burst of 300 at ~44 a second, then 18 a second, was
	//     refused 20 s after the burst, ~830 requests into the last 30 s, twice.
	// A tunnel sending 30-50 a second spent the budget in about a minute and
	// its carrier was dead until the window came back, over and over; the
	// brake, which waits for refusals, could not stop that. Tunnels of 8 rooms
	// a side were refused at ~900-1000 requests even at 16-18 a second, where
	// one room took 2500: the rule is not all known. Live on one address for
	// both ends (10 MB down): 18 a second with a burst of 300 69.7 KB/s and 2
	// refusals, burst 30 44.6 KB/s and 3, 16/100 52.5 KB/s, 12/12 none but the
	// stripe starved (22.5 KB/s: a message waits its turn, the lanes resend
	// what they think lost). So the gate keeps 18 a second, the node's cores
	// together, and a refusal moves the session off the rooms until they take
	// messages again (see SendBlocked). The burst is 200: one of 300 and then
	// 18 a second is over the 800 in half a minute by itself, and a long
	// download was refused that far into it. AddrRate 0 turns the gate off.
	// CUPS_ADDR_RATE, CUPS_ADDR_BURST and OPENFLUX_CUPS_GATE_FILE ("off": this
	// process only) override them.
	AddrRate     float64
	AddrBurst    int
	AddrGateFile string

	// Network the rooms' sockets dial through (TransportConfig.Network).
	Network string
}

func DefaultCupsonlineConfig() CupsonlineConfig {
	return CupsonlineConfig{
		WSHandshakeTimeout: 15 * time.Second,
		// Сервер пингует каждые ~25 с и отвечает на наш keepalive раз в 20 с,
		// так что полторы минуты тишины — это мёртвое соединение.
		WSReadTimeout:       90 * time.Second,
		WSWriteTimeout:      15 * time.Second,
		KeepAliveInterval:   20 * time.Second,
		ReconnectMinDelay:   100 * time.Millisecond,
		ReconnectMaxDelay:   10 * time.Second,
		ReconnectMultiplier: 1.3,
		HTTPTimeout:         30 * time.Second,

		RoomGoneRetryMin: time.Minute,
		RoomGoneRetryMax: 30 * time.Minute,

		LimitPauseMin:       10 * time.Second,
		LimitPauseMax:       30 * time.Minute,
		LimitPauseMaxClient: time.Minute,
		LimitPauseStep:      200 * time.Millisecond,

		EnterRate:  1,
		EnterBurst: 8,

		BatchMaxPackets: 256,
		BatchMaxBytes:   22000,
		// 12288 bytes of data → ~2050 cursor integers → ~38 KB on the wire;
		// the live relay bench delivers 0% loss up to here, ~200 KB/s per
		// room (vs 134 at 8192), while 16000 trips the server's 1009
		// "message too big". The far side reassembles by the length prefix,
		// so a peer that still chunks at 8192 interops.
		MaxMessageData: 12288,
		// 12288 data bytes pack into ~1025 cursor integers; the live server
		// takes well over 2000 in one message, so this headroom is safe.
		MaxCursors:   1100,
		BatchTimeout: 2 * time.Millisecond,
		SendInterval: 12 * time.Millisecond,
		SendWindow:   3,
		// The old (unstriped) wire: a batch arrives as a burst of messages
		// SendInterval apart, well under a second even for the largest packet.
		StreamResyncAfter: 2 * time.Second,

		// В очереди кадры кодека (до ~8 KB), а не IP-пакеты: очередь длиннее
		// — это уже не буфер, а секунды задержки.
		SendQueueSize: 1024,

		ReadBufferSize:  64 << 10,
		WriteBufferSize: 64 << 10,
		MaxMessageBytes: 8 << 20,

		// Длина пакета во внутреннем кадре — uint16, так что один пакет не
		// может быть больше 65535 байт. Кадр кодека (до ~8 KB) с запасом
		// помещается и режется на сообщения при отправке.
		MaxPayloadBytes: 65535,

		NumRooms:        8,
		RoomCreatePause: 500 * time.Millisecond,

		StatsInterval: 5 * time.Second,
		RateBrake:     true,

		AddrRate:     18,
		AddrBurst:    200,
		AddrGateFile: cupsGateFile(),
	}
}

// cupsGateFile is the AddressGate's file: OPENFLUX_CUPS_GATE_FILE, "off" for
// none, else a file in the temp directory (the cores of a node share it).
func cupsGateFile() string {
	switch v := os.Getenv("OPENFLUX_CUPS_GATE_FILE"); v {
	case "off":
		return ""
	case "":
		return filepath.Join(os.TempDir(), "openflux-cups-gate")
	default:
		return v
	}
}

var (
	reMetaConnToken = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-token"[^>]+content="([^"]+)"`)
	reMetaConnURL   = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-url"[^>]+content="([^"]+)"`)
	reMetaSubURL    = regexp.MustCompile(`<meta[^>]+name="centrifuge-subscription-token-url"[^>]+content="([^"]+)"`)
	reDataRoomUUID  = regexp.MustCompile(`data-room="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
	reDataUserUUID  = regexp.MustCompile(`data-user="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
)

type cupsAuth struct {
	roomUUID   string
	userUUID   string
	connToken  string
	connURL    string
	subURL     string
	subToken   string
	channel    string
	httpClient *http.Client
	csrfToken  string
}

// authorize loads a room page and collects what it takes to join the room's
// channel. session carries the cookies of an earlier join over (nil starts a
// fresh one), so re-joining doesn't add a new participant every time.
func authorize(ctx context.Context, roomURL string, session *http.Client) (*cupsAuth, error) {
	client := session
	if client == nil {
		jar, _ := cookiejar.New(nil)
		client = &http.Client{
			Jar:     jar,
			Timeout: 30 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		}
	}

	req, _ := http.NewRequestWithContext(ctx, "GET", roomURL, nil)
	req.Header.Set("User-Agent", cupsUA)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "ru-RU,ru;q=0.9")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET room: %w", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return nil, fmt.Errorf("%w: GET room status %d", errRoomGone, resp.StatusCode)
	}
	// A page is refused with 403 for the same reason: 32 loads within eight
	// seconds all were, and the eight after them were not (live, 2026-12-14).
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: GET room status %d", errLimited, resp.StatusCode)
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("GET room status %d", resp.StatusCode)
	}

	html := string(body)
	a := &cupsAuth{
		roomUUID:   firstMatch(reDataRoomUUID, html),
		userUUID:   firstMatch(reDataUserUUID, html),
		connToken:  firstMatch(reMetaConnToken, html),
		connURL:    firstMatch(reMetaConnURL, html),
		subURL:     firstMatch(reMetaSubURL, html),
		httpClient: client,
	}
	for _, c := range client.Jar.Cookies(mustParseURL(roomURL)) {
		if c.Name == "csrftoken" {
			a.csrfToken = c.Value
			break
		}
	}
	if a.roomUUID == "" || a.userUUID == "" {
		// A closed room's page renders without the room/user data.
		return nil, fmt.Errorf("%w: room/user uuid missing", errRoomGone)
	}
	if a.connToken == "" || a.connURL == "" || a.subURL == "" {
		return nil, fmt.Errorf("centrifuge meta missing")
	}
	if a.csrfToken == "" {
		return nil, fmt.Errorf("csrftoken missing")
	}
	a.channel = fmt.Sprintf("$shared_editor:room-%s", a.roomUUID)

	subBody, _ := json.Marshal(map[string]string{"channel": a.channel})
	req2, _ := http.NewRequestWithContext(ctx, "POST", a.subURL, bytes.NewReader(subBody))
	req2.Header.Set("User-Agent", cupsUA)
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-CSRFToken", a.csrfToken)
	req2.Header.Set("Origin", originOf(roomURL))
	req2.Header.Set("Referer", roomURL)

	resp2, err := client.Do(req2)
	if err != nil {
		return nil, fmt.Errorf("POST sub token: %w", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode == http.StatusTooManyRequests {
		return nil, fmt.Errorf("%w: sub token status %d", errLimited, resp2.StatusCode)
	}
	if resp2.StatusCode != 200 {
		return nil, fmt.Errorf("sub token status %d", resp2.StatusCode)
	}
	var subResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body2, &subResp); err != nil {
		return nil, err
	}
	a.subToken = subResp.Token
	if a.subToken == "" {
		return nil, fmt.Errorf("empty sub token")
	}
	utils.Debugf("[CUPS] auth OK: room=%s user=%s", a.roomUUID, a.userUUID)
	return a, nil
}

var (
	// errRoomGone marks a room that no longer exists, as opposed to a network
	// hiccup on the way to it.
	errRoomGone = errors.New("комната не существует")
	// errRefused marks Centrifugo turning our tokens down, with an error
	// reply or by hanging up mid-handshake. Only a fresh join fixes that.
	errRefused = errors.New("refused")
	// errLimited marks cups.online refusing the address for asking too often
	// (429, a page with 403 too). Neither the room nor its tokens are at fault:
	// only time helps.
	errLimited = errors.New("limited")
	errNoRoom  = errors.New("cups: нет подключённой комнаты")
	errStopped = errors.New("cups: транспорт остановлен")
)

func joinURL(roomUUID string) string { return baseRoomURL + "?room=" + roomUUID }

// joinRoom enters an existing room. A room that's gone can come back as a
// fresh one (a different uuid) instead of an error, so that counts as gone.
func joinRoom(ctx context.Context, roomUUID string, session *http.Client) (*cupsAuth, error) {
	a, err := authorize(ctx, joinURL(roomUUID), session)
	if err != nil {
		return nil, err
	}
	if a.roomUUID != roomUUID {
		return nil, fmt.Errorf("%w: вместо неё выдана новая %s", errRoomGone, shortRoom(a.roomUUID))
	}
	return a, nil
}

// readReply waits for the reply to command id. Centrifugo reports refusals
// (expired token, unknown channel...) as {"error": ...} in the reply, which
// used to be ignored - the channel then just sat there never receiving
// anything. Centrifugo may also pack several messages into one frame, one per
// line; whatever else comes along (a ping, a push) goes to other.
func readReply(conn *websocket.Conn, timeout time.Duration, id int, what string, other func([]byte)) error {
	deadline := time.Now().Add(timeout)
	for {
		conn.SetReadDeadline(deadline)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) {
				return fmt.Errorf("%w: %s: %v", errRefused, what, err)
			}
			return err
		}
		found := false
		var refusal error
		for _, line := range splitFrame(raw) {
			if !found {
				if ok, err := matchReply(line, id); ok {
					found, refusal = true, err
					continue
				}
			}
			if other != nil {
				other(line)
			}
		}
		if refusal != nil {
			return fmt.Errorf("%w: %s: %w", errRefused, what, refusal)
		}
		if found {
			return nil
		}
	}
}

// matchReply reports whether line is the reply to command id, and the error
// it carries if it is one.
func matchReply(line []byte, id int) (bool, error) {
	if isPing(line) {
		return false, nil
	}
	var reply struct {
		ID    int `json:"id"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(line, &reply) != nil || reply.ID != id {
		return false, nil
	}
	if reply.Error != nil {
		err := fmt.Errorf("%d %s", reply.Error.Code, reply.Error.Message)
		if reply.Error.Code == http.StatusTooManyRequests {
			err = fmt.Errorf("%w: %v", errLimited, err)
		}
		return true, err
	}
	return true, nil
}

// splitFrame takes apart a frame Centrifugo may have packed several messages
// into, one per line. Parsing such a frame whole fails, which silently lost
// every packet in it.
func splitFrame(raw []byte) [][]byte {
	var out [][]byte
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if line = bytes.TrimSpace(line); len(line) > 0 {
			out = append(out, line)
		}
	}
	return out
}

// isPing reports a Centrifugo server ping, which must be answered in kind.
func isPing(line []byte) bool { return string(line) == "{}" }

func shortRoom(roomUUID string) string {
	if len(roomUUID) > 8 {
		return roomUUID[:8]
	}
	return roomUUID
}

// fmtUptime renders a duration the way the log reads best: "47ч12м", "3м05с".
func fmtUptime(d time.Duration) string {
	d = d.Round(time.Second)
	h, m, s := int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60
	if h > 0 {
		return fmt.Sprintf("%dч%02dм", h, m)
	}
	return fmt.Sprintf("%dм%02dс", m, s)
}

// parseRoomList pulls room uuids out of --url: the packed base64 list the
// exit node prints, bare or as ?rooms=, or a single ?room=.
func parseRoomList(rawURL string) []string {
	ids, _ := parseRooms(rawURL)
	return ids
}

// parseRooms is parseRoomList plus whether the list is in the striped format
// (transport.PackRooms): a single ?room= (a phpbox exit) never is.
func parseRooms(rawURL string) ([]string, bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, false
	}
	if u, err := url.Parse(rawURL); err == nil {
		q := u.Query()
		if packed := q.Get("rooms"); packed != "" {
			if ids, striped, err := transport.UnpackRooms(packed); err == nil {
				return ids, striped
			}
		} else if single := q.Get("room"); single != "" {
			return []string{single}, false
		}
	}
	if ids, striped, err := transport.UnpackRooms(rawURL); err == nil {
		return ids, striped
	}
	return nil, false
}

func createRooms(ctx context.Context, baseURL string, n int, pause time.Duration) ([]*cupsAuth, error) {
	if baseURL == "" {
		baseURL = baseRoomURL
	}
	out := make([]*cupsAuth, 0, n)
	delay := pause
	if delay <= 0 {
		delay = 150 * time.Millisecond
	}
	var lastErr error
	for i := 0; i < n; i++ {
		var a *cupsAuth
		for attempt := 0; attempt < 6; attempt++ {
			a, lastErr = authorize(ctx, baseURL, nil)
			if lastErr == nil {
				break
			}
			msg := lastErr.Error()
			var wait time.Duration
			if strings.Contains(msg, "403") || strings.Contains(msg, "429") {
				wait = delay * time.Duration(1<<uint(attempt))
				if wait > 30*time.Second {
					wait = 30 * time.Second
				}
			} else {
				wait = delay * time.Duration(attempt+1)
			}
			utils.Debugf("[CUPS] room %d attempt %d failed: %v (wait %v)", i+1, attempt+1, lastErr, wait)
			if !sleepCtx(ctx, wait) {
				return nil, fmt.Errorf("%w (%v)", errStopped, lastErr)
			}
		}
		if a == nil {
			utils.Debugf("[CUPS] room %d skipped: %v", i+1, lastErr)
			if errors.Is(lastErr, errLimited) {
				break // the address is refused, so would be the next one
			}
			continue
		}
		out = append(out, a)
		utils.Debugf("[CUPS] created room %d/%d: %s", i+1, n, a.roomUUID)
		if i < n-1 && !sleepCtx(ctx, delay) {
			return nil, errStopped
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("could not create any room: %w", lastErr)
	}
	return out, nil
}

// CreateRoomList creates new rooms, as an exit started without a room list
// does, and returns their packed list for --url. The "Своя нода" wizard
// creates them from the app so the node starts with the list in its config
// and keeps the same rooms, and the same link, across restarts.
func CreateRoomList(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, cfg.NumRooms, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	ids := make([]string, len(auths))
	for i, a := range auths {
		ids[i] = a.roomUUID
	}
	return transport.PackRooms(ids, stripeNewRooms()), nil
}

// CreateRoom creates one room and returns its uuid: what a phpbox exit, which
// joins exactly one room, needs.
func CreateRoom(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, 1, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	if len(auths) == 0 {
		return "", errors.New("cups.online не создал комнату")
	}
	return auths[0].roomUUID, nil
}

// packRooms packs a list in the old, unstriped format.
func packRooms(ids []string) string { return transport.PackRooms(ids, false) }

func unpackRooms(s string) ([]string, error) {
	ids, _, err := transport.UnpackRooms(s)
	return ids, err
}

func envInt(name string) int {
	n, _ := strconv.Atoi(os.Getenv(name))
	return n
}

// stripeNewRooms: rooms an exit or the wizard creates now get the striped
// list, unless CUPS_STRIPE=0 asks for the old wire (for peers older than
// 0.7.1).
func stripeNewRooms() bool { return os.Getenv("CUPS_STRIPE") != "0" }

// sleepCtx waits for d, or less if ctx ends first; it reports whether the
// whole wait went by.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// ---- per-channel stats ----

type channelStats struct {
	idx         int
	roomUUID    string
	packetsSent atomic.Uint64
	packetsRecv atomic.Uint64
	bytesSent   atomic.Uint64
	bytesRecv   atomic.Uint64
	batchesSent atomic.Uint64
	batchesRecv atomic.Uint64
	reconnects  atomic.Uint64
	dropped     atomic.Uint64
	rpcErrors   atomic.Uint64 // the server turned a message down
}

// ---- WS ----

type cupsWS struct {
	idx      int
	roomUUID string
	joinedAt time.Time

	// brake is the transport's, shared by all its rooms (see roomBrake).
	brake *transport.RateBrake
	// gate is the address's budget, shared with every room of every core of
	// the host (see CupsonlineConfig.AddrRate).
	gate *transport.AddressGate
	// refusedAt and takenAt are the transport's (see SendBlocked).
	refusedAt, takenAt *atomic.Int64
	// limit is the pause the host's rooms keep once one was refused entry for
	// the address's limit; limitTold is the one the journal was told of.
	limit     *transport.AddressPause
	limitTold *atomic.Int64
	// enter paces the joins of an exit's rooms, nil: at once (see EnterRate).
	enter *transport.AddressGate
	// turns is held by the room that waits for the address's budget with a
	// message of the stripe's: one at a time (see pullLoop).
	turns *sync.Mutex

	// authPtr is swapped on every re-join (fresh tokens), so it's atomic. It
	// stays nil until the room has been entered at least once.
	authPtr atomic.Pointer[cupsAuth]
	// session keeps the cookies between joins (run's goroutine only).
	session *http.Client

	// dead is set while the room looks closed; onRoomState reports the
	// change so the operator can see when (and after how long) it happened.
	dead        atomic.Bool
	goneDelay   time.Duration // run's goroutine only
	lastSend    time.Time     // sendLoop goroutine only; paces messages
	onRoomState func()

	config CupsonlineConfig
	conn   *websocket.Conn

	writeMu sync.Mutex
	rpcID   atomic.Int64
	onData  func([]byte)

	ctx       context.Context
	connected atomic.Bool

	// recvBufs reassemble each peer's byte stream across messages (one packet
	// may be split over several), one buffer per room member: when two members
	// send at once - two generations of a PHP exit handing over - a packet cut
	// across messages must not take the other member's bytes into its middle.
	// Touched only by the read goroutine, and reset on every reconnect - a
	// packet split across a drop is lost, like on any link.
	recvBufs map[string][]byte
	// recvSince is when each member's pending part of a packet began.
	recvSince map[string]time.Time

	sendQueue chan []byte

	// pull, when set, makes this room a stripe lane: sendLoop takes pieces
	// from the stripe instead of sendQueue (see pullLoop). wake says the
	// stripe has something for it, or that an in-flight RPC was answered.
	pull atomic.Pointer[func(max int) [][]byte]
	wake chan struct{}
	// inflight counts cursor RPCs sent on this socket and not yet answered;
	// dataIDs are their command ids. The puller waits while inflight reaches
	// the window (see pullLoop); a reply decrements it (see handleReply).
	// Both are reset with the socket.
	window   int
	inflight atomic.Int64
	dataIDs  sync.Map
	// framed: on the striped wire every message carries whole packets only
	// (see pullLoop), so it is read on its own, without a stream buffer.
	framed bool

	// Shared-document channel. cups gates shared_editor_change_cursors (one
	// write, then 403), so data rides shared_editor_change_code: the room's
	// document is two slots joined by a fixed separator - "<slotA>\n####\n
	// <slotB>" - and the exit (slot A) and the client (slot B) each replace
	// only their own slot with a diff-match-patch patch, so a patch for one
	// slot never touches the other (the separator anchors its context; '#'
	// cannot occur in base64). Each code_update push carries the whole
	// document; a peer reads the slot it does not own. Touched by the send
	// goroutine (sendChunkID) and the read goroutine (applyDoc) under docMu.
	writesSlotA bool
	dmp         *diffmatchpatch.DiffMatchPatch
	docMu       sync.Mutex
	rawDoc      string // last-seen full server document (both slots)
	rawVer      int64  // its version
	myVal       string // base64 of our slot's current value, as on the server
	missed      int    // writes in a row the server did not apply
	knownPlace  bool   // the client names the place it knows, not the end (see endPatch)
	sawSep      bool   // whether the two-slot separator is in play yet
	// Deduping peer updates goes by version, not content: consecutive parts of
	// one packet can be byte-identical (repetitive data on 256-aligned cuts),
	// so a content check would drop a real part. Each write gets a unique room
	// version; myVers holds the versions of our own writes (from their replies)
	// so their echoes are skipped, and lastPeerVer is the newest peer write
	// delivered, so redeliveries and our echoes never reach the stream twice.
	// cups.online shows a write to the room before it answers the writer, so an
	// echo mostly comes while its version is still unknown: applyDoc tells it by
	// the slots instead, and echoVer is the newest one it has seen go by.
	myVers      map[int64]bool
	lastPeerVer int64
	echoVer     int64

	stats *channelStats
}

// docSep joins the two slots of a room's shared document. It is long enough
// (and made of a byte base64 never emits) that a diff-match-patch patch
// replacing one slot keeps its whole context on the stable side of the
// separator, so patches for the two slots never collide - verified live
// against cups.online's server, including under stale concurrent patches.
const docSep = "\n####\n"

// mySlotOf and peerSlotOf split a document into the slot we write and the slot
// the peer writes. The separator's first occurrence divides them.
func (w *cupsWS) mySlotOf(doc string) (string, bool) {
	i := strings.Index(doc, docSep)
	if i < 0 {
		return "", false
	}
	if w.writesSlotA {
		return doc[:i], true
	}
	return doc[i+len(docSep):], true
}

func (w *cupsWS) peerSlotOf(doc string) (string, bool) {
	i := strings.Index(doc, docSep)
	if i < 0 {
		return "", false
	}
	if w.writesSlotA {
		return doc[i+len(docSep):], true
	}
	return doc[:i], true
}

// setMySlot returns doc with our slot set to val, the peer's slot and the
// separator left intact. When doc has no separator yet (the bare room
// template, or an empty room) it lays one down, our slot on our side and the
// peer's side empty.
func (w *cupsWS) setMySlot(doc, val string) string {
	i := strings.Index(doc, docSep)
	if w.writesSlotA {
		if i < 0 {
			return val + docSep
		}
		return val + doc[i:] // doc[i:] == separator + peer slot
	}
	if i < 0 {
		return docSep + val
	}
	return doc[:i+len(docSep)] + val
}

// slotPatch builds the change_code diff that replaces our slot in doc (the
// last full document the server showed us) with val, leaving the peer's slot
// be. The diffs are spelled out from the known change rather than found by a
// text diff: that skips diff-match-patch's O(n*d) scan of two unrelated base64
// blobs, which dominated the send cost. The whole other side of the document
// rides as equal context, so the patch carries the real position of our slot;
// the server (and patchMake here) keep only a few characters of context around
// the change, so the patch itself stays small. Position matters because the
// server locates a patch within a bounded distance of where it expects it: a
// patch anchored only by the separator, as if the peer's slot were empty, is
// unfindable once that slot holds kilobytes of data, and the write is lost.
// Our slot A is at the start of the document, always where the patch says; for
// slot B see endPatch.
// With no separator yet (the first write) the room is still the bare template,
// so fall back to a diff of the whole thing, which lays the separator down.
func (w *cupsWS) slotPatch(doc, old, val string) string {
	i := strings.Index(doc, docSep)
	if i < 0 {
		return w.dmp.PatchToText(w.dmp.PatchMake(doc, w.setMySlot(doc, val)))
	}
	change := make([]diffmatchpatch.Diff, 0, 2)
	if old != "" {
		change = append(change, diffmatchpatch.Diff{Type: diffmatchpatch.DiffDelete, Text: old})
	}
	if val != "" {
		change = append(change, diffmatchpatch.Diff{Type: diffmatchpatch.DiffInsert, Text: val})
	}
	// The peer's side of doc rides as equal context, so the patch carries the
	// true position of our slot; old is what we last put there, which may run
	// ahead of doc when a batch sends several patches before any reply, so the
	// patches still chain. patchMake keeps only a few characters of the context
	// around the change, so the patch stays small whatever the peer's slot.
	var diffs []diffmatchpatch.Diff
	if w.writesSlotA {
		after := doc[i:] // separator + peer slot
		diffs = append(change, diffmatchpatch.Diff{Type: diffmatchpatch.DiffEqual, Text: after})
	} else {
		before := doc[:i+len(docSep)] // peer slot + separator
		diffs = append([]diffmatchpatch.Diff{{Type: diffmatchpatch.DiffEqual, Text: before}}, change...)
	}
	patches := w.dmp.PatchMake(diffs)
	if !w.writesSlotA && !w.knownPlace {
		return w.endPatch(patches, i+len(docSep), old)
	}
	return w.dmp.PatchToText(patches)
}

// pastEnd is past the end of any document. The server looks for a patch around
// the place it names, and takes a place past the end for the end.
const pastEnd = 1 << 20

// placeMisses is how many writes in a row may go amiss before the client names
// the place of the next one the other way, the end or the place it knows: a
// server may take a place past the end for something else.
const placeMisses = 3

// endPatch is the text of patches, made to replace old in our slot B, which
// begins at start, so that the server finds the slot wherever it is by then.
// The exit rewrites slot A, in front of it, many times a second, with anything
// from nothing to 16 KB, so the place our last view of the document gives is
// mostly off, and the server does not find a patch some 500 characters from
// where it says it is (half of diff-match-patch's Match_Distance). On the bench
// a sixth to a quarter of the client's writes was lost that way, the more the
// longer the way to the server; its acks and requests waited for a resend, and
// a page took three times as long.
//
// So the patches are placed past the end, and before them goes one that changes
// nothing: the last characters of our slot, which are the last ones of the
// document whatever its length. The server finds it there and moves the patches
// after it by as much as it was off, so they land on the spot.
func (w *cupsWS) endPatch(patches []diffmatchpatch.Patch, start int, old string) string {
	n := min(len(old), w.dmp.MatchMaxBits)
	tail := old[len(old)-n:]
	if strings.Trim(tail, base64Chars) != "" {
		return w.dmp.PatchToText(patches) // not a value of ours; a patch would have to escape it
	}
	for i := range patches {
		patches[i].Start1 += pastEnd
		patches[i].Start2 += pastEnd
	}
	text := w.dmp.PatchToText(patches)
	if n == 0 {
		return text // the slot is empty: the patch itself is at the end
	}
	at := pastEnd + start + len(old) - n + 1
	return fmt.Sprintf("@@ -%d,%d +%d,%d @@\n %s\n", at, n, at, n, tail) + text
}

const base64Chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="

// seeDocLocked keeps the newest document the server has shown us. The replies
// to our writes and the room's pushes overtake one another, and going back to
// an older document would make the next echo look like news from the peer.
func (w *cupsWS) seeDocLocked(code string, ver int64) {
	if ver != 0 && ver < w.rawVer {
		return
	}
	w.rawDoc, w.rawVer = code, ver
	if strings.Contains(code, docSep) {
		w.sawSep = true
	}
}

// changedLocked compares a document with the newest one seen so far: ours if
// our slot moved, which only a write of ours does, news if the peer's did. An
// older document says nothing about who wrote what: not ours, and maybe news.
func (w *cupsWS) changedLocked(code string, ver int64) (ours, news bool) {
	if ver != 0 && ver < w.rawVer {
		return false, true
	}
	mine, _ := w.mySlotOf(code)
	had, _ := w.mySlotOf(w.rawDoc)
	peer, _ := w.peerSlotOf(code)
	was, _ := w.peerSlotOf(w.rawDoc)
	return mine != had, peer != was
}

// absorbMine takes in the document our own change_code reply returned: it pins
// our slot to the server's copy, so the next patch is built on exactly what the
// server holds (healing any drift a refused write left), and records the
// write's version, unless its code_update echo has been here already, so that
// applyDoc recognizes the echo and skips it. One write is in flight at a time
// (window 1), so the reply always reflects our latest patch and the pin never
// rewinds us.
func (w *cupsWS) absorbMine(code string, ver int64) {
	w.docMu.Lock()
	defer w.docMu.Unlock()
	w.seeDocLocked(code, ver)
	if m, ok := w.mySlotOf(w.rawDoc); ok { // the newest one, this write in it
		if m == w.myVal {
			w.missed = 0
		} else if w.framed && !w.writesSlotA { // not a batch's, whose later writes are on their way
			if w.missed++; w.missed == placeMisses {
				w.missed, w.knownPlace = 0, !w.knownPlace
				if utils.Throttled("cups.place", time.Minute) {
					utils.Infof("[CUPS] room %s: %d writes in a row did not land, placing the next ones the other way (from the end: %v)",
						shortRoom(w.roomUUID), placeMisses, !w.knownPlace)
				}
			}
		}
		w.myVal = m
	}
	if ver > w.echoVer {
		w.myVers[ver] = true
	}
}

// applyDoc takes in a server document from a code_update push and hands the
// peer's slot on when it is a new peer write. Each write has a unique room
// version: our own (in myVers, from their replies) are echoes and skipped; one
// at or below the last peer write delivered is a redelivery and skipped; any
// other is new peer data, delivered whatever its bytes - except a document
// where only our own slot moved, an echo ahead of its reply. Taken for the
// peer's, it would hand on once more what the peer's slot still holds: a packet
// twice over, or, after the peer restarted, a piece of its previous run.
func (w *cupsWS) applyDoc(code string, ver int64) {
	w.docMu.Lock()
	ours, news := w.changedLocked(code, ver)
	w.seeDocLocked(code, ver)
	if ours {
		w.echoVer = ver
	}
	switch {
	case ver != 0 && w.myVers[ver]:
		delete(w.myVers, ver) // our own echo
		w.docMu.Unlock()
		return
	case ver != 0 && ver <= w.lastPeerVer:
		w.docMu.Unlock()
		return // redelivery or older
	case ours && !news:
		w.docMu.Unlock()
		return // our own echo, ahead of its reply
	}
	peer, ok := w.peerSlotOf(code)
	if !ok {
		w.docMu.Unlock()
		return
	}
	if ver != 0 {
		w.lastPeerVer = ver
		for k := range w.myVers { // prune: those versions can no longer recur
			if k <= ver {
				delete(w.myVers, k)
			}
		}
	}
	w.docMu.Unlock()

	decoded, err := base64.StdEncoding.DecodeString(peer)
	if err != nil {
		return
	}
	w.deliverStream(decoded)
}

func (w *cupsWS) nextID() int64 { return w.rpcID.Add(1) }

func (w *cupsWS) auth() *cupsAuth { return w.authPtr.Load() }

func (w *cupsWS) writeRaw(data []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("ws not connected")
	}
	w.conn.SetWriteDeadline(time.Now().Add(w.config.WSWriteTimeout))
	if err := w.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		// A failed or timed-out write leaves the socket unusable. Closing it
		// makes the reader notice and reconnect instead of sitting on a dead
		// channel until the read timeout.
		w.conn.Close()
		return err
	}
	return nil
}

func (w *cupsWS) writeJSON(v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.writeRaw(data)
}

// currentConn returns the currently active WebSocket, if any.
func (w *cupsWS) currentConn() *websocket.Conn {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return w.conn
}

// roomDeadAfterFails is how many joins in a row may fail to reach a
// subscribed channel (with fresh tokens each time) before the room is
// reported closed even though its page still loads.
const roomDeadAfterFails = 5

func (w *cupsWS) run() {
	delay := w.config.ReconnectMinDelay
	fails := 0
	// Start hands over freshly joined rooms; one it couldn't enter has no
	// tokens yet and has to be joined first.
	needJoin := w.auth() == nil
	for w.mayAsk() {
		if needJoin || w.dead.Load() {
			if d := w.enter.Reserve(time.Now()); d > 0 {
				if !sleepCtx(w.ctx, d) {
					return
				}
				if !w.limit.Until().IsZero() {
					continue // others were refused meanwhile
				}
			}
			if err := w.join(); err != nil {
				if errors.Is(err, errLimited) {
					w.limit.Refused(time.Now())
					continue
				}
				if !sleepCtx(w.ctx, w.retryDelay(delay)) {
					return
				}
				delay = w.backoff(delay)
				continue
			}
			needJoin = false
		}

		err := w.connectAndServe()
		wasReady := w.connected.Swap(false)
		if w.ctx.Err() != nil {
			return
		}
		utils.Debugf("[CUPS] ws error (%s): %v", w.roomUUID, err)
		if errors.Is(err, errLimited) {
			w.limit.Refused(time.Now())
			continue // the room and its tokens are fine: no strike, no re-join
		}
		if wasReady {
			delay = w.config.ReconnectMinDelay
			fails = 0
		} else if fails++; fails == roomDeadAfterFails {
			w.markDead(fmt.Errorf("канал не поднимается %d раз подряд: %v", fails, err))
		}
		w.stats.reconnects.Add(1)
		// Tokens come from the room page once per join and can expire, so
		// reconnecting with the old ones may never work again. Re-join when
		// Centrifugo turned them down, and every other failed attempt in case
		// it said so just by hanging up. A connection that was working and
		// dropped just reconnects: a join is two page loads, and a reconnect
		// storm of those is how an IP gets rate-limited.
		needJoin = errors.Is(err, errRefused) || (!wasReady && fails%2 == 0)
		if !sleepCtx(w.ctx, w.retryDelay(delay)) {
			return
		}
		delay = w.backoff(delay)
	}
}

// mayAsk waits until cups.online may be asked to let the room in: at once, or
// once the address's pause is over (see CupsonlineConfig.LimitPauseMin).
func (w *cupsWS) mayAsk() bool {
	tellLimit(w.limitTold, w.limit.Until())
	return w.limit.Wait(w.ctx)
}

// tellLimit tells the journal, once per pause, why the channel is not up.
func tellLimit(told *atomic.Int64, until time.Time) {
	if until.IsZero() || told.Swap(until.UnixNano()) == until.UnixNano() {
		return
	}
	utils.Infof("[CUPS] Cups: сайт отказывает этому адресу: слишком много запросов, нужно подождать. Комнаты целы, пересоздавать их не нужно: канал поднимется сам. Следующая попытка через %s", time.Until(until).Round(time.Second))
}

// retryDelay is the wait before the next attempt: the usual backoff, or the
// much slower probe interval while the room looks closed.
func (w *cupsWS) retryDelay(delay time.Duration) time.Duration {
	if !w.dead.Load() {
		return delay
	}
	d := w.goneDelay
	w.goneDelay = min(2*d, w.config.RoomGoneRetryMax)
	return d
}

func (w *cupsWS) backoff(delay time.Duration) time.Duration {
	return min(time.Duration(float64(delay)*w.config.ReconnectMultiplier), w.config.ReconnectMaxDelay)
}

// join enters the room for fresh tokens, in the same session as before. This
// is also where a closed room shows itself.
func (w *cupsWS) join() error {
	a, err := joinRoom(w.ctx, w.roomUUID, w.session)
	if err != nil {
		// Next time from a clean session, in case this one is what's broken.
		w.session = nil
		if errors.Is(err, errRoomGone) {
			w.markDead(err)
		} else if w.ctx.Err() == nil {
			utils.Debugf("[CUPS] join %s failed: %v", w.roomUUID, err)
		}
		return err
	}
	w.session = a.httpClient
	w.authPtr.Store(a)
	return nil
}

func (w *cupsWS) markDead(err error) {
	if w.dead.Swap(true) {
		return
	}
	utils.Infof("[ERROR] Cups: комната %s закрылась (в работе %s): %v",
		shortRoom(w.roomUUID), fmtUptime(time.Since(w.joinedAt)), err)
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) markAlive() {
	w.goneDelay = w.config.RoomGoneRetryMin
	if !w.dead.Swap(false) {
		return
	}
	utils.Infof("[CUPS] Cups: комната %s снова доступна", shortRoom(w.roomUUID))
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) connectAndServe() error {
	a := w.auth()
	wsURL := strings.Replace(a.connURL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
	wsURL = strings.TrimRight(wsURL, "/") + "/websocket"

	header := http.Header{}
	header.Set("Origin", originOf(a.connURL))
	header.Set("User-Agent", cupsUA)
	for _, c := range a.httpClient.Jar.Cookies(mustParseURL(a.connURL)) {
		header.Add("Cookie", c.Name+"="+c.Value)
	}

	dial := netbind.DialContextFor(w.config.Network)
	if w.framed {
		dial = dialLane(dial)
	}
	dialer := websocket.Dialer{
		NetDialContext:   dial,
		HandshakeTimeout: w.config.WSHandshakeTimeout,
		ReadBufferSize:   w.config.ReadBufferSize,
		WriteBufferSize:  w.config.WriteBufferSize,
	}
	conn, resp, err := dialer.DialContext(w.ctx, wsURL, header)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
			return fmt.Errorf("%w: dial: %v", errLimited, err)
		}
		return fmt.Errorf("dial: %w", err)
	}
	// Stop mustn't have to wait for the server's next message to take the
	// reader down.
	unhook := context.AfterFunc(w.ctx, func() { conn.Close() })
	defer unhook()
	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()
	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	conn.SetReadLimit(int64(w.config.MaxMessageBytes))
	// Fresh socket, fresh stream: drop any half-assembled packet from before.
	w.recvBufs = nil
	w.recvSince = nil
	// Fresh socket, fresh document view: initDoc below reseeds it from the
	// server after subscribe. sawSep stays off so the first patch is built on
	// the real document; lastPeerVer is set by initDoc to the room's current
	// version so what was already in the peer's slot is not replayed as new.
	w.docMu.Lock()
	w.rawDoc, w.myVal, w.sawSep, w.lastPeerVer = "", "", false, 0
	w.rawVer, w.echoVer = 0, 0
	w.missed, w.knownPlace = 0, false
	w.myVers = map[int64]bool{}
	w.docMu.Unlock()
	// The replies to RPCs sent on the old socket will never come; start the
	// in-flight count and its ids clean so the puller isn't stuck at the
	// window forever.
	w.inflight.Store(0)
	w.dataIDs.Range(func(k, _ any) bool { w.dataIDs.Delete(k); return true })

	if err := w.writeJSON(map[string]interface{}{
		"id": 1, "connect": map[string]interface{}{"token": a.connToken, "name": "js"},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 1, "connect", w.handleReply); err != nil {
		return err
	}
	if err := w.writeJSON(map[string]interface{}{
		"id": 2, "subscribe": map[string]interface{}{"channel": a.channel, "token": a.subToken},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 2, "subscribe", w.handleReply); err != nil {
		return err
	}
	// Learn the room's current shared document before any patch, and (on the
	// exit) lay down the two-slot separator if the room is still the template,
	// so the client has an anchor to write its slot against.
	if err := w.initDoc(conn); err != nil {
		return err
	}
	w.connected.Store(true)
	w.limit.Taken()
	if w.limitTold.Swap(0) != 0 {
		utils.Infof("[CUPS] Cups: сайт снова отвечает, комнаты подключаются")
	}
	w.markAlive()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	utils.Debugf("[CUPS] WS ready: %s", a.roomUUID)

	kaStop := make(chan struct{})
	go w.keepAliveLoop(kaStop)
	defer close(kaStop)

	for {
		conn.SetReadDeadline(time.Now().Add(w.config.WSReadTimeout))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		w.handleMessage(raw)
	}
}

// initDoc seeds our view of the room's shared document right after subscribe,
// over the still-synchronous socket (the read loop has not started). It reads
// shared_editor_room_info; the exit then lays down the two-slot separator if
// the room is still the bare template, so both slots exist before either side
// writes data and the client never has to transform the template itself.
func (w *cupsWS) initDoc(conn *websocket.Conn) error {
	a := w.auth()
	if !w.takeTurn() {
		return errStopped
	}
	id := w.nextID()
	if err := w.writeJSON(map[string]interface{}{
		"id": id, "rpc": map[string]interface{}{
			"method": "shared_editor_room_info",
			"data":   map[string]interface{}{"room": a.roomUUID},
		},
	}); err != nil {
		return err
	}
	d, err := w.readRPCData(conn, id)
	if err != nil {
		return fmt.Errorf("room_info: %w", err)
	}
	code, ver := docCodeVer(d)
	w.docMu.Lock()
	w.rawDoc, w.rawVer = code, ver
	w.lastPeerVer = ver // whatever is in the peer slot now is not new data
	if strings.Contains(code, docSep) {
		w.sawSep = true
		if m, ok := w.mySlotOf(code); ok {
			w.myVal = m
		}
	}
	needSep := w.writesSlotA && !w.sawSep
	w.docMu.Unlock()

	if !needSep {
		return nil
	}
	// Exit only: establish the separator (both slots empty) so the client has
	// an anchor. setMySlot on a doc with no separator lays one down.
	w.docMu.Lock()
	neu := w.setMySlot(w.rawDoc, "")
	diff := w.dmp.PatchToText(w.dmp.PatchMake(w.rawDoc, neu))
	w.sawSep = true
	w.docMu.Unlock()
	if !w.takeTurn() {
		return errStopped
	}
	id = w.nextID()
	if err := w.writeJSON(map[string]interface{}{
		"id": id, "rpc": map[string]interface{}{
			"method": "shared_editor_change_code",
			"data":   map[string]interface{}{"diff": diff, "room": a.roomUUID, "user": a.userUUID},
		},
	}); err != nil {
		return err
	}
	d, err = w.readRPCData(conn, id)
	if err != nil {
		return fmt.Errorf("init separator: %w", err)
	}
	code, ver = docCodeVer(d)
	w.docMu.Lock()
	w.rawDoc, w.rawVer = code, ver
	if ver != 0 {
		// Our own write: its code_update echo must be skipped, and it is not
		// new peer data, so hold the peer-version watermark at it too.
		w.myVers[ver] = true
		if ver > w.lastPeerVer {
			w.lastPeerVer = ver
		}
	}
	if m, ok := w.mySlotOf(code); ok {
		w.myVal = m
	}
	w.docMu.Unlock()
	return nil
}

// takeTurn waits for the address's budget to let one more request go (see
// CupsonlineConfig.AddrRate); false if the transport stopped first.
func (w *cupsWS) takeTurn() bool {
	d := w.gate.Reserve(time.Now())
	return d <= 0 || sleepCtx(w.ctx, d)
}

// readRPCData reads from the socket until the reply to command id arrives and
// returns its rpc.data, answering any server ping in the meantime. It is used
// only during setup, before the asynchronous read loop starts.
func (w *cupsWS) readRPCData(conn *websocket.Conn, id int64) (map[string]interface{}, error) {
	deadline := time.Now().Add(w.config.WSHandshakeTimeout)
	for {
		conn.SetReadDeadline(deadline)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return nil, err
		}
		for _, line := range splitFrame(raw) {
			if isPing(line) {
				_ = w.writeRaw([]byte("{}"))
				continue
			}
			var o map[string]interface{}
			if json.Unmarshal(line, &o) != nil {
				continue
			}
			idf, ok := o["id"].(float64)
			if !ok || int64(idf) != id {
				continue // a push arriving early; ignore until the read loop runs
			}
			if e, bad := o["error"]; bad {
				if isRateLimited(e) {
					return nil, fmt.Errorf("%w: %v", errLimited, e)
				}
				return nil, fmt.Errorf("%w: %v", errRefused, e)
			}
			rpc, _ := o["rpc"].(map[string]interface{})
			d, _ := rpc["data"].(map[string]interface{})
			return d, nil
		}
	}
}

func (w *cupsWS) keepAliveLoop(stop chan struct{}) {
	t := time.NewTicker(w.config.KeepAliveInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-w.ctx.Done():
			return
		case <-t.C:
			w.gate.Reserve(time.Now()) // it counts, though it does not wait
			_ = w.writeJSON(map[string]interface{}{
				"rpc": map[string]interface{}{
					"method": "shared_editor_ping",
					"data":   map[string]interface{}{"room": w.auth().roomUUID, "user": w.auth().userUUID},
				},
				"id": w.nextID(),
			})
		}
	}
}

func (w *cupsWS) sendLoop() {
	if src := w.pull.Load(); src != nil {
		w.pullLoop(*src)
		return
	}
	batch := make([][]byte, 0, w.config.BatchMaxPackets)
	totalBytes := 0
	timer := time.NewTimer(w.config.BatchTimeout)
	timer.Stop()
	defer timer.Stop()

	flush := func() {
		timer.Stop()
		if len(batch) == 0 {
			return
		}
		if !w.connected.Load() {
			// The channel went down with this batch still here. New traffic
			// has already moved to a room that's up, and by the time this one
			// is back the batch is stale, so it's dropped rather than
			// delivered late and out of order.
			w.stats.dropped.Add(uint64(len(batch)))
		} else if err := w.sendBatch(batch); err != nil {
			w.stats.dropped.Add(uint64(len(batch)))
			utils.Debugf("[CUPS] batch send (%s): %v", w.roomUUID, err)
		}
		clear(batch)
		batch = batch[:0]
		totalBytes = 0
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case pkt := <-w.sendQueue:
			// Flush before a packet that would overflow the batch, not after
			// it: otherwise a batch ends up a whole packet over the limit.
			if len(batch) > 0 && totalBytes+2+len(pkt) > w.config.BatchMaxBytes {
				flush()
			}
			batch = append(batch, pkt)
			totalBytes += 2 + len(pkt)
			if len(batch) >= w.config.BatchMaxPackets || totalBytes >= w.config.BatchMaxBytes {
				flush()
			} else if len(batch) == 1 {
				timer.Reset(w.config.BatchTimeout)
			}
		case <-timer.C:
			flush()
		}
	}
}

func (w *cupsWS) sendBatch(batch [][]byte) error {
	var buf bytes.Buffer
	var hdr [2]byte
	totalRaw := 0
	for _, p := range batch {
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf.Write(hdr[:])
		buf.Write(p)
		totalRaw += len(p)
	}
	blob := buf.Bytes()

	// One message can only carry so much before the server drops it, so a
	// batch is cut into chunks and each goes as its own message. The far side
	// stitches them back together in order.
	for off := 0; off < len(blob); off += w.config.MaxMessageData {
		end := min(off+w.config.MaxMessageData, len(blob))
		if err := w.pace(); err != nil {
			return err
		}
		if err := w.sendChunk(blob[off:end]); err != nil {
			return err
		}
	}
	w.stats.packetsSent.Add(uint64(len(batch)))
	w.stats.bytesSent.Add(uint64(totalRaw))
	w.stats.batchesSent.Add(1)
	return nil
}

// cupsNow is the receive clock; tests move it.
var cupsNow = time.Now

// pullLoop is sendLoop for a stripe lane. Right before each message may leave
// (SendInterval after the last one) it takes from the stripe as many pieces
// as fit in one message, so what the room cannot carry yet waits in the
// stripe's queue, where CoDel sees it, and a piece's send time is when it
// really leaves - the stripe's loss detection and round trip go by it.
//
// Every message carries whole pieces only ([len u16][piece]...): the server
// may turn a message down or lose it when a room sends near its limit, and a
// piece cut across two messages would then throw the far side's reading of
// the rest of the stream out of step. This way a lost message costs exactly
// its pieces, which the stripe resends. A piece is at most one message
// (stripePieceBytes), so the one that does not fit opens the next message.
//
// The address's budget allows so many messages a second, whatever is in them,
// so a message is filled when its turn comes, with all that has come by then.
// One room at a time waits for a turn, holding a single piece; filled before
// the wait, as they were, the messages of all the rooms went out half empty,
// each ~0.4 s old, and what came meanwhile needed messages of its own.
func (w *cupsWS) pullLoop(src func(max int) [][]byte) {
	var hdr [2]byte
	var next []byte // a pulled piece that did not fit the last message
	buf := make([]byte, 0, w.config.MaxMessageData)
	idle := time.NewTimer(time.Hour)
	defer idle.Stop()
	add := func(p []byte) bool {
		if len(buf)+2+len(p) > w.config.MaxMessageData {
			return false
		}
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf = append(buf, hdr[:]...)
		buf = append(buf, p...)
		w.stats.packetsSent.Add(1)
		w.stats.bytesSent.Add(uint64(len(p)))
		return true
	}
	// fill adds what the stripe has for this room: one pull of it, or all that fits.
	fill := func(once bool) {
		for next == nil {
			pieces := src(1)
			if len(pieces) == 0 {
				return
			}
			for _, p := range pieces {
				if next != nil || !add(p) {
					next = p
				}
			}
			if once {
				return
			}
		}
	}
	for w.ctx.Err() == nil {
		if !w.connected.Load() {
			if !sleepCtx(w.ctx, 50*time.Millisecond) {
				return
			}
			continue
		}
		// Ack gate: wait while this room already has its window of RPCs
		// unanswered, so a slow room (or uplink) holds the data in the
		// stripe's queue instead of flooding the server with messages it
		// drops from the relay. A reply (or the stripe) sends to wake.
		for w.window > 0 && w.inflight.Load() >= int64(w.window) && w.connected.Load() {
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
		}
		if !w.connected.Load() {
			continue
		}
		if d := w.config.SendInterval - time.Since(w.lastSend); d > 0 {
			if !sleepCtx(w.ctx, d) {
				return
			}
		}
		w.turns.Lock()
		if !w.connected.Load() {
			w.turns.Unlock()
			continue
		}
		buf = buf[:0]
		if next != nil && add(next) {
			next = nil
		}
		if len(buf) == 0 {
			fill(true)
		}
		if len(buf) > 0 {
			// The address's budget, kept ahead of time by every room of the host
			// (see CupsonlineConfig.AddrRate), and after a 429 anyway the brake.
			if !w.takeTurn() || (w.brake != nil && !w.brake.Wait(w.ctx)) {
				w.turns.Unlock()
				return
			}
			fill(false)
		}
		w.turns.Unlock()
		if len(buf) == 0 {
			if next != nil {
				// Bigger than a message: the stripe never cuts one so big.
				w.stats.dropped.Add(1)
				next = nil
				continue
			}
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
			continue
		}
		w.lastSend = time.Now()
		id := w.nextID()
		w.dataIDs.Store(id, struct{}{})
		w.inflight.Add(1)
		if err := w.sendChunkID(buf, id); err != nil {
			w.dataIDs.Delete(id)
			w.inflight.Add(-1)
			w.stats.dropped.Add(1)
			utils.Debugf("[CUPS] lane send (%s): %v", w.roomUUID, err)
			continue
		}
		w.stats.batchesSent.Add(1)
	}
}

// laneSendBuffer caps the kernel's send buffer on a stripe lane's socket, to
// about two messages (a full one is ~25 KB of cursor JSON). The server takes
// a room's messages only so fast; with the default buffer hundreds of KB sat
// in the socket, the stripe saw round trips of seconds, resent on timeout
// what was only queued, and the resends queued too. Small, the write blocks
// instead, the lane's clock slows to what the server takes, and the backlog
// stays in the stripe's queue where CoDel manages it.
const laneSendBuffer = 64 << 10

// dialLane is dial with laneSendBuffer on the socket.
func dialLane(dial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetWriteBuffer(laneSendBuffer)
		}
		return c, nil
	}
}

// lanePollIdle is how long an idle stripe lane sleeps before it asks the
// stripe again without being woken (acks and resends wake it too).
const lanePollIdle = 50 * time.Millisecond

// pace waits out the rest of SendInterval since the last message, so the
// channel never floods the server. Returns errStopped if the transport is
// stopped while waiting.
func (w *cupsWS) pace() error {
	if w.config.SendInterval <= 0 {
		return nil
	}
	if d := w.config.SendInterval - time.Since(w.lastSend); d > 0 {
		if !sleepCtx(w.ctx, d) {
			return errStopped
		}
	}
	w.lastSend = time.Now()
	return nil
}

// sendChunk sends one message: a 2-byte length of the chunk, then the chunk,
// base64-encoded into our slot of the room's shared document. The length lets
// the peer frame the byte stream back when a batch was cut across messages.
func (w *cupsWS) sendChunk(chunk []byte) error {
	return w.sendChunkID(chunk, w.nextID())
}

// sendChunkID is sendChunk with the command id chosen by the caller, so the
// striped puller can track the id it just put in flight. It writes our slot
// of the shared document with a diff-match-patch patch sent as
// shared_editor_change_code; the patch replaces only our slot, so the peer's
// slot (and whatever it is writing there) is left untouched.
func (w *cupsWS) sendChunkID(chunk []byte, id int64) error {
	payload := make([]byte, 2+len(chunk))
	binary.BigEndian.PutUint16(payload[:2], uint16(len(chunk)))
	copy(payload[2:], chunk)
	val := base64.StdEncoding.EncodeToString(payload)

	diff := w.nextPatch(val)

	a := w.auth()
	return w.writeJSON(map[string]interface{}{
		"rpc": map[string]interface{}{
			"method": "shared_editor_change_code",
			"data": map[string]interface{}{
				"diff": diff,
				"room": a.roomUUID,
				"user": a.userUUID,
			},
		},
		"id": id,
	})
}

// nextPatch is the patch that puts val into our slot, taken for written from
// here on. It goes from the slot's last value (myVal) to the new one, positioned
// in the last document the server showed us (rawDoc) so the peer's slot gives
// the patch its true place and the server finds it even when that slot is large.
// On the first write rawDoc is still the bare template and slotPatch lays the
// separator down.
//
// A batch sends several patches before any reply, so there myVal is what we last
// sent and the patches chain. A stripe lane has one write in flight at a time,
// and by the next one the newest document says what the slot holds: not a write
// that was refused (429), nor one the peer's, crossing with it, has undone. The
// patch from such a value is not found, and the write after it was lost too.
func (w *cupsWS) nextPatch(val string) string {
	w.docMu.Lock()
	defer w.docMu.Unlock()
	if m, ok := w.mySlotOf(w.rawDoc); ok && w.framed {
		w.myVal = m
	}
	diff := w.slotPatch(w.rawDoc, w.myVal, val)
	w.sawSep = true
	w.myVal = val
	return diff
}

// bytesPerNumber is how many bytes ride in one row/column integer. cups.online
// keeps a cursor integer exact up to 2^53-1; 6 bytes (48 bits) stays well
// inside that and is byte-aligned.
const bytesPerNumber = 6

// cursorsFromBytes packs a blob into {row, column} integer pairs. The data
// rides in the numbers because cups.online rejects a non-numeric column but
// relays a cursor array of integers verbatim and in order. Trailing padding is
// zero, which the length-prefixed framing on the far side reads as "no more
// packets" and stops.
func cursorsFromBytes(blob []byte) []map[string]interface{} {
	nums := packNumbers(blob)
	cursors := make([]map[string]interface{}, 0, (len(nums)+1)/2)
	for i := 0; i < len(nums); i += 2 {
		c := map[string]interface{}{"row": nums[i], "column": uint64(0)}
		if i+1 < len(nums) {
			c["column"] = nums[i+1]
		}
		cursors = append(cursors, c)
	}
	return cursors
}

// packNumbers cuts a blob into big-endian bytesPerNumber-byte integers, the
// last one zero-padded.
func packNumbers(blob []byte) []uint64 {
	n := (len(blob) + bytesPerNumber - 1) / bytesPerNumber
	out := make([]uint64, n)
	for i := range out {
		var v uint64
		for j := 0; j < bytesPerNumber; j++ {
			v <<= 8
			if idx := i*bytesPerNumber + j; idx < len(blob) {
				v |= uint64(blob[idx])
			}
		}
		out[i] = v
	}
	return out
}

// bytesFromNumbers reverses packNumbers.
func bytesFromNumbers(nums []uint64) []byte {
	out := make([]byte, 0, len(nums)*bytesPerNumber)
	for _, v := range nums {
		var b [bytesPerNumber]byte
		for j := bytesPerNumber - 1; j >= 0; j-- {
			b[j] = byte(v)
			v >>= 8
		}
		out = append(out, b[:]...)
	}
	return out
}

// asCursorInt reads a JSON number back as an integer. Values stay under 2^48,
// which float64 (how encoding/json hands back a number) holds exactly.
func asCursorInt(v interface{}) (uint64, bool) {
	f, ok := v.(float64)
	if !ok || f < 0 {
		return 0, false
	}
	return uint64(f), true
}

func (w *cupsWS) handleMessage(raw []byte) {
	for _, line := range splitFrame(raw) {
		w.handleReply(line)
	}
}

// handleReply handles one message: a server ping, or a push that may carry
// a batch from the peer.
func (w *cupsWS) handleReply(raw []byte) {
	if isPing(raw) {
		_ = w.writeRaw([]byte("{}"))
		return
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return
	}
	// A reply to one of our cursor RPCs (ok or error) frees a slot in the
	// ack gate and wakes the puller. Keepalive and handshake replies carry
	// ids too but are not in dataIDs, so they're left alone.
	ours := false // a reply to one of our data messages
	if idf, ok := obj["id"].(float64); ok {
		if _, had := w.dataIDs.LoadAndDelete(int64(idf)); had {
			ours = true
		}
	}
	e, refused := obj["error"]
	if ours && !refused {
		// Our change_code applied: its reply carries the whole resulting
		// document. Take it in (pin our slot, record the version) before the
		// puller is woken, so the next patch builds on what the server holds.
		if rpc, _ := obj["rpc"].(map[string]interface{}); rpc != nil {
			if d, _ := rpc["data"].(map[string]interface{}); d != nil {
				code, ver := docCodeVer(d)
				w.absorbMine(code, ver)
			}
		}
	}
	if ours {
		// Free the ack-gate slot and wake the puller for the next patch.
		if w.inflight.Add(-1) < 0 {
			w.inflight.Store(0)
		}
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	if ours && w.refusedAt != nil {
		if refused && isRateLimited(e) {
			w.refusedAt.Store(time.Now().UnixNano())
		} else if !refused {
			w.takenAt.Store(time.Now().UnixNano())
		}
	}
	if refused {
		if w.brake != nil && isRateLimited(e) {
			if rate, cut := w.brake.Hit(time.Now()); cut && utils.Throttled("cups.brake", time.Minute) {
				utils.Infof("[CUPS] cups.online limits this address (429): pacing every room to %.0f messages a second", rate)
			}
		}
		// A message of ours the server would not take (it never reached the
		// peer): the stripe resends its pieces; worth seeing when it happens.
		if n := w.stats.rpcErrors.Add(1); n == 1 || n%100 == 0 {
			utils.Debugf("[CUPS] room %s turned down a message (%d so far): %v", shortRoom(w.roomUUID), n, e)
		}
		return
	}
	// A shared-document update from the room: hand it to applyDoc, which pulls
	// out the peer's slot and delivers it when it changed.
	push, ok := obj["push"].(map[string]interface{})
	if !ok {
		return
	}
	pub, _ := push["pub"].(map[string]interface{})
	data, _ := pub["data"].(map[string]interface{})
	if data == nil {
		return
	}
	if t, _ := data["type"].(string); t != "code_update" {
		return
	}
	payload, _ := data["payload"].(map[string]interface{})
	if payload == nil {
		return
	}
	code, ver := docCodeVer(payload)
	w.applyDoc(code, ver)
}

// docCodeVer reads the code and version a change_code reply or a code_update
// push carries.
func docCodeVer(m map[string]interface{}) (string, int64) {
	code, _ := m["code"].(string)
	ver := int64(0)
	if f, ok := m["version"].(float64); ok {
		ver = int64(f)
	}
	return code, ver
}

// deliverStream frames the peer's decoded bytes back into packets and hands
// them on. A batch cut across messages (sendBatch) arrives as several slot
// values in a row, so a tail that does not complete a packet is held for the
// next one. One peer writes this room's other slot, so one running buffer
// suffices; it is touched only by the read goroutine and reset on reconnect.
func (w *cupsWS) deliverStream(decoded []byte) {
	// The first two bytes say how many real bytes follow.
	if len(decoded) < 2 {
		return
	}
	dataLen := int(binary.BigEndian.Uint16(decoded[:2]))
	if 2+dataLen > len(decoded) {
		return
	}
	chunk := decoded[2 : 2+dataLen]
	if w.framed {
		w.readWhole(chunk)
		return
	}

	const sender = "peer"
	if w.recvBufs == nil {
		w.recvBufs = make(map[string][]byte)
		w.recvSince = make(map[string]time.Time)
	}
	now := cupsNow()
	pending := len(w.recvBufs[sender]) > 0
	if pending && w.config.StreamResyncAfter > 0 && now.Sub(w.recvSince[sender]) > w.config.StreamResyncAfter {
		utils.Debugf("[CUPS] recv %s: %d bytes of a packet never completed, starting the stream afresh", w.roomUUID, len(w.recvBufs[sender]))
		delete(w.recvBufs, sender)
		pending = false
	}
	buf := append(w.recvBufs[sender], chunk...)
	adv, count, total := 0, 0, 0
	for len(buf)-adv >= 2 {
		ln := int(binary.BigEndian.Uint16(buf[adv : adv+2]))
		if ln == 0 {
			// Not a real length - the stream is out of sync; drop it.
			adv = len(buf)
			break
		}
		if len(buf)-adv < 2+ln {
			break // rest of this packet hasn't arrived yet
		}
		pkt := buf[adv+2 : adv+2+ln]
		if w.onData != nil {
			w.onData(pkt)
		}
		adv += 2 + ln
		count++
		total += ln
	}
	// Keep only the unconsumed tail. onData ran already, so moving the bytes
	// now can't disturb a packet still in flight.
	rest := append(buf[:0], buf[adv:]...)
	switch {
	case len(rest) == 0:
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	case len(rest) > w.config.MaxPayloadBytes+w.config.MaxMessageData:
		// A stream that never yields a packet must not grow without bound.
		utils.Debugf("[CUPS] recv stream out of sync (%s), resetting", w.roomUUID)
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	default:
		w.recvBufs[sender] = rest
		// A new part of a packet starts its clock; the rest of the same one keeps it.
		if !pending || count > 0 {
			w.recvSince[sender] = now
		}
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

// readWhole hands on the packets of one message on the striped wire, where a
// message holds whole packets only (pullLoop).
func (w *cupsWS) readWhole(chunk []byte) {
	count, total := 0, 0
	for len(chunk) >= 2 {
		ln := int(binary.BigEndian.Uint16(chunk))
		if ln == 0 || 2+ln > len(chunk) {
			break
		}
		if w.onData != nil {
			w.onData(chunk[2 : 2+ln])
		}
		chunk = chunk[2+ln:]
		count++
		total += ln
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

func (w *cupsWS) Send(data []byte) error {
	select {
	case w.sendQueue <- data:
		return nil
	case <-w.ctx.Done():
		return errStopped
	}
}

// ---- Transport ----

type CupsonlineTransport struct {
	*transport.BaseTransport

	// turns lets one room at a time wait for the address's budget (see pullLoop).
	turns sync.Mutex
	// brake paces every room's messages once cups.online refuses one.
	brake     *transport.RateBrake
	brakeOnce sync.Once
	// gate keeps the address's budget ahead of time (see addressGate).
	gate     *transport.AddressGate
	gateOnce sync.Once
	// refusedAt and takenAt are when cups.online last refused one of our
	// messages for the address's limit and last took one (UnixNano), for
	// SendBlocked.
	refusedAt atomic.Int64
	takenAt   atomic.Int64
	limitTold atomic.Int64 // see cupsWS.limitTold

	limit     *transport.AddressPause // see addressPause
	limitOnce sync.Once
	enter     *transport.AddressGate // see enterGate
	enterOnce sync.Once
	firstRoom int // which of the saved rooms an exit tries first, see joinFirst

	baseURL string
	// roomIDs are the rooms to join, from --url. Empty on an exit node
	// means "create new ones"; a client can't start without them.
	roomIDs   []string
	config    CupsonlineConfig
	isClient  bool
	clientErr error
	// striped: the rooms are the lanes of a stripe (the list says so, or an
	// exit creates new rooms); otherwise frames go round-robin, the old wire.
	striped bool
	stripe  atomic.Pointer[transport.StripedTransport]

	// roomList is the packed list of the rooms this transport keeps
	// channels to, as clients need it in --url; "" until Start got them.
	roomsMu    sync.Mutex
	roomList   string
	onRoomList func(packed string)

	// ctx ends with Stop and takes every room's goroutines down with it.
	ctx    context.Context
	cancel context.CancelFunc

	wss []*cupsWS
	// rr round-robins outbound frames across the connected rooms; see Send.
	rr atomic.Uint32

	statsStart time.Time
}

// IsClient reports whether the transport joins an exit's rooms rather than
// creating its own.
func (t *CupsonlineTransport) IsClient() bool { return t.isClient }

func NewCupsonlineTransport(rawURL string, cfg transport.TransportConfig, isClient bool) *CupsonlineTransport {
	ctx, cancel := context.WithCancel(context.Background())
	t := &CupsonlineTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		config:        DefaultCupsonlineConfig(),
		isClient:      isClient,
		ctx:           ctx,
		cancel:        cancel,
		statsStart:    time.Now(),
	}

	t.config.Network = cfg.Network
	t.baseURL = baseRoomURL
	// Measuring knobs: CUPS_SEND_MS (SendInterval), CUPS_MSG_BYTES
	// (MaxMessageData, at most 12288: the stripe's pieces are cut for it).
	if ms := envInt("CUPS_SEND_MS"); ms > 0 {
		t.config.SendInterval = time.Duration(ms) * time.Millisecond
	}
	if n := envInt("CUPS_MSG_BYTES"); n >= 2048 && n <= 12288 {
		t.config.MaxMessageData = n
	}
	// CUPS_WINDOW overrides the ack gate's depth (0 turns it off).
	if s := os.Getenv("CUPS_WINDOW"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n >= 0 {
			t.config.SendWindow = n
		}
	}
	if s := os.Getenv("CUPS_ADDR_RATE"); s != "" {
		if r, err := strconv.ParseFloat(s, 64); err == nil && r >= 0 {
			t.config.AddrRate = r
		}
	}
	if n := envInt("CUPS_ADDR_BURST"); n > 0 {
		t.config.AddrBurst = n
	}
	if s := os.Getenv("CUPS_ENTER_RATE"); s != "" {
		if r, err := strconv.ParseFloat(s, 64); err == nil && r >= 0 {
			t.config.EnterRate = r
		}
	}
	// CUPS_ROOMS sets how many rooms a fresh exit creates (= stripe lanes).
	// Each room relays ~130-200 KB/s, so throughput scales with rooms; the
	// client follows whatever list the exit prints.
	if n := envInt("CUPS_ROOMS"); n > 0 && n <= transport.MaxLanes() {
		t.config.NumRooms = n
	}
	// Both roles accept a room list: the client always needs one, and an
	// exit node given one re-joins those rooms instead of creating new
	// ones, so a restart doesn't hand the phone a new string every time.
	t.roomIDs, t.striped = parseRooms(rawURL)
	if len(t.roomIDs) == 0 && !isClient {
		t.striped = stripeNewRooms()
	}
	if isClient && len(t.roomIDs) == 0 {
		t.clientErr = fmt.Errorf("client mode: --url must contain base64 room list")
	}
	return t
}

// roomSlot is one room the transport will keep a channel to.
type roomSlot struct {
	id   string
	auth *cupsAuth // nil if it couldn't be entered yet
	err  error     // why it couldn't
}

func (t *CupsonlineTransport) Start() error {
	if t.clientErr != nil {
		return t.clientErr
	}
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}

	slots, err := t.enterRooms()
	if err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return errStopped
	}

	joinedAt := time.Now()
	wss := make([]*cupsWS, len(slots))
	for i, s := range slots {
		ws := &cupsWS{
			idx:         i,
			roomUUID:    s.id,
			joinedAt:    joinedAt,
			goneDelay:   t.config.RoomGoneRetryMin,
			onRoomState: t.reportRooms,
			config:      t.config,
			ctx:         t.ctx,
			sendQueue:   make(chan []byte, t.config.SendQueueSize),
			wake:        make(chan struct{}, 1),
			// The change_code protocol serializes one patch per room: each patch
			// is built on the document the previous one produced, so only one may
			// be in flight (the real web client does the same). Rooms give the
			// parallelism instead.
			window:      1,
			framed:      t.striped,
			writesSlotA: !t.isClient,
			dmp:         diffmatchpatch.New(),
			myVers:      map[int64]bool{},
			brake:       t.roomBrake(),
			gate:        t.addressGate(),
			refusedAt:   &t.refusedAt,
			takenAt:     &t.takenAt,
			limit:       t.addressPause(),
			limitTold:   &t.limitTold,
			enter:       t.enterGate(),
			turns:       &t.turns,
			stats:       &channelStats{idx: i, roomUUID: s.id},
		}
		// Command ids 1 and 2 are connect and subscribe.
		ws.rpcID.Store(2)
		if s.auth != nil {
			ws.authPtr.Store(s.auth)
			ws.session = s.auth.httpClient
		}
		// Already reported by enterRooms; run() only probes it now and then.
		ws.dead.Store(errors.Is(s.err, errRoomGone))
		ws.onData = t.CallReceive
		wss[i] = ws
	}
	t.wss = wss
	if t.striped {
		// Wires every room in as a lane (sets each one's pull) before the
		// send loops start, so they come up pulling.
		if err := t.startStripe(); err != nil {
			return err
		}
	}
	for _, ws := range wss {
		go ws.run()
		go ws.sendLoop()
	}

	utils.Debugf("[CUPS] transport started: %d channels, striped=%v", len(t.wss), t.striped)
	t.SetConnected(true)

	go t.statsLoop()
	return nil
}

// enterRooms joins the rooms from --url, or, on an exit node without them,
// creates new ones and prints the string for the client.
func (t *CupsonlineTransport) enterRooms() ([]roomSlot, error) {
	limit := t.addressPause()
	if until := limit.Until(); !until.IsZero() {
		// A start that fails is tried again every few seconds, which must not
		// mean a request each time.
		tellLimit(&t.limitTold, until)
		return nil, fmt.Errorf("%w: quiet for another %s", errLimited, time.Until(until).Round(time.Second))
	}
	if !limit.Wait(t.ctx) {
		return nil, errStopped
	}
	if len(t.roomIDs) > 0 {
		enter := t.joinFirst
		if t.isClient {
			enter = t.joinListed
		}
		slots := enter()
		joined, allGone, limited := 0, true, false
		for _, s := range slots {
			if s.auth != nil {
				joined++
			} else if !errors.Is(s.err, errRoomGone) {
				allGone = false
			}
			limited = limited || errors.Is(s.err, errLimited)
		}
		if t.ctx.Err() != nil {
			return nil, errStopped
		}
		if joined == 0 && limited {
			tellLimit(&t.limitTold, limit.Refused(time.Now()))
			return nil, fmt.Errorf("no rooms joined: %w", errLimited)
		}
		if t.isClient {
			utils.Infof("[CUPS] Cups: зашли в %d из %d комнат", joined, len(slots))
		} else if joined > 0 {
			utils.Infof("[CUPS] Cups: сайт пускает, комнаты подключаются по очереди (всего %d)", len(slots))
		}
		// The rooms that failed get a channel all the same and keep being
		// retried. Dropping them left the peer's traffic in those rooms with
		// nobody listening.
		if joined > 0 {
			t.setRoomList(t.roomIDs)
			return slots, nil
		}
		switch {
		case t.isClient && allGone:
			utils.Infof("[ERROR] Cups: все комнаты закрыты - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
			return nil, fmt.Errorf("no rooms joined: all rooms are gone")
		case t.isClient:
			utils.Infof("[ERROR] Cups: ни одна комната не отвечает - проверьте сеть")
			return nil, fmt.Errorf("no rooms joined")
		case !allGone:
			// New rooms because of a network hiccup would cost the phone its
			// string for nothing. Fail, and let the restart try again.
			utils.Infof("[ERROR] Cups: сохранённые комнаты не отвечают - новые не создаю, чтобы строка на телефоне осталась прежней")
			return nil, fmt.Errorf("saved rooms unreachable")
		}
		utils.Infof("[ERROR] Cups: сохранённые комнаты закрыты, создаю новые - строку на телефоне нужно будет заменить")
	}

	auths, err := createRooms(t.ctx, t.baseURL, t.config.NumRooms, t.config.RoomCreatePause)
	if errors.Is(err, errLimited) {
		tellLimit(&t.limitTold, limit.Refused(time.Now()))
	}
	if err != nil {
		return nil, fmt.Errorf("create rooms: %w", err)
	}
	slots := make([]roomSlot, len(auths))
	ids := make([]string, len(auths))
	for i, a := range auths {
		slots[i] = roomSlot{id: a.roomUUID, auth: a}
		ids[i] = a.roomUUID
	}
	fmt.Printf("\n=== COPY THIS TO CLIENT ===\n")
	fmt.Printf("%s\n", transport.PackRooms(ids, t.striped))
	fmt.Printf("===========================\n")
	fmt.Printf("Save it and pass it back as --url to reuse these rooms after a restart.\n\n")
	t.setRoomList(ids)
	return slots, nil
}

// RoomList is the packed list of the rooms this transport keeps channels
// to, the --url a client needs: the rooms an exit created, or re-joined from
// its own --url. "" until Start has entered or created them.
func (t *CupsonlineTransport) RoomList() string {
	t.roomsMu.Lock()
	defer t.roomsMu.Unlock()
	return t.roomList
}

// OnRoomList calls f with the new list whenever RoomList changes, e.g. when
// a start that failed is retried and creates the rooms after all.
func (t *CupsonlineTransport) OnRoomList(f func(packed string)) {
	t.roomsMu.Lock()
	t.onRoomList = f
	t.roomsMu.Unlock()
}

func (t *CupsonlineTransport) setRoomList(ids []string) {
	packed := transport.PackRooms(ids, t.striped)
	t.roomsMu.Lock()
	changed := packed != t.roomList
	t.roomList = packed
	f := t.onRoomList
	t.roomsMu.Unlock()
	if changed && f != nil {
		f(packed)
	}
}

// joinListed enters all the listed rooms at once rather than one by one, for a
// client: on a phone each join is two round trips, and Start blocks the app
// until they're done.
func (t *CupsonlineTransport) joinListed() []roomSlot {
	slots := t.listedSlots()
	var wg sync.WaitGroup
	for i := range slots {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.joinSlot(&slots[i])
		}()
	}
	wg.Wait()
	return slots
}

// joinFirst enters one of the saved rooms, for an exit, and leaves the others
// to their own loops, which take turns with the rooms of the host's other
// channels (see CupsonlineConfig.EnterRate). Its answer stands for all of them:
// a site that refuses the address, or does not answer, is asked once a start
// rather than once a room. Only past a closed room it goes on to the next. The
// start after a failed one begins with another, in case that room is at fault.
func (t *CupsonlineTransport) joinFirst() []roomSlot {
	slots := t.listedSlots()
	for range slots {
		s := &slots[t.firstRoom%len(slots)]
		t.enterGate().Reserve(time.Now()) // it counts, though it does not wait: a start holds up the other carriers
		if t.joinSlot(s); s.err == nil {
			break
		}
		t.firstRoom++
		if !errors.Is(s.err, errRoomGone) {
			break
		}
	}
	return slots
}

func (t *CupsonlineTransport) listedSlots() []roomSlot {
	slots := make([]roomSlot, len(t.roomIDs))
	for i, id := range t.roomIDs {
		slots[i].id = id
	}
	return slots
}

func (t *CupsonlineTransport) joinSlot(s *roomSlot) {
	if s.auth, s.err = joinRoom(t.ctx, s.id, nil); s.err != nil && t.ctx.Err() == nil {
		utils.Infof("[ERROR] Cups: не удалось зайти в комнату %s: %v", shortRoom(s.id), s.err)
	}
}

// Stop can come at any time, even before Start is done, and more than once.
func (t *CupsonlineTransport) Stop() error {
	t.cancel()
	t.SetConnected(false)
	if st := t.stripe.Load(); st != nil {
		_ = st.Stop()
	}
	return t.BaseTransport.Stop()
}

// Send spreads frames across all the connected rooms, round-robin, so the
// four channels carry the load together instead of one. It can't keep a flow
// in one room - what arrives here is already a codec frame mixing many flows,
// with no IP header to hash - so frames from different rooms can arrive out of
// order; a whole frame always stays within one room (reassembly is per-room),
// and TCP above puts the rest back in order. A frame is never split across
// rooms.
func (t *CupsonlineTransport) Send(data []byte) error {
	if len(data) > t.config.MaxPayloadBytes {
		return fmt.Errorf("cups: посылка %d байт больше предела %d", len(data), t.config.MaxPayloadBytes)
	}
	if st := t.stripe.Load(); st != nil {
		return st.Send(data)
	}
	ws := t.pickRoom()
	if ws == nil {
		return errNoRoom
	}
	return ws.Send(data)
}

// pickRoom returns the next connected room in round-robin order, or nil when
// none is up.
func (t *CupsonlineTransport) pickRoom() *cupsWS {
	n := len(t.wss)
	if n == 0 {
		return nil
	}
	start := int(t.rr.Add(1))
	for i := 0; i < n; i++ {
		ws := t.wss[(start+i)%n]
		if ws.connected.Load() {
			return ws
		}
	}
	return nil
}

func (t *CupsonlineTransport) Receive(callback func([]byte)) {
	t.BaseTransport.Receive(callback)
}

// IsConnected is true while at least one room's channel is up, so the app
// stops claiming "connected" once every room has gone away.
func (t *CupsonlineTransport) IsConnected() bool {
	if !t.BaseTransport.IsConnected() {
		return false
	}
	for _, ws := range t.wss {
		if ws.connected.Load() {
			return true
		}
	}
	return false
}

// reportRooms logs how many rooms are still alive whenever one of them
// closes or comes back.
func (t *CupsonlineTransport) reportRooms() {
	alive := 0
	for _, ws := range t.wss {
		if !ws.dead.Load() {
			alive++
		}
	}
	utils.Infof("[CUPS] Cups: живых комнат %d/%d", alive, len(t.wss))
	if alive == 0 {
		utils.Infof("[ERROR] Cups: все комнаты недоступны - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
	}
}

func (t *CupsonlineTransport) Stats() transport.TransportStats {
	var sent, recv, bytesSent, bytesRecv, reconnects uint64
	for _, ws := range t.wss {
		sent += ws.stats.packetsSent.Load()
		recv += ws.stats.packetsRecv.Load()
		bytesSent += ws.stats.bytesSent.Load()
		bytesRecv += ws.stats.bytesRecv.Load()
		reconnects += ws.stats.reconnects.Load()
	}
	base := t.BaseTransport.Stats()
	return transport.TransportStats{
		BytesSent:     bytesSent,
		BytesReceived: bytesRecv,
		PacketsSent:   sent,
		PacketsRecv:   recv,
		Reconnects:    reconnects,
		Connected:     t.IsConnected(),
		Uptime:        base.Uptime,
	}
}

// statsLoop — печатает per-channel статистику каждые StatsInterval секунд.
func (t *CupsonlineTransport) statsLoop() {
	tick := time.NewTicker(t.config.StatsInterval)
	defer tick.Stop()

	lastSent := make([]uint64, len(t.wss))

	lastMsgs := make([]uint64, len(t.wss))
	lastRecv := make([]uint64, len(t.wss))
	lastBytesSent := make([]uint64, len(t.wss))
	lastBytesRecv := make([]uint64, len(t.wss))
	var lastTotalSent, lastTotalRecv, lastTotalBytesSent, lastTotalBytesRecv uint64

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
			var totalSent, totalRecv, totalBytesSent, totalBytesRecv uint64
			for i, ws := range t.wss {
				s := ws.stats.packetsSent.Load()
				r := ws.stats.packetsRecv.Load()
				bs := ws.stats.bytesSent.Load()
				br := ws.stats.bytesRecv.Load()

				dS := s - lastSent[i]
				dR := r - lastRecv[i]
				dBS := bs - lastBytesSent[i]
				dBR := br - lastBytesRecv[i]

				lastSent[i] = s
				lastRecv[i] = r
				lastBytesSent[i] = bs
				lastBytesRecv[i] = br

				totalSent += s
				totalRecv += r
				totalBytesSent += bs
				totalBytesRecv += br

				msgs := ws.stats.batchesSent.Load()
				dM := msgs - lastMsgs[i]
				lastMsgs[i] = msgs
				avgMsg := 0.0
				if dM > 0 {
					avgMsg = float64(dBS) / float64(dM)
				}
				utils.Debugf("[CH-%02d %s] msgs=%.1f/s avg=%.0fB inflight=%d  tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  drop=%d  reconn=%d  conn=%v",
					i, shortRoom(ws.roomUUID),
					float64(dM)/t.config.StatsInterval.Seconds(), avgMsg, ws.inflight.Load(),
					dS/uint64(t.config.StatsInterval.Seconds()),
					float64(dBS)/t.config.StatsInterval.Seconds()/1024,
					dR/uint64(t.config.StatsInterval.Seconds()),
					float64(dBR)/t.config.StatsInterval.Seconds()/1024,
					ws.stats.dropped.Load(),
					ws.stats.reconnects.Load(),
					ws.connected.Load(),
				)
			}
			dtS := totalSent - lastTotalSent
			dtR := totalRecv - lastTotalRecv
			dtBS := totalBytesSent - lastTotalBytesSent
			dtBR := totalBytesRecv - lastTotalBytesRecv
			lastTotalSent = totalSent
			lastTotalRecv = totalRecv
			lastTotalBytesSent = totalBytesSent
			lastTotalBytesRecv = totalBytesRecv

			utils.Debugf("[CUPS-TOTAL] tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  uptime=%v",
				dtS/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBS)/t.config.StatsInterval.Seconds()/1024,
				dtR/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBR)/t.config.StatsInterval.Seconds()/1024,
				time.Since(t.statsStart).Round(time.Second),
			)
		}
	}
}

func (t *CupsonlineTransport) RoomUUIDs() []string {
	out := make([]string, 0, len(t.wss))
	for _, ws := range t.wss {
		out = append(out, ws.roomUUID)
	}
	return out
}

// ---- helpers ----

func firstMatch(re *regexp.Regexp, s string) string {
	m := re.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

func originOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

func mustParseURL(rawURL string) *url.URL {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return u
}

// ---- CookieExchanger ----

// FetchCookies returns the cookies of the first room that has been entered,
// as name -> value. Every room keeps its own session (see cupsWS.session),
// so re-joining doesn't add a new participant; they all live on one site.
func (t *CupsonlineTransport) FetchCookies() (map[string]string, error) {
	u, err := url.Parse(baseRoomURL)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			for _, c := range a.httpClient.Jar.Cookies(u) {
				out[c.Name] = c.Value
			}
			break
		}
	}
	return out, nil
}

// ApplyCookies puts the provided values into every room's session and drops
// the connections, so they come back carrying them.
func (t *CupsonlineTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	u, _ := url.Parse(baseRoomURL)
	cookies := make([]*http.Cookie, 0, len(values))
	for k, v := range values {
		cookies = append(cookies, &http.Cookie{Name: k, Value: v, Path: "/"})
	}
	utils.Debugf("[CUPS] applied %d cookies, forcing reconnects", len(cookies))
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			a.httpClient.Jar.SetCookies(u, cookies)
		}
		if conn := ws.currentConn(); conn != nil {
			_ = conn.Close()
		}
	}
	return nil
}

// SetNumRooms sets how many rooms (avito: room pairs) an exit with no --url
// creates, before Start. A group of carriers gives each lane one.
func (t *CupsonlineTransport) SetNumRooms(n int) {
	if n > 0 {
		t.config.NumRooms = n
	}
}

// StripeOptions are the settings for a stripe over this carrier's rooms.
func StripeOptions() transport.StripeOptions { return stripeOptions }

// isRateLimited reports a cups.online refusal for sending too often:
// {"code":429,"message":"Превышено допустимое число отправок запроса."}.
func isRateLimited(e interface{}) bool {
	m, ok := e.(map[string]interface{})
	if !ok {
		return false
	}
	code, _ := m["code"].(float64)
	return code == 429
}

// roomBrake is the brake the transport's rooms share, nil with RateBrake off.
// cups.online refuses an address's messages over its budget with 429, for
// all of its rooms at once (live, 2026-11-17: after ~940 messages in ~35 s,
// then ~13-15 a second in bursts); unpaced, 38 % of the messages sent were
// retransmissions of refused ones. See transport.RateBrake.
func (t *CupsonlineTransport) roomBrake() *transport.RateBrake {
	if !t.config.RateBrake {
		return nil
	}
	t.brakeOnce.Do(func() { t.brake = &transport.RateBrake{} })
	return t.brake
}

// cupsBlockFor bounds SendBlocked after a refusal: live, cups.online refused
// all of an address's requests for ~20 s at a time.
const cupsBlockFor = 25 * time.Second

// SendBlocked implements transport.SendBlocker: cups.online has refused one of
// our messages for the address's limit and taken none since (for at most
// cupsBlockFor). The peer is still heard on the rooms meanwhile, so without
// this the session kept routing everything into refusals.
func (t *CupsonlineTransport) SendBlocked() bool {
	refused := t.refusedAt.Load()
	return refused > t.takenAt.Load() && time.Since(time.Unix(0, refused)) < cupsBlockFor
}

// addressPause is the pause the host's rooms keep once cups.online refused one
// for the address's limit, see CupsonlineConfig.LimitPauseMin. A client's is
// apart from an exit's on the same host: theirs are not equally long.
func (t *CupsonlineTransport) addressPause() *transport.AddressPause {
	t.limitOnce.Do(func() {
		c := t.config
		t.limit = &transport.AddressPause{Min: c.LimitPauseMin, Max: c.LimitPauseMax, Step: c.LimitPauseStep}
		file := "-pause"
		if t.isClient {
			t.limit.Max, file = c.LimitPauseMaxClient, "-pause-client"
		}
		if c.AddrGateFile != "" {
			t.limit.File = c.AddrGateFile + file
		}
	})
	return t.limit
}

// enterGate paces the rooms the host's exits enter, nil for a client and with
// EnterRate 0. See CupsonlineConfig.EnterRate.
func (t *CupsonlineTransport) enterGate() *transport.AddressGate {
	if t.isClient || t.config.EnterRate <= 0 {
		return nil
	}
	t.enterOnce.Do(func() {
		t.enter = &transport.AddressGate{
			Interval: time.Duration(float64(time.Second) / t.config.EnterRate),
			Burst:    max(t.config.EnterBurst, 1),
		}
		if t.config.AddrGateFile != "" {
			t.enter.File = t.config.AddrGateFile + "-enter"
		}
	})
	return t.enter
}

// addressGate is the address's budget the transport's rooms take their turns
// from, shared with the host's other cores through its file; nil with AddrRate
// 0. See CupsonlineConfig.AddrRate.
func (t *CupsonlineTransport) addressGate() *transport.AddressGate {
	if t.config.AddrRate <= 0 {
		return nil
	}
	t.gateOnce.Do(func() {
		t.gate = &transport.AddressGate{
			Interval: time.Duration(float64(time.Second) / t.config.AddrRate),
			Burst:    max(t.config.AddrBurst, 1),
			File:     t.config.AddrGateFile,
		}
	})
	return t.gate
}
