package yandex

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

// callServer is Telemost for the guests of a test: the page that lets them in, the
// signaling socket and a media server that takes their video. It has no picture to
// send back.
type callServer struct {
	media  *httptest.Server
	guests chan *guest        // everyone who has said hello
	doors  chan struct{}      // when set, a socket is let in once it is closed
	knocks chan *http.Request // sockets that wait at the doors
}

type guest struct {
	ws        *websocket.Conn
	writes    sync.Mutex
	pc        *webrtc.PeerConnection
	video     atomic.Int64 // packets of theirs that have arrived
	telemetry atomic.Int64 // reports of theirs
	gone      chan struct{}
}

// loopbackOnly keeps the calls of a test inside the computer.
func loopbackOnly() webrtc.SettingEngine {
	var s webrtc.SettingEngine
	s.SetIncludeLoopbackCandidate(true)
	s.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	s.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	s.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	return s
}

func newCallServer(t *testing.T) *callServer {
	t.Helper()
	was := telemostSettings
	telemostSettings = loopbackOnly
	s := &callServer{guests: make(chan *guest, 64), knocks: make(chan *http.Request, 1)}
	s.media = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(func() {
		s.media.CloseClientConnections()
		s.media.Close()
		telemostSettings = was
	})
	return s
}

// transport returns a guest of this call who has not come in yet.
func (s *callServer) transport() *TelemostTransport {
	tm := NewTelemostTransport("", testMeeting, false, transport.DefaultConfig())
	tm.backoff = func(int) time.Duration { return time.Millisecond }
	tm.publishKind = kindCamera
	tm.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		body, _ := json.Marshal(TelemostConnectionResponse{RoomID: "room", PeerID: "guest", Credentials: "guest",
			ClientConfiguration: map[string]interface{}{"media_server_url": "ws" + strings.TrimPrefix(s.media.URL, "http")}})
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})}
	return tm
}

func (g *guest) send(msg map[string]interface{}) {
	g.writes.Lock()
	defer g.writes.Unlock()
	_ = g.ws.WriteJSON(msg)
}

func (s *callServer) serve(w http.ResponseWriter, r *http.Request) {
	if s.doors != nil {
		s.knocks <- r
		<-s.doors
	}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ws, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	g := &guest{ws: ws, gone: make(chan struct{})}
	defer close(g.gone)
	defer ws.Close()
	defer func() {
		if g.pc != nil {
			_ = g.pc.Close()
		}
	}()
	for {
		var msg map[string]json.RawMessage
		if ws.ReadJSON(&msg) != nil {
			return
		}
		switch {
		case msg["hello"] != nil:
			g.send(map[string]interface{}{"uid": "hello", "serverHello": map[string]interface{}{
				"rtcConfiguration":       map[string]interface{}{"iceServers": []interface{}{map[string]interface{}{"urls": "stun:127.0.0.1:9"}}},
				"telemetryConfiguration": map[string]interface{}{"sendingInterval": 2000},
			}})
			s.guests <- g
		case msg["publisherSdpOffer"] != nil:
			var offer struct {
				SDP string `json:"sdp"`
			}
			_ = json.Unmarshal(msg["publisherSdpOffer"], &offer)
			g.takeVideo(offer.SDP)
		case msg["webrtcIceCandidate"] != nil:
			var c struct {
				Target string `json:"target"`
				webrtc.ICECandidateInit
			}
			if json.Unmarshal(msg["webrtcIceCandidate"], &c) == nil && c.Target == "PUBLISHER" && g.pc != nil {
				_ = g.pc.AddICECandidate(c.ICECandidateInit)
			}
		case msg["telemetry"] != nil:
			g.telemetry.Add(1)
		}
	}
}

func (g *guest) takeVideo(offer string) {
	m, err := newTelemostMediaEngine()
	if err != nil {
		return
	}
	pc, err := webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithSettingEngine(loopbackOnly())).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return
	}
	g.pc = pc
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		buf := make([]byte, 1500)
		for {
			if _, _, err := track.Read(buf); err != nil {
				return
			}
			g.video.Add(1)
		}
	})
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		return
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if pc.SetLocalDescription(answer) != nil {
		return
	}
	<-gathered
	g.send(map[string]interface{}{"uid": "answer", "publisherSdpAnswer": map[string]interface{}{"pcSeq": 1, "sdp": pc.LocalDescription().SDP}})
}

// next waits for the next guest whose video arrives.
func (s *callServer) next(t *testing.T) *guest {
	t.Helper()
	select {
	case g := <-s.guests:
		eventually(t, 5*time.Second, "the guest's video", func() bool { return g.video.Load() > 0 })
		return g
	case <-time.After(5 * time.Second):
		t.Fatal("nobody came")
		return nil
	}
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(d); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s after %v", what, d)
		}
	}
}

// running counts the goroutines that are inside a function whose name has what in it.
func running(what string) int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		frames, _, _ := strings.Cut(g, "created by ")
		if strings.Contains(frames, what) {
			count++
		}
	}
	return count
}

// A phone changes its network many times a day, and every time its lanes sign in to
// the call again. What the sign-in before had put to work must go: the loops that
// feed the call tick a hundred times a second, and a second one sends everything
// twice as often.
func TestTelemostSignInEndsTheOneBefore(t *testing.T) {
	s := newCallServer(t)
	tm := s.transport()
	if err := tm.Start(); err != nil {
		t.Fatal(err)
	}
	defer tm.Stop()

	g := s.next(t)
	eventually(t, 5*time.Second, "report on the call", func() bool { return g.telemetry.Load() > 0 })
	agents := running("(*Agent).connectivityChecks")
	for i := 0; i < 3; i++ {
		_ = g.ws.Close()
		<-g.gone
		g = s.next(t)
	}
	for _, loop := range []string{"runPublisherKeepalive", "runPublisherRTCP", "telemetryLoop"} {
		eventually(t, 5*time.Second, "single "+loop, func() bool { return running("(*TelemostTransport)."+loop) == 1 })
	}
	eventually(t, 5*time.Second, "end of the old media connections", func() bool {
		return running("(*Agent).connectivityChecks") <= agents
	})
}

// A call that was left must be left for good: nothing of it may go on ticking, or the
// phone's processor never gets its sleep.
func TestTelemostStopLeavesNothingBehind(t *testing.T) {
	s := newCallServer(t)
	tm := s.transport()
	if err := tm.Start(); err != nil {
		t.Fatal(err)
	}
	g := s.next(t)
	_ = g.ws.Close() // and comes back, so that there is a sign-in to forget as well
	g = s.next(t)
	if err := tm.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-g.gone:
	case <-time.After(5 * time.Second):
		t.Fatal("the guest is still in the call")
	}
	for _, what := range []string{"yandex.(*TelemostTransport)", "github.com/pion/"} {
		eventually(t, 10*time.Second, "end of "+what, func() bool { return running(what) == 0 })
	}
}

// A lane whose media connection breaks stops ticking until it is back, and has to
// notice when it is.
func TestTelemostLaneGoesOnAfterABreak(t *testing.T) {
	s := newCallServer(t)
	tm := s.transport()
	if err := tm.Start(); err != nil {
		t.Fatal(err)
	}
	defer tm.Stop()
	g := s.next(t)
	for i := 0; i < 3; i++ {
		tm.trackReady.Store(false) // what the connection's callback does
		time.Sleep(100 * time.Millisecond)
		seen := g.video.Load()
		time.Sleep(200 * time.Millisecond)
		if n := g.video.Load(); n != seen {
			t.Fatalf("%d packets into a broken connection", n-seen)
		}
		tm.trackReady.Store(true)
		select {
		case tm.currentCall().ready <- struct{}{}:
		default:
		}
		eventually(t, 2*time.Second, "video after the break", func() bool { return g.video.Load() > seen })
	}
}

// The same when the call is left while its door is still being opened.
func TestTelemostStopWhileItComesIn(t *testing.T) {
	s := newCallServer(t)
	s.doors = make(chan struct{})
	tm := s.transport()
	if err := tm.Start(); err != nil {
		t.Fatal(err)
	}
	<-s.knocks
	if err := tm.Stop(); err != nil {
		t.Fatal(err)
	}
	close(s.doors)
	select {
	case <-s.guests:
		t.Fatal("a guest who has left says hello")
	case <-time.After(300 * time.Millisecond):
	}
	if tm.IsConnected() {
		t.Fatal("connected after it was stopped")
	}
	eventually(t, 5*time.Second, "end of the socket", func() bool { return running("(*callServer).serve") == 0 })
}
