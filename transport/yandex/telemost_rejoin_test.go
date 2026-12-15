package yandex

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/p1neappleXpress/OpenFlux/transport"
)

const testMeeting = "https://telemost.yandex.ru/j/12345678901234"

// A lane whose credentials have died without the server saying so must not
// come back with them for ever.
func TestTelemostJoinsAgainAfterSeveralFailedSockets(t *testing.T) {
	type hello struct{ participant, credentials string }
	hellos := make(chan hello, 16)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		var msg TelemostHello
		if ws.ReadJSON(&msg) != nil {
			return
		}
		hellos <- hello{msg.Hello.ParticipantID, msg.Hello.Credentials}
		if msg.Hello.Credentials == "old" {
			return // gone without a word
		}
		_, _, _ = ws.ReadMessage() // the renewed one stays
	}))
	defer media.Close()

	tm := NewTelemostTransport("", testMeeting, false, transport.DefaultConfig())
	tm.backoff = func(int) time.Duration { return time.Millisecond }
	var joins atomic.Int32
	tm.httpClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		peer, credentials := "first-peer", "old"
		if joins.Add(1) > 1 {
			peer, credentials = "second-peer", "renewed"
		}
		body, _ := json.Marshal(TelemostConnectionResponse{
			RoomID: "room", PeerID: peer, Credentials: credentials,
			ClientConfiguration: map[string]interface{}{"media_server_url": "ws" + strings.TrimPrefix(media.URL, "http")},
		})
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})}
	if err := tm.Start(); err != nil {
		t.Fatal(err)
	}
	defer tm.Stop()

	// The group reads the lane's id all the while.
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				_ = tm.LaneID()
				time.Sleep(50 * time.Microsecond)
			}
		}
	}()

	failed := 0
	for {
		select {
		case h := <-hellos:
			if h.credentials == "old" {
				failed++
				continue
			}
			if h.participant != "second-peer" || failed != telemostRejoinAfter {
				t.Fatalf("%q came after %d failed sockets, want second-peer after %d", h.participant, failed, telemostRejoinAfter)
			}
			if tm.LaneID() != "second-peer" {
				t.Fatalf("the lane is still %q", tm.LaneID())
			}
			return
		case <-time.After(5 * time.Second):
			t.Fatalf("%d sockets and no new join", failed)
		}
	}
}

// On a phone the only tun is the app's own VPN; mobile data and Wi-Fi stay.
func TestTelemostStaysOutOfItsOwnVPN(t *testing.T) {
	for iface, keep := range map[string]bool{"tun0": false, "tun1": false, "wlan0": true, "rmnet_data0": true, "ccmni1": true, "eth0": true} {
		if notOwnVPN(iface) != keep {
			t.Errorf("%s: kept = %v, want %v", iface, !keep, keep)
		}
	}
}

// The clock of a group goes with its lanes.
func TestTelemostGroupClockStops(t *testing.T) {
	g := NewTelemostGroup("", testMeeting, 3, false, transport.DefaultConfig())
	ended := make(chan struct{})
	go func() { g.clock(); close(ended) }()
	select {
	case <-ended:
		t.Fatal("the clock stopped before its lanes")
	case <-time.After(20 * time.Millisecond):
	}
	for _, l := range g.Lanes() {
		if err := l.Stop(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("the clock runs on after its lanes have stopped")
	}
}
