package yandex

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// Stop while the board's socket is still being opened: the guest must not be
// left on the board once the socket is there.
func TestBoardsStoppedWhileOpeningTheSocketLeavesTheBoard(t *testing.T) {
	opening, open := make(chan struct{}), make(chan struct{})
	left := make(chan error, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(opening)
		<-open
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			left <- err
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, _, err = conn.ReadMessage()
		left <- err
	}))
	defer srv.Close()

	board := NewBoardsTransport("https://boards.yandex.ru/whiteboard/?hash=0123456789abcdef0123456789abcdef", transport.DefaultConfig())
	board.wsTLS = srv.Client().Transport.(*http.Transport).TLSClientConfig
	served := make(chan error, 1)
	go func() {
		served <- board.connectAndServe(boardsInfo{
			hash: "0123456789abcdef0123456789abcdef", wsHost: strings.TrimPrefix(srv.URL, "https://"), userHash: "guest",
		})
	}()
	<-opening
	_ = board.Stop()
	close(open)

	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("a stop is not a failure to report: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the stopped carrier is still on the board")
	}
	select {
	case err := <-left:
		if err == nil {
			t.Fatal("the stopped carrier spoke to the board")
		}
		if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
			t.Fatal("the guest was left on the board")
		}
	case <-time.After(6 * time.Second):
		t.Fatal("the guest was left on the board")
	}
}
