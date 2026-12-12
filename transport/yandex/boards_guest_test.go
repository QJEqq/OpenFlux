package yandex

import (
	"encoding/base64"
	"encoding/json"
	"io"
	mrand "math/rand"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// A side tells itself from the other by name, so no exit may ever be called
// as a client is; and a name looks like one a person typed.
func TestGuestNamesOfTheTwoSidesNeverMatch(t *testing.T) {
	women, exits := map[string]bool{}, map[string]bool{}
	for i, side := range []guestNames{exitGuestNames, clientGuestNames} {
		for _, n := range append(append([]string{}, side.men...), side.women...) {
			if exits[n] {
				t.Fatalf("%s is in a list twice", n)
			}
			if i == 0 {
				exits[n] = true
			}
		}
		for _, n := range side.women {
			women[n] = true
		}
	}
	shape := regexp.MustCompile(`^[А-ЯЁ][а-яё]+( [А-ЯЁ][а-яё]+)?$`)
	bare, full := 0, 0
	rng := mrand.New(mrand.NewSource(1))
	for i := 0; i < 4000; i++ {
		exit := i%2 == 0
		name := guestName(rng, exit)
		if !shape.MatchString(name) || len([]rune(name)) > 25 {
			t.Fatalf("name %q", name)
		}
		first, surname, _ := strings.Cut(name, " ")
		if exits[first] != exit {
			t.Fatalf("%q for exit=%v", name, exit)
		}
		if surname == "" {
			bare++
			continue
		}
		full++
		if strings.HasSuffix(surname, "а") != women[first] {
			t.Fatalf("%q: the surname does not go with the first name", name)
		}
	}
	if bare < 1000 || full < 1000 {
		t.Fatalf("%d first names alone, %d with a surname: want about half and half", bare, full)
	}
}

// A carrier signs in again under the name it had: a person does not change it
// with every reconnect.
func TestBoardsCarrierKeepsItsName(t *testing.T) {
	f := newFakeSocketBoard()
	host := startFakeBoard(t, f)
	a := fakeCarrier(t)
	a.SetExit(true)
	a.reauthAfter = 1
	var mu sync.Mutex
	var names []string
	a.auth = func(hash, name string) (boardsInfo, error) {
		mu.Lock()
		names = append(names, name)
		mu.Unlock()
		return fakeGuest(host, name), nil
	}
	signIns := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string{}, names...)
	}
	go a.connectLoop(fakeGuest(host, a.GuestName()))
	for i := 1; i <= 2; i++ {
		waitFor(t, 5*time.Second, "carrier up", a.IsConnected)
		for _, p := range f.peers() {
			p.send("41") // the server lets go of the socket
		}
		waitFor(t, 5*time.Second, "another sign-in", func() bool { return len(signIns()) == i })
	}
	for _, n := range signIns() {
		if n != a.GuestName() {
			t.Fatalf("signed in as %q, want %q every time", n, a.GuestName())
		}
	}
}

// An API call's content is ASCII, and a Cyrillic name comes out of it whole.
func TestBoardsAPICallKeepsACyrillicName(t *testing.T) {
	for _, name := range []string{"Алёна Киселёва", "guest_aaaaaa", `a"b<c>&😀`} {
		req := apiRequest(commonBoardsBrowser(time.Now()), testBoardHash, "request-guest-token", map[string]string{"name": name, "hash": testBoardHash})
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		var call struct{ Action, Content string }
		if err := json.Unmarshal(body, &call); err != nil {
			t.Fatal(err)
		}
		content, err := base64.StdEncoding.DecodeString(call.Content)
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range content {
			if b >= 0x80 {
				t.Fatalf("%q: the content is not ASCII: %s", name, content)
			}
		}
		var got map[string]string
		if err := json.Unmarshal(content, &got); err != nil || got["name"] != name || got["hash"] != testBoardHash {
			t.Fatalf("%q came out as %v (%v)", name, got, err)
		}
	}
}

// The two sides under ordinary names, on a board that tells them back as they
// are and on one that garbles them: each hears the other, and neither takes
// the echo of its own packets (the fake board sends it back) for the other's.
func TestBoardsSidesUnderOrdinaryNames(t *testing.T) {
	for _, c := range []struct {
		board  string
		rename func(string) string
	}{
		{"names-kept", nil},
		{"names-garbled", func(string) string { return "????" }},
	} {
		t.Run(c.board, func(t *testing.T) {
			f := newFakeSocketBoard()
			f.rename = c.rename
			host := startFakeBoard(t, f)
			exit, client := fakeCarrier(t), fakeCarrier(t)
			exit.SetExit(true)
			client.SetExit(false)
			for _, tr := range []*BoardsTransport{exit, client} {
				go tr.connectLoop(fakeGuest(host, tr.GuestName()))
			}
			gotE, gotC := blocksUp(t, exit, client)
			mustSend(t, exit, "from the exit")
			mustSend(t, client, "from the client")
			waitFor(t, 3*time.Second, "both packets", func() bool { return len(gotE()) == 2 && len(gotC()) == 2 })
			time.Sleep(100 * time.Millisecond) // an echo would have come by now
			if got := texts(gotE()); got != "b: hello,from the client" {
				t.Fatalf("the exit got %s", got)
			}
			if got := texts(gotC()); got != "a: hello,from the exit" {
				t.Fatalf("the client got %s", got)
			}
		})
	}
}
