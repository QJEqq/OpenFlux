package transport

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport/control"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// These tests run on the clock of a synctest bubble, with the real times of a
// session: minutes of a channel's life pass in milliseconds, and how busy the
// machine is makes no difference.

// inBubble runs f in a synctest bubble.
func inBubble(t *testing.T, f func(*testing.T)) {
	t.Helper()
	// The zstd coders hand out their workers through channels made at the first use.
	// Made in a bubble, they would be out of bounds for the next one.
	frame := encodeBatch([][]byte{make([]byte, 4096)})
	if _, err := decodeBatch(frame); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, f)
}

// lineWire is one end of a carrier: what it takes stands in line, leaves at rate
// bytes a second and arrives delay later. It takes everything at once, as Volga does.
type lineWire struct {
	mu    sync.Mutex
	cb    func([]byte)
	peer  *lineWire
	rate  int // 0: no limit
	delay time.Duration
	free  time.Time // when the line will be empty
	last  time.Time // when the last message in it arrives

	lost      bool // what this end sends is lost
	loseOneIn int  // one message in so many is, 0: none
	down      bool // not connected: refuses to send
	swallows  bool // or takes what is sent then and loses it, as Volga does
	held      bool // SendBlocked
	broken    bool // Start fails
	started   time.Time
	came      [][]byte
}

var errWireDown = errors.New("wire down")

func (w *lineWire) set(f func(w *lineWire)) { w.mu.Lock(); defer w.mu.Unlock(); f(w) }
func (w *lineWire) lose(v bool)             { w.set(func(w *lineWire) { w.lost = v }) }
func (w *lineWire) disconnect(v bool)       { w.set(func(w *lineWire) { w.down = v }) }

func (w *lineWire) Start() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.broken {
		return errWireDown
	}
	w.started = time.Now()
	return nil
}
func (w *lineWire) Stop() error             { return nil }
func (w *lineWire) Stats() TransportStats   { return TransportStats{} }
func (w *lineWire) IsConnected() bool       { w.mu.Lock(); defer w.mu.Unlock(); return !w.down }
func (w *lineWire) SendBlocked() bool       { w.mu.Lock(); defer w.mu.Unlock(); return w.held }
func (w *lineWire) Receive(cb func([]byte)) { w.set(func(w *lineWire) { w.cb = cb }) }

func (w *lineWire) Send(p []byte) error {
	p = slices.Clone(p)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.down && w.swallows {
		return nil
	}
	if w.down {
		return errWireDown
	}
	now := time.Now()
	if w.free.Before(now) {
		w.free = now
	}
	if w.rate > 0 {
		w.free = w.free.Add(time.Duration(len(p)) * time.Second / time.Duration(w.rate))
	}
	if at := w.free.Add(w.delay); at.After(w.last) {
		w.last = at
	} else {
		w.last = w.last.Add(1) // in order
	}
	time.AfterFunc(w.last.Sub(now), func() {
		w.mu.Lock()
		gone := w.lost || w.down || w.loseOneIn > 0 && rand.IntN(w.loseOneIn) == 0
		w.mu.Unlock()
		if !gone {
			w.peer.deliver(p)
		}
	})
	return nil
}

func (w *lineWire) deliver(p []byte) {
	w.mu.Lock()
	w.came = append(w.came, p)
	cb := w.cb
	w.mu.Unlock()
	if cb != nil {
		cb(slices.Clone(p))
	}
}

type lineCarrier struct {
	name     string
	priority int
	rate     int
	delay    time.Duration
}

// mixedCarriers is the mix that was seen to stop: boards, cups and Volga.
var mixedCarriers = []lineCarrier{
	{"boards", 70, 0, 150 * time.Millisecond},
	{"cupsonline", 60, 0, 250 * time.Millisecond},
	{"vyandex", 50, 0, 400 * time.Millisecond},
}

// lineNet is a phone and a node with a set of carriers between them.
type lineNet struct {
	t           *testing.T
	phone, node *Session
	pw, nw      map[string]*lineWire
	began       time.Time

	mu     sync.Mutex
	moves  map[*Session][]string // the carriers each side's data went over, in order
	got    map[*Session]int      // data packets that came
	onData func(at *Session, p []byte)
}

func newLineNet(t *testing.T, carriers ...lineCarrier) *lineNet {
	t.Helper()
	n := &lineNet{t: t, pw: map[string]*lineWire{}, nw: map[string]*lineWire{},
		moves: map[*Session][]string{}, got: map[*Session]int{}}
	n.phone, n.node = n.side(false), n.side(true)
	for _, c := range carriers {
		a, b := &lineWire{rate: c.rate, delay: c.delay}, &lineWire{rate: c.rate, delay: c.delay}
		a.peer, b.peer = b, a
		n.pw[c.name], n.nw[c.name] = a, b
		n.add(n.phone, c, a)
		n.add(n.node, c, b)
	}
	return n
}

func (n *lineNet) side(exit bool) *Session {
	s, err := NewSession(testParams, exit)
	if err != nil {
		n.t.Fatal(err)
	}
	s.Receive(func(p []byte) {
		n.mu.Lock()
		n.got[s]++
		f := n.onData
		n.mu.Unlock()
		if f != nil {
			f(s, p)
		}
	})
	n.t.Cleanup(func() { _ = s.Stop() })
	return s
}

func (n *lineNet) add(s *Session, c lineCarrier, w *lineWire) {
	if err := s.AddTransport(c.name, w, testSessionSecret, testSessionCtx, c.priority); err != nil {
		n.t.Fatal(err)
	}
}

func (n *lineNet) start() {
	n.t.Helper()
	if err := n.node.Start(); err != nil {
		n.t.Fatal(err)
	}
	if err := n.phone.Start(); err != nil {
		n.t.Fatal(err)
	}
	n.began = time.Now()
	stop := make(chan struct{})
	n.t.Cleanup(func() { close(stop) })
	go func() {
		for {
			n.mu.Lock()
			sides := []*Session{n.phone, n.node}
			n.mu.Unlock()
			for _, s := range sides {
				over := strings.Join(s.ActiveTransports(), "+")
				n.mu.Lock()
				if m := n.moves[s]; len(m) == 0 || m[len(m)-1] != over {
					n.moves[s] = append(m, over)
				}
				n.mu.Unlock()
			}
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
}

// went returns the carriers a side's data went over since the last call, the one at that time first.
func (n *lineNet) went(s *Session) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	m := n.moves[s]
	n.moves[s] = m[len(m)-1:]
	return slices.Clone(m)
}

// silence loses whatever is sent, on all carriers.
func (n *lineNet) silence(v bool) {
	for name := range n.pw {
		n.pw[name].lose(v)
		n.nw[name].lose(v)
	}
}

func (n *lineNet) expectOver(phone, node string) {
	n.t.Helper()
	if p, d := n.phone.ActiveTransport(), n.node.ActiveTransport(); p != phone || d != node {
		n.t.Fatalf("the phone sends over %q and the node over %q, want %q and %q", p, d, phone, node)
	}
}

func (n *lineNet) expectStayed(phone, node string) {
	n.t.Helper()
	if p, d := n.went(n.phone), n.went(n.node); !slices.Equal(p, []string{phone}) || !slices.Equal(d, []string{node}) {
		n.t.Fatalf("the phone sent over %q and the node over %q, want %q and %q all the time", p, d, phone, node)
	}
}

// exchange sends 200 packets each way and returns how many came.
func (n *lineNet) exchange() (toPhone, toNode int) {
	n.mu.Lock()
	p, d := n.got[n.phone], n.got[n.node]
	n.mu.Unlock()
	for range 200 {
		_ = n.phone.Send(testIPv4(40, 6))
		_ = n.node.Send(testIPv4(40, 6))
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.got[n.phone] - p, n.got[n.node] - d
}

func (n *lineNet) expectExchange(toPhone, toNode int) {
	n.t.Helper()
	if p, d := n.exchange(); p != toPhone || d != toNode {
		n.t.Fatalf("of 200 packets each way %d came to the phone and %d to the node, want %d and %d", p, d, toPhone, toNode)
	}
}

// within waits until cond holds, for d at most.
func within(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(d); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%s: not in %v", what, d)
		}
	}
}

// proof returns what s knows about its direction of the carrier called name.
func proof(s *Session, name string) linkProof {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.links[name].linkProof
}

// A carrier that loses what one side sends and brings what the other does is left
// by the side that is not heard, for the next one that works, within a link timeout.
// Both used to count it as live for as long as they heard each other on it: the one
// whose messages were lost sent all of its data into it, 0 of 200 arrived.
func TestSessionLeavesACarrierThatWorksOneWay(t *testing.T) {
	const phones, nodes = 1, 2 // whose messages are lost
	two := []lineCarrier{mixedCarriers[0], mixedCarriers[2]}
	for _, tc := range []struct {
		name     string
		carriers []lineCarrier
		lost     map[string]int
		over     string
	}{
		{"boards silent", mixedCarriers, map[string]int{"boards": phones | nodes}, "cupsonline"},
		{"boards silent, cups loses the phone's", mixedCarriers, map[string]int{"boards": phones | nodes, "cupsonline": phones}, "vyandex"},
		{"boards silent, cups loses the node's", mixedCarriers, map[string]int{"boards": phones | nodes, "cupsonline": nodes}, "vyandex"},
		{"two carriers, boards loses the phone's", two, map[string]int{"boards": phones}, "vyandex"},
		{"two carriers, boards loses the node's", two, map[string]int{"boards": nodes}, "vyandex"},
	} {
		for _, busy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, busy %v", tc.name, busy), func(t *testing.T) {
				inBubble(t, func(t *testing.T) {
					n := newLineNet(t, tc.carriers...)
					n.start()
					wait := 31 * time.Second
					if busy {
						// The other side's data is taken for a sign that ours arrives for a
						// keepalive interval after its end.
						wait += 10 * time.Second
						go func() {
							for {
								if n.phone.Send(testIPv4(40, 6)) != nil || n.node.Send(testIPv4(40, 6)) != nil {
									return
								}
								time.Sleep(50 * time.Millisecond)
							}
						}()
					}
					time.Sleep(time.Minute)
					n.expectOver("boards", "boards")
					for name, lost := range tc.lost {
						n.pw[name].lose(lost&phones != 0)
						n.nw[name].lose(lost&nodes != 0)
					}
					time.Sleep(wait)
					n.expectOver(tc.over, tc.over)
					if !busy {
						n.expectExchange(200, 200)
					}
					n.went(n.phone)
					n.went(n.node)
					time.Sleep(10 * time.Minute)
					n.expectStayed(tc.over, tc.over)
				})
			})
		}
	}
}

// Data from the peer is no reason to leave the pings out: it proves the peer's direction.
func TestSessionPingsWhileDataFlows(t *testing.T) {
	// Once with boards alone: beside idle carriers it would be pinged along with them.
	for _, carriers := range [][]lineCarrier{mixedCarriers, mixedCarriers[:1]} {
		inBubble(t, func(t *testing.T) {
			n := newLineNet(t, carriers...)
			n.start()
			for range 2 * 60 * 20 {
				_ = n.phone.Send(testIPv4(40, 6))
				_ = n.node.Send(testIPv4(40, 6))
				time.Sleep(50 * time.Millisecond)
				if time.Since(n.began) < time.Second {
					continue
				}
				for _, s := range []*Session{n.phone, n.node} {
					for _, c := range carriers {
						if age := time.Since(proof(s, c.name).answered); age > s.keepaliveInterval+3*time.Second {
							t.Fatalf("exit=%v, %d carriers: no ping was answered on %q for %v", s.exit, len(carriers), c.name, age)
						}
					}
				}
			}
		})
	}
}

// A peer that answers no pings (it predates them) is judged by being heard, as before.
func TestSessionWithAPeerThatAnswersNoPings(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		lines := journal(t)
		n := newLineNet(t, mixedCarriers...)
		n.node.noPong = true
		n.start()
		time.Sleep(5 * time.Second)
		n.went(n.phone)
		n.went(n.node)
		time.Sleep(10 * time.Minute)
		n.expectStayed("boards", "boards")
		n.expectExchange(200, 200)
		// It goes silent on boards: that is left, the others are heard.
		n.nw["boards"].lose(true)
		time.Sleep(31 * time.Second)
		if over := n.phone.ActiveTransport(); over != "cupsonline" {
			t.Fatalf("the phone sends over %q, want cupsonline", over)
		}
		// That such a peer gives no answers is no news for the journal.
		if got := lines(); len(got) != 4 || slices.ContainsFunc(got, func(l string) bool { return strings.Contains(l, "on no carrier") }) {
			t.Fatalf("the journal says\n%s", strings.Join(got, "\n"))
		}
	})
}

// startAsBefore starts both sides, and has s do what the cores before this rule do: it
// goes by hearing the peer, and pings a carrier only after a keepalive interval of
// silence.
func (n *lineNet) startAsBefore(s *Session) {
	n.t.Helper()
	every := s.keepaliveInterval
	s.keepaliveInterval = 1000 * time.Hour // no pings of the new kind
	n.start()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.links {
		l.batched.Receive(func(p []byte) {
			if env, err := control.Decode(p); err == nil && env.Control != nil && env.Control.Subtype == control.SubtypeLinkPong {
				s.mu.Lock()
				l.lastHeard = time.Now()
				s.mu.Unlock()
				return
			}
			s.receive(l, p)
		})
	}
	stop := make(chan struct{})
	n.t.Cleanup(func() { close(stop) })
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(every):
			}
			var silent []*transportLink
			s.mu.Lock()
			for _, l := range s.links {
				if time.Since(l.lastHeard) >= every {
					silent = append(silent, l)
				}
			}
			s.mu.Unlock()
			s.ping(silent)
		}
	}()
}

// A new side and one from before this rule understand each other. The new one mends
// its own direction; the old one keeps sending where it hears the peer, as it did.
func TestSessionWithAPeerFromBefore(t *testing.T) {
	for _, tc := range []struct {
		old             string
		lost            string // whose messages cups loses
		phone, node     string // the carriers they end up on
		toPhone, toNode int
	}{
		{"node", "", "cupsonline", "cupsonline", 200, 200},
		{"phone", "", "cupsonline", "cupsonline", 200, 200},
		{"node", "phone", "vyandex", "vyandex", 200, 200},
		{"phone", "node", "vyandex", "vyandex", 200, 200},
		{"node", "node", "vyandex", "cupsonline", 0, 200},
		{"phone", "phone", "cupsonline", "vyandex", 200, 0},
	} {
		t.Run(fmt.Sprintf("the %s is old, lost are messages of %q", tc.old, tc.lost), func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				n := newLineNet(t, mixedCarriers...)
				old := map[string]*Session{"phone": n.phone, "node": n.node}[tc.old]
				n.startAsBefore(old)
				time.Sleep(10 * time.Minute)
				n.went(n.phone)
				n.went(n.node)
				n.expectOver("boards", "boards")
				n.expectExchange(200, 200)
				n.pw["boards"].lose(true)
				n.nw["boards"].lose(true)
				n.pw["cupsonline"].lose(tc.lost == "phone")
				n.nw["cupsonline"].lose(tc.lost == "node")
				time.Sleep(31 * time.Second)
				n.expectOver(tc.phone, tc.node)
				n.expectExchange(tc.toPhone, tc.toNode)
				n.went(n.phone)
				n.went(n.node)
				time.Sleep(10 * time.Minute)
				n.expectStayed(tc.phone, tc.node)
				old.mu.Lock()
				defer old.mu.Unlock()
				if old.peerKeepalive {
					t.Fatal("the old side has learned the new rule")
				}
			})
		})
	}
}

// What a session goes by when it chooses, case by case. A "?" stands after carriers
// it takes for want of one that is known to work.
func TestSessionCarrierOrder(t *testing.T) {
	type state struct {
		down, held      bool
		heard, answered time.Duration // how long ago; 0: never
		data            time.Duration
		trial           bool
	}
	const s = time.Second
	fine := state{heard: s, answered: s}
	oneWay := state{heard: s} // the peer is heard and has not answered
	silent := state{}
	held := state{heard: s, answered: s, held: true}
	for _, tc := range []struct {
		name  string
		links []state // a, b, c..., the best priority first
		mute  bool    // the peer has never answered a ping
		pin   string
		want  string
	}{
		{name: "all answer", links: []state{fine, fine, fine}, want: "a b c"},
		{name: "one way", links: []state{oneWay, fine, fine}, want: "b c"},
		{name: "answered before the link timeout", links: []state{{heard: s, answered: 31 * s}, fine}, want: "b"},
		{name: "not connected", links: []state{{down: true, heard: s, answered: s}, fine}, want: "b"},
		{name: "just up, the answer is on its way", links: []state{{heard: s, trial: true}, fine}, want: "a b"},
		{name: "just up, not heard yet", links: []state{{trial: true}, fine}, want: "b"},

		{name: "late, with the peer's data coming", links: []state{{heard: s, answered: 100 * s, data: 5 * s}, fine}, want: "a b"},
		{name: "late, with its data over", links: []state{{heard: s, answered: 100 * s, data: 11 * s}, fine}, want: "b"},
		{name: "too late", links: []state{{heard: s, answered: 121 * s, data: s}, fine}, want: "b"},
		{name: "never answered, with data coming", links: []state{{heard: s, data: s}, fine}, want: "b"},

		{name: "held", links: []state{held, fine}, want: "b"},
		{name: "held, the other one way", links: []state{held, oneWay}, want: "a"},
		{name: "held and one way", links: []state{{heard: s, held: true}, oneWay}, want: "b ?"},

		{name: "none answers: heard ones in their order", links: []state{oneWay, silent, oneWay}, want: "a c ?"},
		{name: "none answers: the last to answer first", links: []state{oneWay, {heard: s, answered: 600 * s}, {heard: s, answered: 35 * s}}, want: "c ?"},
		{name: "none answers: went silent together", links: []state{{heard: s, answered: 45 * s}, {heard: s, answered: 35 * s}}, want: "a b ?"},
		{name: "none heard: connected ones", links: []state{{heard: 40 * s, answered: 40 * s}, {down: true}, silent}, want: "a c ?"},
		{name: "none connected", links: []state{{down: true}, {down: true}}, want: "?"},

		{name: "a peer without pings: heard", mute: true, links: []state{oneWay, oneWay}, want: "a b"},
		{name: "a peer without pings: silent", mute: true, links: []state{silent, oneWay}, want: "b"},
		{name: "a peer without pings: held", mute: true, links: []state{{heard: s, held: true}, oneWay}, want: "b"},

		{name: "pinned", pin: "b", links: []state{fine, oneWay}, want: "b"},
		{name: "pinned, not connected", pin: "b", links: []state{fine, {down: true}}, want: "?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := NewSession(testParams, false)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			ago := func(d time.Duration) time.Time {
				if d == 0 {
					return time.Time{}
				}
				return now.Add(-d)
			}
			for i, st := range tc.links {
				name := string(rune('a' + i))
				if err := sess.AddTransport(name, &lineWire{down: st.down, held: st.held}, testSessionSecret, testSessionCtx, 70-i); err != nil {
					t.Fatal(err)
				}
				l := sess.links[name]
				l.started, l.lastHeard = true, ago(st.heard)
				l.linkProof = linkProof{answered: ago(st.answered), data: ago(st.data)}
				if st.trial {
					l.trial = now.Add(time.Second)
				}
			}
			sess.ready, sess.peerKeepalive, sess.pinned = true, !tc.mute, tc.pin
			got := sess.LiveTransports()
			if _, fit := sess.chooseLocked(now); fit >= fitHeard {
				got = append(got, "?")
			}
			if strings.Join(got, " ") != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// The best carrier carries the data from the moment the peer is heard on it, though
// its answer comes after the others'; and every carrier is asked at once, not at the
// first tick.
func TestSessionStartsOnTheBestCarrier(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, lineCarrier{"boards", 70, 0, 700 * time.Millisecond}, lineCarrier{"cupsonline", 60, 0, 50 * time.Millisecond})
		n.start()
		for _, s := range []*Session{n.phone, n.node} {
			within(t, 2*time.Second, "data over boards", func() bool { return s.ActiveTransport() == "boards" })
			if p := proof(s, "boards"); s == n.phone && !p.answered.IsZero() {
				t.Fatal("the phone waited for the answer on boards")
			}
		}
		time.Sleep(time.Until(n.began.Add(3 * time.Second)))
		for _, s := range []*Session{n.phone, n.node} {
			for _, name := range []string{"boards", "cupsonline"} {
				if p := proof(s, name); p.answered.IsZero() {
					t.Fatalf("exit=%v: no ping was answered on %q in 3 s", s.exit, name)
				}
			}
			m := slices.DeleteFunc(n.went(s), func(over string) bool { return over == "" }) // not agreed yet
			if m[len(m)-1] != "boards" || len(m) > 2 {
				t.Fatalf("exit=%v: the data went over %q", s.exit, m)
			}
		}
	})
}

// A carrier that comes back, or comes up late, takes the data back in a round trip or
// two, and not at the next tick of the pings.
func TestSessionReturnsToABetterCarrierAtOnce(t *testing.T) {
	const turn = 500 * time.Millisecond // boards there, back and there again
	for phase := range 5 {
		// Any time between two pings, and between two looks of a session, a second apart.
		later := time.Duration(phase) * 2230 * time.Millisecond
		run := func(name string, f func(t *testing.T, n *lineNet)) {
			t.Run(fmt.Sprintf("%s %d", name, phase), func(t *testing.T) {
				inBubble(t, func(t *testing.T) { f(t, newLineNet(t, mixedCarriers...)) })
			})
		}
		for _, swallows := range []bool{false, true} {
			run(fmt.Sprintf("connected again, swallows=%v", swallows), func(t *testing.T, n *lineNet) {
				n.start()
				time.Sleep(time.Minute)
				for _, w := range []*lineWire{n.pw["boards"], n.nw["boards"]} {
					w.set(func(w *lineWire) { w.down, w.swallows = true, swallows })
				}
				time.Sleep(time.Second)
				n.expectOver("cupsonline", "cupsonline")
				time.Sleep(2*time.Minute + later)
				n.pw["boards"].disconnect(false)
				n.nw["boards"].disconnect(false)
				time.Sleep(time.Second + turn)
				n.expectOver("boards", "boards")
			})
		}
		run("started late", func(t *testing.T, n *lineNet) {
			w := n.pw["boards"]
			w.broken = true
			n.start()
			time.Sleep(45*time.Second + later)
			n.expectOver("cupsonline", "cupsonline")
			w.set(func(w *lineWire) { w.broken = false })
			within(t, 35*time.Second, "the next try to start boards", func() bool { w.mu.Lock(); defer w.mu.Unlock(); return !w.started.IsZero() })
			time.Sleep(turn)
			n.expectOver("boards", "boards")
		})
		run("added to a running session", func(t *testing.T, n *lineNet) {
			if err := n.phone.RemoveTransport("boards"); err != nil {
				t.Fatal(err)
			}
			n.start()
			time.Sleep(45*time.Second + later)
			n.expectOver("cupsonline", "cupsonline")
			if err := n.phone.AddTransportPostStart("boards", n.pw["boards"], testSessionSecret, testSessionCtx, 70); err != nil {
				t.Fatal(err)
			}
			time.Sleep(turn)
			n.expectOver("boards", "boards")
		})
	}
}

// answered reports whether every named carrier brought an answer after since, on both sides.
func (n *lineNet) answered(since time.Time, names ...string) bool {
	return !slices.ContainsFunc(names, func(name string) bool {
		return !proof(n.phone, name).answered.After(since) || !proof(n.node, name).answered.After(since)
	})
}

// An answer that does not come is asked for again every few seconds. So a carrier that
// was out for half a link timeout keeps the data.
func TestSessionBearsAShortOutage(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		n.went(n.phone)
		n.went(n.node)
		for phase := range 20 {
			n.pw["boards"].lose(true)
			n.nw["boards"].lose(true)
			time.Sleep(15 * time.Second)
			n.pw["boards"].lose(false)
			n.nw["boards"].lose(false)
			over := time.Now()
			within(t, 4*time.Second, "an answer on boards", func() bool { return n.answered(over, "boards") })
			time.Sleep(time.Minute + time.Duration(phase)*1100*time.Millisecond)
		}
		n.expectStayed("boards", "boards")
	})
}

// What silences one carrier often silences them all, and is over for all of them. One
// that answers has the others asked at once: the data does not go over the worst one
// until the turn of the best one comes.
func TestSessionCarriersComeBackTogether(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		for range 5 {
			n.silence(true)
			// The last ping before a carrier is left alone for longer. Of this one only
			// what goes over Volga gets through, because it is on its way for longer.
			within(t, time.Minute, "a late ping", func() bool {
				p := proof(n.phone, "boards")
				return time.Since(p.answered) > 27*time.Second && time.Since(p.pinged) < 20*time.Millisecond
			})
			time.Sleep(300 * time.Millisecond)
			n.silence(false)
			over := time.Now()
			within(t, time.Second, "an answer on Volga", func() bool { return proof(n.phone, "vyandex").answered.After(over) })
			if proof(n.phone, "boards").answered.After(over) {
				t.Fatal("boards answered first: nothing was shown")
			}
			within(t, 3*time.Second, "answers on the others", func() bool { return n.answered(over, "boards", "cupsonline", "vyandex") })
			n.expectOver("boards", "boards")
			time.Sleep(time.Minute + 1700*time.Millisecond)
		}
	})
}

// Only the better carriers are asked again when one answers, only if they owe an answer,
// and only when the one had not answered for a while: a carrier that takes nothing is
// not to be pinged at every answer of the others.
func TestSessionAsksTheBetterCarriersAgain(t *testing.T) {
	const s = time.Second
	for _, tc := range []struct {
		name   string
		silent time.Duration // b, until its answer now
		pin    string
		want   []string
	}{
		{"after a silence", 20 * s, "", []string{"a"}},
		{"in its turn", 10 * s, "", nil},
		{"pinned", 20 * s, "b", nil},
	} {
		sess, err := NewSession(testParams, false)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		for i, c := range []struct {
			name             string
			pinged, answered time.Duration // ago
		}{{"a", s, 40 * s}, {"a, answered", 2 * s, s}, {"b", s, tc.silent}, {"c", s, 40 * s}} {
			if err := sess.AddTransport(c.name, &lineWire{}, testSessionSecret, testSessionCtx, 70-i); err != nil {
				t.Fatal(err)
			}
			l := sess.links[c.name]
			l.started, l.pinged, l.answered = true, now.Add(-c.pinged), now.Add(-c.answered)
		}
		sess.ready, sess.peerKeepalive, sess.pinned = true, true, tc.pin
		var got []string
		for _, l := range sess.answeredLocked(sess.links["b"], now) {
			got = append(got, l.name)
			if !l.pinged.Equal(now) {
				t.Errorf("%s: the ping on %q was not noted", tc.name, l.name)
			}
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: asked again are %q, want %q", tc.name, got, tc.want)
		}
	}
}

// In idle the phone sends a ping and an answer over a carrier every ten seconds, and the
// node one message: its answer with its own ping. Services count messages. The pings
// of all carriers go out together: the radio of a phone wakes once for them.
func TestSessionIdlePingsShareAMessage(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		n.pw["cupsonline"].disconnect(true)
		time.Sleep(33 * time.Second)
		n.pw["cupsonline"].disconnect(false)
		time.Sleep(time.Minute)
		if a, b, c := proof(n.phone, "boards").pinged, proof(n.phone, "cupsonline").pinged, proof(n.phone, "vyandex").pinged; !a.Equal(b) || !a.Equal(c) {
			t.Errorf("the last pings were at %v, %v and %v, want them together", a, b, c)
		}
		count := func(w *lineWire) int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.came) }
		for _, c := range mixedCarriers {
			fromNode, fromPhone := count(n.pw[c.name]), count(n.nw[c.name])
			time.Sleep(10 * time.Minute)
			fromNode, fromPhone = count(n.pw[c.name])-fromNode, count(n.nw[c.name])-fromPhone
			if fromPhone > 124 || fromNode > 64 {
				t.Errorf("%s: %d messages from the phone and %d from the node in ten minutes, want about 120 and 60", c.name, fromPhone, fromNode)
			}
		}
	})
}

// download keeps window packets on the way from one side to the other until total
// have gone, as a flow of TCP does; a small packet answers every second one.
func (n *lineNet) download(from, to *Session, window, total int) (left func() int) {
	var mu sync.Mutex
	sent, came := 0, 0
	packet := func(size int) []byte {
		p := testIPv4(size, 6)
		for i := 20; i < size; i++ {
			p[i] = byte(rand.Uint32()) // does not compress
		}
		return p
	}
	more := func(k int) {
		mu.Lock()
		k = min(k, total-sent)
		sent += k
		mu.Unlock()
		for range k {
			_ = from.Send(packet(1280))
		}
	}
	n.mu.Lock()
	before := n.onData
	n.onData = func(at *Session, p []byte) {
		if before != nil {
			before(at, p)
		}
		switch {
		case at == to && len(p) == 1280:
			mu.Lock()
			came++
			answer := came%2 == 0
			mu.Unlock()
			if answer {
				go func() { _ = to.Send(packet(52)) }()
			}
		case at == from && len(p) == 52:
			go more(2)
		}
	}
	n.mu.Unlock()
	go more(window)
	return func() int { mu.Lock(); defer mu.Unlock(); return total - came }
}

// An answer stands in line behind the data, for longer than the link timeout on a slow
// carrier that is loaded. That does not move the data: not to a carrier that only
// brings the peer's messages, and not back and forth between two that work.
func TestSessionStaysOnALoadedCarrier(t *testing.T) {
	const page = 420 << 10 / 1280 // what a page's 30 connections send at once
	volga := func(priority, rate int) lineCarrier {
		return lineCarrier{"vyandex", priority, rate, 400 * time.Millisecond}
	}
	boards := lineCarrier{"boards", 60, 200e3, 150 * time.Millisecond}
	cups := func(rate int) lineCarrier { return lineCarrier{"cupsonline", 60, rate, 250 * time.Millisecond} }
	type flow struct {
		up            bool
		window, total int
	}
	for _, tc := range []struct {
		name     string
		carriers []lineCarrier
		oneWay   string // a carrier that loses the phone's messages
		flows    []flow
	}{
		{"a page over Volga at 4 KB/s", []lineCarrier{volga(70, 4e3), boards}, "", []flow{{false, page, 2 * page}}},
		{"a page over Volga at 6 KB/s", []lineCarrier{volga(70, 6e3), boards}, "", []flow{{false, page, 2 * page}}},
		{"an upload over Volga", []lineCarrier{volga(70, 5e3), boards}, "", []flow{{true, page, 2 * page}}},
		{"both ways over Volga", []lineCarrier{volga(70, 5e3), boards}, "", []flow{{true, page, 2 * page}, {false, page, 2 * page}}},
		{"a page over Volga, cups one way", []lineCarrier{cups(0), volga(50, 4e3)}, "cupsonline", []flow{{false, page, 2 * page}}},
		{"an upload over Volga, cups one way", []lineCarrier{cups(0), volga(50, 4e3)}, "cupsonline", []flow{{true, page, 2 * page}}},
		{"both ways over Volga, cups one way", []lineCarrier{cups(0), volga(50, 4e3)}, "cupsonline", []flow{{true, page, 2 * page}, {false, page, 2 * page}}},
		{"4 MB on the way over cups at 70 KB/s", []lineCarrier{cups(70e3), volga(50, 5e3)}, "", []flow{{false, 3200, 4800}}},
		{"3 MB on the way each way over cups at 120 KB/s", []lineCarrier{cups(120e3), volga(50, 5e3)}, "", []flow{{false, 2400, 3600}, {true, 2400, 3600}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel() // the long one, and there is no other clock than that of the bubble
			inBubble(t, func(t *testing.T) {
				n := newLineNet(t, tc.carriers...)
				n.start()
				time.Sleep(20 * time.Second)
				over := tc.carriers[0].name
				if tc.oneWay != "" {
					n.pw[tc.oneWay].lose(true)
					time.Sleep(time.Minute)
					over = tc.carriers[1].name
				}
				n.expectOver(over, over)
				n.went(n.phone)
				n.went(n.node)

				var left []func() int
				for _, f := range tc.flows {
					from, to := n.node, n.phone
					if f.up {
						from, to = to, from
					}
					left = append(left, n.download(from, to, f.window, f.total))
				}
				var late time.Duration // the longest an answer was waited for
				done := func() bool { return !slices.ContainsFunc(left, func(f func() int) bool { return f() > 0 }) }
				for !done() {
					if time.Since(n.began) > 20*time.Minute {
						t.Fatal("the data does not get through")
					}
					time.Sleep(time.Second)
					for _, s := range []*Session{n.phone, n.node} {
						late = max(late, time.Since(proof(s, over).answered))
					}
				}
				time.Sleep(time.Minute)
				n.expectStayed(over, over)
				if late < n.phone.linkTimeout {
					t.Fatalf("the longest wait for an answer was %v: the carrier was not loaded enough to show anything", late)
				}
			})
		})
	}
}

// Messages that get lost now and then do not move the data either.
func TestSessionStaysOnALossyCarrier(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		for _, w := range []*lineWire{n.pw["boards"], n.nw["boards"], n.pw["cupsonline"], n.nw["cupsonline"]} {
			w.loseOneIn = 20
		}
		n.start()
		time.Sleep(30 * time.Second)
		n.went(n.phone)
		n.went(n.node)
		time.Sleep(time.Hour)
		n.expectStayed("boards", "boards")
	})
}

// A carrier shows old messages again now and then (cups does). An old answer is not a
// new one, not even after the carrier was opened anew.
func TestSessionOldAnswersProveNothing(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers[1:]...)
		n.start()
		time.Sleep(2 * time.Minute)
		n.pw["cupsonline"].lose(true)
		time.Sleep(time.Minute)
		n.expectOver("vyandex", "vyandex")
		w := n.pw["cupsonline"]
		w.mu.Lock()
		old := slices.Clone(w.came)
		w.mu.Unlock()
		if len(old) < 10 {
			t.Fatalf("only %d messages came over cups", len(old))
		}
		again := func(w *lineWire) {
			before := proof(n.phone, "cupsonline").answered
			for _, p := range old {
				w.deliver(p)
			}
			time.Sleep(time.Second)
			if after := proof(n.phone, "cupsonline").answered; !after.Equal(before) {
				t.Fatalf("an old answer was taken for a new one: the last one was at %v, now it is %v", before, after)
			}
			n.expectOver("vyandex", "vyandex")
		}
		again(w)

		anew := &lineWire{delay: w.delay, lost: true, peer: w.peer}
		w.peer.set(func(w *lineWire) { w.peer = anew })
		if err := n.phone.ReplaceTransport("cupsonline", anew, testSessionSecret, testSessionCtx, 60); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		again(anew)

		// And one that answers no ping of ours, however genuine.
		anew.lose(false)
		time.Sleep(time.Minute)
		n.expectOver("cupsonline", "cupsonline")
		last := proof(n.phone, "cupsonline").answered
		within(t, 15*time.Second, "the next answer", func() bool { return !proof(n.phone, "cupsonline").answered.Equal(last) })
		last = proof(n.phone, "cupsonline").answered // the next ping is seconds away
		if err := n.node.sendControlVia(n.node.links["cupsonline"], control.SubtypeLinkPong, nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if !proof(n.phone, "cupsonline").answered.Equal(last) {
			t.Fatal("an answer to no ping was taken for a proof")
		}
	})
}

// A carrier picked by hand is the only one, whether or not the peer answers on it.
func TestSessionPinnedCarrierNeedsNoAnswers(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		n.pw["vyandex"].lose(true)
		if !n.phone.SetPinnedCarrier("vyandex") {
			t.Fatal("no such carrier")
		}
		n.expectOver("vyandex", "boards")
		time.Sleep(time.Second)
		n.went(n.phone)
		n.went(n.node)
		asked := proof(n.phone, "boards").pinged
		time.Sleep(5 * time.Minute)
		n.expectStayed("vyandex", "boards")
		if !proof(n.phone, "boards").pinged.Equal(asked) {
			t.Fatal("the phone pings a carrier it may not use")
		}
		// Let go, the phone is back on the best one in a round trip, whenever that is.
		n.pw["vyandex"].lose(false)
		time.Sleep(15 * time.Second)
		for phase := range 5 {
			n.phone.SetPinnedCarrier("")
			time.Sleep(500 * time.Millisecond)
			n.expectOver("boards", "boards")
			n.phone.SetPinnedCarrier("vyandex")
			time.Sleep(time.Minute + time.Duration(phase)*230*time.Millisecond)
		}
	})
}

// A carrier reported to be stuck (a captcha) is left at once, and hearing the peer on
// it does not bring the data back: an answer does.
func TestSessionStalledCarrierHasToAnswer(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		n.pw["boards"].lose(true)
		n.phone.MarkStalled("boards")
		n.expectOver("cupsonline", "boards")
		time.Sleep(10 * time.Second)
		n.went(n.phone)
		time.Sleep(5 * time.Minute)
		n.expectOver("cupsonline", "cupsonline")
		if over := n.went(n.phone); len(over) != 1 {
			t.Fatalf("the data of the phone went over %q", over)
		}
		n.phone.mu.Lock()
		heard := n.phone.heardLocked(n.phone.links["boards"])
		n.phone.mu.Unlock()
		if !heard {
			t.Fatal("the node is not heard on boards: nothing was shown")
		}
		n.pw["boards"].lose(false)
		time.Sleep(11 * time.Second)
		n.expectOver("boards", "boards")
	})
}

// What one client has answered says nothing about the next: a node tries the carriers
// anew for it, at once, and leaves one that does not take its messages.
func TestSessionNewClientProvesItsCarriersAnew(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		n := newLineNet(t, mixedCarriers[1:]...)
		n.start()
		time.Sleep(time.Minute)
		n.expectOver("cupsonline", "cupsonline")

		_ = n.phone.Stop()
		anew := n.side(false)
		n.mu.Lock()
		n.phone = anew
		n.mu.Unlock()
		for _, c := range mixedCarriers[1:] {
			w := &lineWire{delay: c.delay, peer: n.nw[c.name]}
			n.nw[c.name].set(func(node *lineWire) { node.peer = w })
			n.pw[c.name] = w
			n.add(n.phone, c, w)
		}
		n.nw["cupsonline"].lose(true) // the node's messages no longer arrive over cups
		client := func() [32]byte { n.node.mu.Lock(); defer n.node.mu.Unlock(); return n.node.peer }
		before := client()
		if err := n.phone.Start(); err != nil {
			t.Fatal(err)
		}
		within(t, 10*time.Second, "the new client on the node", func() bool { return client() != before })
		for _, name := range []string{"cupsonline", "vyandex"} {
			if p := proof(n.node, name); !p.answered.IsZero() || time.Since(p.pinged) > 100*time.Millisecond {
				t.Fatalf("%q: the node goes by an answer of the client before, or has not asked the new one", name)
			}
		}
		time.Sleep(4 * time.Second) // the time a carrier is given for its first answer
		n.expectOver("vyandex", "vyandex")
		n.expectExchange(200, 200)
	})
}

// journal collects what a test's sessions write about their routes.
func journal(t *testing.T) (lines func() []string) {
	var mu sync.Mutex
	var got []string
	utils.SetLogSink(func(line string) {
		if at := strings.Index(line, "[SESSION] data "); at >= 0 {
			mu.Lock()
			got = append(got, line[at+len("[SESSION] "):])
			mu.Unlock()
		}
	})
	t.Cleanup(func() { utils.SetLogSink(nil) })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := got
		got = nil
		slices.Sort(out)
		return out
	}
}

// The journal says where the data goes on either side, and at a change from where to
// where and why.
func TestSessionWritesCarrierChangesToTheJournal(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		lines := journal(t)
		expect := func(what string, want ...string) {
			t.Helper()
			if got := lines(); !slices.Equal(got, want) {
				t.Fatalf("%s: the journal says\n%s\nwant\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		}
		// Boards comes up after cups: one line all the same.
		slow := newLineNet(t, lineCarrier{"boards", 70, 0, 1500 * time.Millisecond}, lineCarrier{"cupsonline", 60, 0, 50 * time.Millisecond})
		slow.start()
		time.Sleep(time.Minute)
		expect("a slow start", `data goes over "boards"`, `data goes over "boards"`)
		_ = slow.phone.Stop()
		_ = slow.node.Stop()

		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		expect("the start", `data goes over "boards"`, `data goes over "boards"`)

		// Cups stops taking the phone's messages while nothing goes over it: nothing to write.
		n.pw["cupsonline"].lose(true)
		time.Sleep(2 * time.Minute)
		expect("cups one way")

		n.pw["boards"].disconnect(true)
		n.nw["boards"].disconnect(true)
		time.Sleep(2 * time.Second)
		got := lines()
		if len(got) != 2 ||
			!strings.HasPrefix(got[0], `data moves from "boards" to "vyandex": "boards" is not connected; "cupsonline" brings the peer's messages, but has not answered our pings for 2m`) ||
			!strings.HasPrefix(got[1], `data moves from "boards" to "vyandex": "boards" is not connected; "cupsonline" is silent for 2m`) {
			t.Fatalf("boards gone: the journal says\n%s", strings.Join(got, "\n"))
		}

		n.pw["boards"].disconnect(false)
		n.nw["boards"].disconnect(false)
		time.Sleep(2 * time.Second)
		expect("boards back", `data moves from "vyandex" to "boards": "boards" works now`, `data moves from "vyandex" to "boards": "boards" works now`)

		n.pw["boards"].set(func(w *lineWire) { w.held = true })
		time.Sleep(2 * time.Second)
		if got := lines(); len(got) != 1 || !strings.HasPrefix(got[0], `data moves from "boards" to "vyandex": "boards" is refused by its service for now; "cupsonline" `) {
			t.Fatalf("boards refused: the journal says\n%s", strings.Join(got, "\n"))
		}
		n.pw["boards"].set(func(w *lineWire) { w.held = false })
		time.Sleep(2 * time.Second)
		lines()

		n.phone.SetPinnedCarrier("vyandex")
		time.Sleep(2 * time.Second)
		expect("pinned", `data moves from "boards" to "vyandex": it was picked by hand`)
	})
}

// When nothing that one side sends arrives any more, its journal says that too: the
// other side cannot know.
func TestSessionWritesToTheJournalThatNobodyAnswers(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		lines := journal(t)
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		lines()
		for _, w := range n.pw {
			w.lose(true)
		}
		n.nw["boards"].lose(true)
		time.Sleep(5 * time.Minute)
		got := lines()
		if last := `; the peer answers our pings on no carrier`; len(got) == 0 || !strings.HasPrefix(got[len(got)-1], `data moves from `) ||
			!slices.ContainsFunc(got, func(l string) bool { return strings.HasSuffix(l, last) }) {
			t.Fatalf("the journal says\n%s", strings.Join(got, "\n"))
		}
		n.pw["cupsonline"].lose(false)
		time.Sleep(30 * time.Second)
		// The node has heard nothing until now, as if the phone had been asleep.
		if got := lines(); len(got) != 2 || !strings.HasPrefix(got[0], `data goes over "cupsonline": "boards" is silent for 5m`) || !strings.HasSuffix(got[0], `; "cupsonline" works now`) ||
			!strings.HasPrefix(got[1], `data moves from "boards" to "cupsonline": "boards" is silent for 5m`) {
			t.Fatalf("cups is back: the journal says\n%s", strings.Join(got, "\n"))
		}
	})
}

// A phone that sleeps goes silent on every carrier, and is there again on all of
// them. No carrier is to blame, and the journal does not say so.
func TestSessionJournalIsQuietWhileThePeerSleeps(t *testing.T) {
	for _, tc := range []struct {
		carriers []lineCarrier
		silences []int // seconds
	}{
		{mixedCarriers, []int{15, 20, 25, 28, 31, 35, 60, 600}},
		// The best one answers three seconds after the other.
		{[]lineCarrier{{"boards", 70, 0, 1500 * time.Millisecond}, {"cupsonline", 60, 0, 50 * time.Millisecond}}, []int{15, 40, 60, 600}},
	} {
		inBubble(t, func(t *testing.T) {
			lines := journal(t)
			n := newLineNet(t, tc.carriers...)
			n.start()
			time.Sleep(time.Minute)
			lines()
			for _, d := range tc.silences {
				for phase := range 4 {
					n.silence(true)
					time.Sleep(time.Duration(d) * time.Second)
					n.silence(false)
					time.Sleep(time.Minute + time.Duration(phase)*2700*time.Millisecond)
				}
			}
			for _, line := range lines() {
				if line != `data goes over "boards"` { // the phone shakes hands again after a long silence
					t.Fatalf("the journal says\n%s", line)
				}
			}
		})
	}
}

// A carrier that comes and goes does not fill the journal: what is left out is counted.
func TestSessionJournalIsNotFlooded(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		lines := journal(t)
		n := newLineNet(t, mixedCarriers...)
		n.start()
		time.Sleep(time.Minute)
		lines()
		for range 150 { // ten minutes
			n.pw["boards"].disconnect(true)
			time.Sleep(2 * time.Second)
			n.pw["boards"].disconnect(false)
			time.Sleep(2 * time.Second)
		}
		n.pw["boards"].disconnect(true)
		time.Sleep(2 * time.Minute)
		told := lines()
		missed := 0
		for _, line := range told {
			var k int
			if at := strings.LastIndex(line, " ("); at >= 0 {
				if _, err := fmt.Sscanf(line[at:], " (%d more changes not shown)", &k); err == nil {
					missed += k
				}
			}
		}
		if len(told) < routeBurst || len(told) > routeBurst+12 {
			t.Fatalf("%d lines in twelve minutes:\n%s", len(told), strings.Join(told, "\n"))
		}
		if missed+len(told) < 250 {
			t.Fatalf("%d lines and %d changes not shown, of 301", len(told), missed)
		}
	})
}
