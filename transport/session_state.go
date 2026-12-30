package transport

import (
	"errors"
	"time"

	"github.com/p1neappleXpress/OpenFlux/utils"
)

// SessionState is what a client's Session is doing, in one word: for an app's
// screen, and for what the app does next. IsConnected says only whether packets
// can go; this also says why they cannot.
type SessionState string

const (
	// StateConnecting: the carriers are coming up, or the exit still has time to
	// answer.
	StateConnecting SessionState = "connecting"
	// StateConnected: the exit has answered and is heard.
	StateConnected SessionState = "connected"
	// StateNoAnswer: a carrier is up on this side and the exit says nothing on
	// it. It is off, its channel is paused or was made anew under another link,
	// or the service loses the messages on the way.
	StateNoAnswer SessionState = "no_answer"
	// StateNoCarrier: nothing is up on this side: no network, the service is out
	// of reach, or the document is gone.
	StateNoCarrier SessionState = "no_carrier"
)

// State tells how the Session stands. While it is not connected the exit is given
// handshakeTimeout to answer, counted from the last thing that gave it a reason to:
// the start, its own last word, a carrier that came up, a sign-in (Retry). An exit
// that falls silent has been waited for longer than that when the Session gives it
// up, so then the answer is there at once.
//
// After a start that failed it says why, and "" once the Session was stopped.
//
// With the classic fallback (SetClassic) IsConnected counts a carrier that is up as
// a connection, because a classic exit answers no handshake; State waits for the
// exit's first packet.
func (s *Session) State() SessionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return s.gaveUp
	}
	if s.ready && len(s.liveLinksLocked()) > 0 || s.classicSeen && s.classicConnectedLocked() {
		return StateConnected
	}
	why := s.whyLocked()
	if s.waitFrom.IsZero() || why == StateNoAnswer && s.upFrom.IsZero() {
		return StateConnecting // still starting, or up since the last look
	}
	since := s.waitFrom
	if why == StateNoAnswer && s.upFrom.After(since) {
		since = s.upFrom
	}
	for _, l := range s.links {
		if l.lastHeard.After(since) {
			since = l.lastHeard
		}
	}
	if time.Since(since) < s.handshakeTimeout {
		return StateConnecting
	}
	return why
}

// whyLocked names what keeps the exit from being heard. Caller holds s.mu.
func (s *Session) whyLocked() SessionState {
	for _, l := range s.links {
		if s.connectedLocked(l) {
			return StateNoAnswer
		}
	}
	return StateNoCarrier
}

// noteUpLocked keeps the time since which a carrier has been up. Caller holds s.mu.
func (s *Session) noteUpLocked(now time.Time) {
	switch {
	case s.whyLocked() == StateNoCarrier:
		s.upFrom = time.Time{}
	case s.upFrom.IsZero():
		s.upFrom = now
	}
}

// waitLocked starts the exit's time to answer over. Caller holds s.mu.
func (s *Session) waitLocked() { s.waitFrom = time.Now() }

// errAsksUser ends the wait for the exit's answer early, see SetAsksUser.
var errAsksUser = errors.New("a carrier waits for the user")

// SetAsksUser tells a client's Start how to find out that the app has a page for the
// user: a carrier waits for a sign-in or a check. An app shows that page once the
// start is over, so a start that failed on the silent exit would never let the user
// help. With such a page Start returns nil after classicWait, without the exit's
// answer, and the Session goes on trying. Call before Start.
func (s *Session) SetAsksUser(asks func() bool) {
	s.mu.Lock()
	s.asksUser = asks
	s.mu.Unlock()
}

// Retry has a carrier that could not start try again now and not when its turn
// comes, up to restartMax later: what it was waiting for, a sign-in, has just been
// given to it. The exit gets its time to answer anew.
func (s *Session) Retry(name string) {
	s.mu.Lock()
	l := s.links[name]
	s.waitLocked()
	s.mu.Unlock()
	if l == nil {
		return
	}
	select {
	case l.retry <- struct{}{}:
		utils.Debugf("[SESSION] %q: trying again at once", name)
	default:
	}
}
