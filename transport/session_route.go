package transport

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport/control"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// Which carrier a Session sends over.
//
// Hearing the peer on a carrier proves one direction only. A service may lose
// what this side writes and still bring what the other side does. The side whose
// writes were lost used to take such a carrier for a live one and sent into the
// void for as long as that lasted, past a working carrier of a lower priority.
// What proves the other direction is an answer (LinkPong) to a ping of our own
// on the same carrier: it got there, and back.

// linkProof is what a Session knows about its own direction of a carrier.
type linkProof struct {
	pinged   time.Time // our last ping
	answered time.Time // the last answer to one; zero: none in this session
	trial    time.Time // a carrier that has just come up goes without an answer until then
	data     time.Time // the peer's last data packet
	up       bool      // it was connected at the last look
}

// try starts l over: pinged just now, and for wait it is taken at its word,
// because its first answer cannot be here yet. Without that a session would
// begin on the carrier that answers first and not on the best one.
func (l *transportLink) try(now time.Time, wait time.Duration) {
	l.linkProof = linkProof{pinged: now, trial: now.Add(wait), up: l.raw.IsConnected()}
}

// answeredLocked takes the peer's answer to a ping on l. One that answers no ping
// of ours is not proof of anything: the carrier has shown an old message again.
//
// It returns the carriers to ping right now, and notes these pings. When l has not
// answered for a while, what kept it silent may be over for the better ones as well.
// They are asked again if they still owe an answer: the data would go over l until
// their next turn. Caller holds s.mu.
func (s *Session) answeredLocked(l *transportLink, now time.Time) []*transportLink {
	if !l.pinged.After(l.answered) {
		return nil
	}
	silence := now.Sub(l.answered)
	l.answered = now
	if silence < s.linkTimeout/2 {
		return nil
	}
	var ask []*transportLink
	for _, name := range s.order {
		o := s.links[name]
		if o.priority < l.priority {
			break
		}
		if o.pinged.After(o.answered) && s.mayPingLocked(o) {
			o.pinged = now
			ask = append(ask, o)
		}
	}
	return ask
}

// answersLocked reports whether what this side sends over l, a carrier the peer
// is heard on, is known to arrive: the peer has answered a ping on it within
// linkTimeout.
//
// An answer can be late without being lost. On a slow carrier it stands in line
// behind the data, ours on the way there or the peer's on the way back: Volga
// takes the 400 KB of a page at once, moves about 5 KB/s, and whatever is behind
// them arrives 80 s later. The peer's data tells one from the other. It chooses
// its carrier by the same rule, or at least by hearing us on it, so while its
// data keeps coming over l, what we send over l arrives. A direction that has
// died takes that data away as well, a link timeout later at most. This is
// believed for four link timeouts and no longer, because a peer whose user has
// pinned a carrier sends over it whatever it hears.
// Caller holds s.mu.
func (s *Session) answersLocked(l *transportLink, now time.Time) bool {
	if !s.peerKeepalive {
		return true // no ping was ever answered, on any carrier: a peer that predates them
	}
	if l.answered.IsZero() {
		return now.Before(l.trial)
	}
	late := now.Sub(l.answered)
	return late < s.linkTimeout ||
		late < 4*s.linkTimeout && now.Sub(l.data) < s.keepaliveInterval
}

// fitness ranks carriers for sending, the best first.
type fitness int

const (
	fitAnswers     fitness = iota // the peer answers our pings on it
	fitAnswersHeld                // it does, but the carrier cannot send for now (SendBlocker)
	fitHeard                      // the peer is heard on it, and nothing shows that it hears us
	fitHeardHeld                  // the same, and the carrier cannot send for now
	fitConnected                  // it is connected on this side, that is all
	fitNone
)

func (s *Session) fitnessLocked(l *transportLink, now time.Time) fitness {
	if !s.connectedLocked(l) {
		return fitNone
	}
	if now.Sub(l.lastHeard) >= s.linkTimeout {
		return fitConnected
	}
	fit := fitHeard
	if s.answersLocked(l, now) {
		fit = fitAnswers
	}
	if sendBlocked(l) {
		fit++
	}
	return fit
}

// chooseLocked returns the carriers to route through, in priority order: all of
// the best fitness there is. Caller holds s.mu.
func (s *Session) chooseLocked(now time.Time) ([]*transportLink, fitness) {
	if s.pinned != "" {
		// The user's choice: this carrier or nothing, so a test of one carrier is not carried by another.
		if l := s.links[s.pinned]; l != nil && s.connectedLocked(l) {
			return []*transportLink{l}, fitAnswers
		}
		return nil, fitNone
	}
	out, best := make([]*transportLink, 0, len(s.links)), fitNone
	for _, name := range s.order {
		l := s.links[name]
		fit := s.fitnessLocked(l, now)
		if fit < best {
			out, best = out[:0], fit
		}
		if fit == best && fit != fitNone {
			out = append(out, l)
		}
	}
	if best == fitHeard || best == fitHeardHeld {
		out = s.lastToAnswer(out)
	}
	return out, best
}

// lastToAnswer narrows carriers the peer is heard on, but answers on none of, to
// the ones that have answered last. A carrier that is only slow stopped answering
// when it was loaded, one that takes nothing of ours long before that, or it never
// answered at all; going by priority alone would pick the latter. Carriers are
// pinged keepaliveInterval apart, so half a linkTimeout covers those that went
// silent together.
func (s *Session) lastToAnswer(links []*transportLink) []*transportLink {
	var last time.Time
	for _, l := range links {
		if l.answered.After(last) {
			last = l.answered
		}
	}
	return slices.DeleteFunc(links, func(l *transportLink) bool {
		return last.Sub(l.answered) > s.linkTimeout/2
	})
}

// ---- pings ----

// mayPingLocked: with a carrier pinned only that one is pinged, the answers on the
// others would change nothing.
func (s *Session) mayPingLocked(l *transportLink) bool {
	return l.started && !l.dead && (s.pinned == "" || l.name == s.pinned)
}

// pingDueLocked reports whether it is time to ping l again: every
// keepaliveInterval, whether or not data is coming in, since that shows only that
// the peer gets through to us. The exit waits a little longer, so that the client
// is the first and the exit's ping goes with its answer (hearLocked). A ping left
// without an answer is repeated sooner:
//   - in a second when the peer has been heard on l since, because the data waits
//     only for an answer;
//   - in a few for one link timeout, so that some lost messages are not taken for a
//     carrier that takes nothing.
func (s *Session) pingDueLocked(l *transportLink, now time.Time) bool {
	wait := s.keepaliveInterval
	if s.exit {
		wait += wait / 5
	}
	if l.pinged.After(l.answered) {
		late := now.Sub(l.answered)
		switch {
		case l.lastHeard.After(l.pinged) && !s.answersLocked(l, now):
			wait = s.keepaliveInterval / 10
		case late > s.keepaliveInterval && late < s.linkTimeout:
			wait /= 4
		}
	}
	return now.Sub(l.pinged) >= wait
}

// duePingsLocked returns the carriers to ping now and notes the pings: those whose
// turn it is and those that have just connected. With them go the ones that have
// half of their wait behind them, so that before long all are pinged together: the
// radio of a phone wakes once and not for each.
// Caller holds s.mu and hands the result to ping once it does not.
func (s *Session) duePingsLocked(now time.Time) []*transportLink {
	if !s.ready || s.stopped {
		return nil
	}
	var due, along []*transportLink
	for _, name := range s.order {
		l := s.links[name]
		if !s.mayPingLocked(l) {
			continue
		}
		up := l.raw.IsConnected()
		if up && !l.up || s.pingDueLocked(l, now) {
			due = append(due, l)
		} else if now.Sub(l.pinged) >= s.keepaliveInterval/2 {
			along = append(along, l)
		}
		l.up = up
	}
	if len(due) == 0 {
		return nil
	}
	due = append(due, along...)
	for _, l := range due {
		l.pinged = now
	}
	return due
}

// hearLocked notes that the peer was heard on l, by a ping of its own or otherwise,
// and reports whether to ping l right now; that ping is noted too. It is time to when
//   - l is not known to take our messages and its next ping is due: the data waits
//     only for an answer on it;
//   - the peer pings and half of our interval is over: our ping then shares a message
//     with the answer, instead of waking the radio and taking a message of its own.
//
// Caller holds s.mu.
func (s *Session) hearLocked(l *transportLink, now time.Time, pinged bool) bool {
	l.lastHeard = now
	due := pinged && now.Sub(l.pinged) >= s.keepaliveInterval/2 ||
		!s.answersLocked(l, now) && s.pingDueLocked(l, now)
	if !due || !s.mayPingLocked(l) {
		return false
	}
	l.pinged = now
	return true
}

// beginLocked starts the choice over for a peer just agreed with, about whose side
// nothing is known yet, and returns the carriers to ping at once: the first answers
// decide where the data goes. Caller holds s.mu.
func (s *Session) beginLocked(now time.Time) []*transportLink {
	var first []*transportLink
	for _, name := range s.order {
		l := s.links[name]
		l.linkProof = linkProof{}
		if s.mayPingLocked(l) {
			l.try(now, s.trialTime())
			first = append(first, l)
		}
	}
	s.route.begin(now.Add(s.keepaliveInterval))
	return first
}

// trialTime is how long a carrier that has just come up may go without an answer:
// 3 s, several round trips of a slow carrier, and not long enough to matter when it
// turns out to take nothing. Not longer than the link timeout, which is short in tests.
func (s *Session) trialTime() time.Duration { return min(3*time.Second, s.linkTimeout) }

func (s *Session) ping(links []*transportLink) {
	for _, l := range links {
		if err := s.sendControlVia(l, control.SubtypeLinkPing, nil); err != nil {
			utils.Debugf("[SESSION] LinkPing via %q: %v", l.name, err)
		} else {
			utils.Debugf("[SESSION] LinkPing -> %q", l.name)
		}
	}
}

// ---- the journal ----

// The journal gets routeBurst lines about changes of carrier at once and then one
// every routeEvery: a carrier that comes and goes must not fill it.
const (
	routeBurst = 6
	routeEvery = time.Minute
)

// routeLog is what the journal knows of where the data goes.
type routeLog struct {
	quiet  time.Time        // nothing is written before, see routeLineLocked
	top    []*transportLink // the carriers data goes over
	proven bool             // and whether the peer answers there

	missed int // changes left out since the last line
	lines  int // how many may be written now
	filled time.Time
}

func (r *routeLog) begin(quiet time.Time) { r.quiet, r.top = quiet, nil }

// spend takes one from the lines that may be written.
func (r *routeLog) spend(now time.Time) bool {
	if n := int(now.Sub(r.filled) / routeEvery); r.filled.IsZero() || r.lines+n >= routeBurst {
		r.lines, r.filled = routeBurst, now
	} else {
		r.lines, r.filled = r.lines+n, r.filled.Add(time.Duration(n)*routeEvery)
	}
	if r.lines == 0 {
		return false
	}
	r.lines--
	return true
}

// routeLineLocked looks where the data goes and returns the line for the journal
// when that has changed: from where, to where and why. "" when there is nothing to
// write.
//
// A peer that goes silent altogether, like a phone falling asleep, is no change of
// carrier: where the data would go then is a guess. But its carriers fall silent one
// after another, and come back like that, as they come up at the start. So a carrier
// the peer was not heard on lately is no news, and neither is anything in the first
// keepaliveInterval of a session or after a silence.
// Caller holds s.mu.
func (s *Session) routeLineLocked(now time.Time) string {
	r := &s.route
	if !s.ready || s.stopped {
		return ""
	}
	links, fit := s.chooseLocked(now)
	if fit >= fitConnected {
		r.quiet = now.Add(s.keepaliveInterval)
		return ""
	}
	was, top, proven := r.top, topLinks(links), fit < fitHeard
	from, to := routeNames(was), routeNames(top)
	changed, better := from != to || proven != r.proven, proven && !r.proven
	if changed && s.pinned == "" && now.Sub(links[0].lastHeard) > s.linkTimeout/2 {
		r.quiet = now.Add(s.keepaliveInterval)
	}
	if !changed && r.missed == 0 || now.Before(r.quiet) {
		return ""
	}
	r.top, r.proven = top, proven
	if !r.spend(now) {
		if changed {
			r.missed++
		}
		return ""
	}
	line := "data goes over " + to
	if from != to && from != "" {
		line = "data moves from " + from + " to " + to
	}
	why := s.routeReasonsLocked(was, top, now)
	switch {
	case s.pinned != "":
		why = []string{"it was picked by hand"}
	case !proven:
		why = append(why, "the peer answers our pings on no carrier")
	case from != "" && (better || len(why) == 0):
		why = append(why, to+" works now")
	}
	if len(why) > 0 {
		line += ": " + strings.Join(why, "; ")
	}
	if r.missed > 0 {
		line += fmt.Sprintf(" (%d more changes not shown)", r.missed)
		r.missed = 0
	}
	return line
}

// routeReasonsLocked says what is wrong with each carrier that would come before
// top, and with each of was, where the data went until now.
func (s *Session) routeReasonsLocked(was, top []*transportLink, now time.Time) []string {
	var why []string
	for _, l := range was {
		if s.links[l.name] == nil {
			why = append(why, fmt.Sprintf("%q was removed", l.name))
		}
	}
	for _, name := range s.order {
		l := s.links[name]
		if slices.Contains(top, l) || l.priority <= top[0].priority && !slices.Contains(was, l) {
			continue
		}
		if w := s.whyNotLocked(l, now); w != "" {
			why = append(why, fmt.Sprintf("%q %s", name, w))
		}
	}
	return why
}

// whyNotLocked says what keeps the data off l, "" for nothing.
func (s *Session) whyNotLocked(l *transportLink, now time.Time) string {
	ago := func(t time.Time) string { return now.Sub(t).Round(time.Second).String() }
	switch {
	case !s.connectedLocked(l):
		return "is not connected"
	case l.lastHeard.IsZero():
		return "is silent"
	case !s.heardLocked(l):
		return "is silent for " + ago(l.lastHeard)
	case !s.answersLocked(l, now) && l.answered.IsZero():
		return "brings the peer's messages, but no ping of ours was answered on it"
	case !s.answersLocked(l, now):
		return "brings the peer's messages, but has not answered our pings for " + ago(l.answered)
	case sendBlocked(l):
		return "is refused by its service for now"
	}
	return ""
}

func routeNames(links []*transportLink) string {
	names := make([]string, len(links))
	for i, l := range links {
		names[i] = fmt.Sprintf("%q", l.name)
	}
	return strings.Join(names, " and ")
}
