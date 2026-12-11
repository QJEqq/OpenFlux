package transport

import (
	"context"
	"sync"
	"time"
)

// RateBrake paces the messages a carrier sends through somebody else's
// service once that service has refused one for coming too often. Such limits
// belong to the address, not to a room or a socket: live (2026-11-17)
// cups.online refused every room of an address within 50 ms of the others
// (429), and Avito three rooms at once (ERR_ACTION_RATE_LIMITED). Unpaced,
// the refused messages come back as retransmissions that only keep the limit
// up (38 % of all cups messages); backing off by doubling pauses starves the
// carrier under a limit that is a steady rate. So, on a refusal: everyone
// holds for brakeHold and the rate drops to 70 % of what was being sent
// (multiplicative decrease); after brakeCalm without one it grows by a
// message a second each second (additive increase), and at brakeOffRate the
// pacing stops. Tuning changes those numbers for a service that should be
// braked harder. The zero RateBrake does not pace until its first Hit.
type RateBrake struct {
	// Tuning is how hard the brake cuts and how slowly it lets go; the zero
	// value is the default above. Set it before the first Hit.
	Tuning BrakeTuning

	mu        sync.Mutex
	rate      float64 // messages a second; 0: not pacing
	tokens    float64
	last      time.Time // tokens were last added
	hold      time.Time // no message before this
	lastHit   time.Time
	lastRaise time.Time
	sent      []time.Time // sends within the last second, oldest first
}

// BrakeTuning is how a RateBrake cuts and lets go. A zero field keeps the
// default, the one cups.online and Avito are braked with.
type BrakeTuning struct {
	Hold       time.Duration // nothing goes for this long after a refusal (brakeHold)
	Keep       float64       // the share of the refused rate kept after it, in (0, 1) (brakeKeep)
	Calm       time.Duration // the rate grows only this long after the last refusal (brakeCalm),
	RaiseEvery time.Duration // by a message a second at most this often (brakeRaiseEvery)
	MinRate    float64       // a cut never goes below this (brakeMinRate)
	OffRate    float64       // the pacing stops once the rate grows to this (brakeOffRate)
}

const (
	brakeHold       = time.Second
	brakeKeep       = 0.7
	brakeMinRate    = 2.0
	brakeCalm       = 3 * time.Second
	brakeRaiseEvery = time.Second
	brakeOffRate    = 200.0
)

func (t BrakeTuning) hold() time.Duration {
	if t.Hold > 0 {
		return t.Hold
	}
	return brakeHold
}

func (t BrakeTuning) keep() float64 {
	if t.Keep > 0 && t.Keep < 1 {
		return t.Keep
	}
	return brakeKeep
}

func (t BrakeTuning) minRate() float64 {
	if t.MinRate > 0 {
		return t.MinRate
	}
	return brakeMinRate
}

func (t BrakeTuning) calm() time.Duration {
	if t.Calm > 0 {
		return t.Calm
	}
	return brakeCalm
}

func (t BrakeTuning) raiseEvery() time.Duration {
	if t.RaiseEvery > 0 {
		return t.RaiseEvery
	}
	return brakeRaiseEvery
}

func (t BrakeTuning) offRate() float64 {
	if t.OffRate > 0 {
		return t.OffRate
	}
	return brakeOffRate
}

// Hit takes a refusal. It returns the rate now kept and whether this refusal
// cut it (false for one of the same burst, during the hold).
func (b *RateBrake) Hit(now time.Time) (rate float64, cut bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Before(b.hold) {
		return b.rate, false
	}
	b.prune(now)
	keep := b.Tuning.keep()
	r := keep * float64(len(b.sent))
	if b.rate > 0 {
		r = min(r, keep*b.rate)
	}
	b.rate = max(r, b.Tuning.minRate())
	b.tokens = 0
	b.last = now.Add(b.Tuning.hold())
	b.hold = now.Add(b.Tuning.hold())
	b.lastHit, b.lastRaise = now, now
	return b.rate, true
}

// Rate is the rate kept now, 0 when not pacing.
func (b *RateBrake) Rate() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rate
}

// Holding reports whether a refusal holds every message back at now.
func (b *RateBrake) Holding(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return now.Before(b.hold)
}

// Delay is how long Wait would hold a message at now, taking nothing: for a
// sender that waits for its slot before it builds the message (SendPacer).
// It leaves out the raise Wait may make, so it is never shorter than Wait's.
func (b *RateBrake) Delay(now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case now.Before(b.hold):
		return b.hold.Sub(now)
	case b.rate == 0:
		return 0
	}
	tokens := min(max(2, b.rate/2), b.tokens+now.Sub(b.last).Seconds()*b.rate)
	if tokens >= 1 {
		return 0
	}
	return time.Duration((1 - tokens) / b.rate * float64(time.Second))
}

// Wait blocks until a message may go; false when ctx ended first.
func (b *RateBrake) Wait(ctx context.Context) bool {
	for {
		b.mu.Lock()
		now := time.Now()
		var d time.Duration
		switch {
		case now.Before(b.hold):
			d = b.hold.Sub(now)
		case b.rate == 0:
			b.record(now)
			b.mu.Unlock()
			return ctx.Err() == nil
		default:
			if now.Sub(b.lastHit) >= b.Tuning.calm() && now.Sub(b.lastRaise) >= b.Tuning.raiseEvery() {
				b.rate++
				b.lastRaise = now
				if b.rate >= b.Tuning.offRate() {
					b.rate = 0
					b.record(now)
					b.mu.Unlock()
					return ctx.Err() == nil
				}
			}
			burst := max(2, b.rate/2)
			b.tokens = min(burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
			b.last = now
			if b.tokens >= 1 {
				b.tokens--
				b.record(now)
				b.mu.Unlock()
				return ctx.Err() == nil
			}
			d = time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		}
		b.mu.Unlock()
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return false
		}
	}
}

// record notes a send, for the rate a refusal cuts down from. Called with b.mu.
func (b *RateBrake) record(now time.Time) {
	b.prune(now)
	b.sent = append(b.sent, now)
}

func (b *RateBrake) prune(now time.Time) {
	i := 0
	for i < len(b.sent) && now.Sub(b.sent[i]) > time.Second {
		i++
	}
	b.sent = b.sent[i:]
}
