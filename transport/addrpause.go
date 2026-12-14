package transport

import (
	"context"
	"encoding/binary"
	"sync"
	"time"
)

// AddressPause is the quiet every process of this host keeps once a service has
// refused something for the host's address asking too often, where asking again
// at once only keeps the refusals coming: nobody asks for Min, then one at a
// time, Step apart, so that the rest hear the answer before their own turn.
// Refused again, all are quiet for half as long again, up to Max; the first
// request taken ends it. Like AddressGate's budget it belongs to the address,
// so the host's processes share it through File. Without File (or where the
// file cannot be locked) it is this process's alone.
type AddressPause struct {
	Min, Max time.Duration
	Step     time.Duration
	File     string

	mu sync.Mutex
	st pauseState
}

// pauseLook is how often the ones who wait see whether somebody has been let
// in meanwhile: the quiet can be half an hour long.
const pauseLook = 15 * time.Second

type pauseState struct {
	until time.Time     // nobody asks before this
	next  time.Time     // nor before this: one has just asked, and is yet to be answered
	pause time.Duration // how long the quiet is; 0: none
}

// Refused takes a refusal at now and returns when the quiet that follows ends:
// a new one, or the one already on if the refused request was sent before it.
func (p *AddressPause) Refused(now time.Time) (until time.Time) {
	p.update(now, func(st *pauseState) {
		if !now.Before(st.until) {
			st.pause = min(max(st.pause*3/2, p.Min), p.Max)
			st.until = now.Add(st.pause)
		}
		until = st.until
	})
	return until
}

// Taken ends the quiet: the service has taken a request of this address.
func (p *AddressPause) Taken() {
	p.update(time.Now(), func(st *pauseState) { st.pause, st.until = 0, time.Unix(0, 0) })
}

// Until is when the quiet now on ends, the zero time if there is none.
func (p *AddressPause) Until() (until time.Time) {
	now := time.Now()
	p.update(now, func(st *pauseState) {
		if now.Before(st.until) {
			until = st.until
		}
	})
	return until
}

// Wait returns when the caller may ask: at once if the last request was taken,
// else in its turn after the quiet. False if ctx ended first.
func (p *AddressPause) Wait(ctx context.Context) bool {
	for waited := false; ; waited = true {
		var d time.Duration
		now := time.Now()
		p.update(now, func(st *pauseState) {
			if d = max(st.until.Sub(now), st.next.Sub(now)); d <= 0 && (waited || st.pause > 0) {
				st.next = now.Add(p.Step)
			}
		})
		if d <= 0 {
			return ctx.Err() == nil
		}
		t := time.NewTimer(min(d, pauseLook))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return false
		}
	}
}

// update runs f on the state, the one in the file if there is one.
func (p *AddressPause) update(now time.Time, f func(*pauseState)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var b [24]byte
	fh := openShared(p.File)
	if fh != nil {
		defer closeShared(fh)
		if n, _ := fh.ReadAt(b[:], 0); n == len(b) {
			p.st = pauseState{
				until: time.Unix(0, int64(binary.BigEndian.Uint64(b[:]))),
				next:  time.Unix(0, int64(binary.BigEndian.Uint64(b[8:]))),
				pause: time.Duration(binary.BigEndian.Uint64(b[16:])),
			}
		}
	}
	// Further off than it can be, the clock was set back; long past, nobody has
	// asked since. Either way it says nothing about now.
	stale := func(t time.Time, most time.Duration) bool {
		left := t.Sub(now)
		return left > most || left < -p.Max
	}
	if stale(p.st.until, p.Max) {
		p.st.pause, p.st.until = 0, time.Unix(0, 0)
	}
	if stale(p.st.next, p.Step) {
		p.st.next = time.Unix(0, 0)
	}
	f(&p.st)
	if fh != nil {
		binary.BigEndian.PutUint64(b[:], uint64(p.st.until.UnixNano()))
		binary.BigEndian.PutUint64(b[8:], uint64(p.st.next.UnixNano()))
		binary.BigEndian.PutUint64(b[16:], uint64(p.st.pause))
		_, _ = fh.WriteAt(b[:], 0)
	}
}
