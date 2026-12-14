package transport

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// While a service refuses the address, one of its askers tries per quiet, and
// the quiet grows to its maximum; once something is taken the others follow a
// step apart. The same whether they are one process or several on one file.
func TestAddressPauseLetsOneAsk(t *testing.T) {
	for name, shared := range map[string]bool{"one process": false, "processes of one host": true} {
		t.Run(name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "pause")
			synctest.Test(t, func(t *testing.T) {
				const askers = 8
				const answer = 300 * time.Millisecond // of the service
				begin := time.Now()
				takes := begin.Add(50 * time.Second)
				p := &AddressPause{Min: 10 * time.Second, Max: 20 * time.Second, Step: time.Second}
				asked := make(chan time.Duration, 100)
				for range askers {
					p := p
					if shared {
						p = &AddressPause{Min: p.Min, Max: p.Max, Step: p.Step, File: file}
					}
					go func() {
						for p.Wait(t.Context()) {
							at := time.Now()
							asked <- at.Sub(begin)
							time.Sleep(answer)
							if at.After(takes) {
								p.Taken()
								return
							}
							p.Refused(time.Now())
						}
					}()
				}
				time.Sleep(3 * time.Minute)
				synctest.Wait()
				close(asked)
				var got []time.Duration
				for d := range asked {
					got = append(got, d)
				}
				// All at once; after 10, 15 and 20 s of quiet and the answer
				// before each, one; the one at 66.2 s is taken, the rest follow.
				want := make([]time.Duration, askers)
				for _, ms := range []int{10300, 25600, 45900, 66200, 67200, 68200, 69200, 70200, 71200, 72200, 73200} {
					want = append(want, time.Duration(ms)*time.Millisecond)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("asked at %v, want %v", got, want)
				}
			})
		})
	}
}

// The quiet can be half an hour long, and somebody may be let in long before
// its end: the ones who wait see that soon. And after a refusal the ones who
// come when the quiet is over take turns too, though they have not waited.
func TestAddressPauseEndsForThoseWhoWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &AddressPause{Min: 30 * time.Minute, Max: 30 * time.Minute, Step: time.Second}
		p.Refused(time.Now())
		begin, done := time.Now(), make(chan time.Duration, 3)
		for range 3 {
			go func() { p.Wait(t.Context()); done <- time.Since(begin) }()
		}
		time.Sleep(5 * time.Minute)
		p.Taken()
		for range 3 {
			if d := <-done; d > 5*time.Minute+pauseLook+3*time.Second {
				t.Errorf("waited %v, though another was let in after 5m", d)
			}
		}

		time.Sleep(time.Minute)
		p.Refused(time.Now())
		time.Sleep(31 * time.Minute)
		begin = time.Now()
		for i := range 3 {
			if p.Wait(t.Context()); time.Since(begin) != time.Duration(i)*time.Second {
				t.Errorf("asker %d after the quiet went at %v, want a step after the one before", i+1, time.Since(begin))
			}
		}
		p.Taken()
		time.Sleep(2 * time.Second) // the last of them has had its step
		begin = time.Now()
		for range 3 {
			p.Wait(t.Context())
		}
		if d := time.Since(begin); d != 0 {
			t.Errorf("three askers took %v though nothing is refused", d)
		}
	})
}

func TestAddressPauseIsSharedAndForgotten(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pause")
	synctest.Test(t, func(t *testing.T) {
		newPause := func() *AddressPause {
			return &AddressPause{Min: 10 * time.Second, Max: time.Minute, Step: time.Second, File: file}
		}
		a, b := newPause(), newPause()
		if !b.Until().IsZero() {
			t.Fatal("a quiet before any refusal")
		}
		until := a.Refused(time.Now())
		if d := time.Until(until); d != 10*time.Second || !b.Until().Equal(until) || !b.Refused(time.Now()).Equal(until) {
			t.Fatalf("refused, one process is quiet for %v, the other for %v", d, time.Until(b.Until()))
		}

		// Stopped meanwhile, Wait says so.
		ctx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if was := time.Now(); b.Wait(ctx) || time.Since(was) != time.Second {
			t.Fatalf("stopped after a second, Wait returned after %v", time.Since(was))
		}

		b.Taken()
		if was := time.Now(); !a.Wait(t.Context()) || time.Since(was) != 0 {
			t.Fatalf("still quiet for %v after one request was taken", time.Since(was))
		}

		// The next refusal starts over, and so does one long after the last
		// quiet, which nobody lived to see the end of.
		for range 2 {
			if d := time.Until(a.Refused(time.Now())); d != 10*time.Second {
				t.Fatalf("quiet for %v, want to start from 10s", d)
			}
			time.Sleep(10*time.Second + 2*time.Minute)
		}
		// A quiet from before the clock was set back does not hold anyone.
		a.Refused(time.Now().Add(time.Hour))
		if was := time.Now(); !b.Wait(t.Context()) || time.Since(was) != 0 {
			t.Fatalf("waited %v for a time that is an hour off", time.Since(was))
		}
	})
}
