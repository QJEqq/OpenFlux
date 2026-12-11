package transport

import (
	"context"
	"testing"
	"time"
)

func TestRateBrakeCutsHoldsAndRecovers(t *testing.T) {
	b := &RateBrake{}
	now := time.Now()
	for i := 0; i < 50; i++ { // 50 messages in the last second
		b.record(now.Add(-time.Duration(49-i) * 10 * time.Millisecond))
	}
	if rate, cut := b.Hit(now); !cut || rate != 35 { // 70 % of 50
		t.Fatalf("after a refusal: rate %v cut %v, want 35 true", rate, cut)
	}
	if !b.hold.Equal(now.Add(brakeHold)) {
		t.Fatalf("hold = %v, want %v", b.hold.Sub(now), brakeHold)
	}
	if rate, cut := b.Hit(now.Add(500 * time.Millisecond)); cut || rate != 35 {
		t.Fatalf("a refusal during the hold cut again: %v %v", rate, cut)
	}
	if rate, _ := b.Hit(now.Add(2 * time.Second)); rate > 0.7*35 {
		t.Fatalf("a second refusal did not cut below 70 %% of 35: %v", rate)
	}
}

func TestRateBrakePacesAfterAHit(t *testing.T) {
	b := &RateBrake{}
	b.Hit(time.Now()) // nothing sent before: the floor rate
	b.mu.Lock()
	b.hold = time.Now() // skip the hold for the test
	b.mu.Unlock()
	ctx := context.Background()
	began := time.Now()
	for i := 0; i < 4; i++ {
		if !b.Wait(ctx) {
			t.Fatal("Wait failed")
		}
	}
	// brakeMinRate = 2/s with a burst of 2: the last two wait ~0.5 s each.
	if took := time.Since(began); took < 700*time.Millisecond {
		t.Fatalf("4 messages at 2/s went in %v", took)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if b.Wait(cctx) {
		t.Fatal("Wait went on with its context done")
	}
}

// A tuned brake (the boards' one) cuts harder, holds longer, waits longer
// before it grows back, grows slower and lets go at its own rate.
func TestRateBrakeTuning(t *testing.T) {
	b := &RateBrake{Tuning: BrakeTuning{Hold: 2 * time.Second, Keep: 0.5, Calm: 30 * time.Second,
		RaiseEvery: 2 * time.Second, MinRate: 3, OffRate: 25}}
	now := time.Now()
	for i := 0; i < 20; i++ { // 20 messages in the last second
		b.record(now.Add(-time.Duration(19-i) * 40 * time.Millisecond))
	}
	if rate, cut := b.Hit(now); !cut || rate != 10 { // half of 20
		t.Fatalf("after a refusal: rate %v cut %v, want 10 true", rate, cut)
	}
	if !b.Holding(now.Add(1900*time.Millisecond)) || b.Holding(now.Add(2*time.Second)) {
		t.Fatalf("hold = %v, want 2s", b.hold.Sub(now))
	}
	if _, cut := b.Hit(now.Add(time.Second)); cut {
		t.Fatal("a refusal during the hold cut again")
	}
	if rate, _ := b.Hit(now.Add(3 * time.Second)); rate != 3 { // nothing sent since: the floor
		t.Fatalf("a refusal with nothing sent: rate %v, want the floor 3", rate)
	}

	// Growth: none before Calm, then one message a second per RaiseEvery.
	ctx := context.Background()
	b.mu.Lock()
	b.rate, b.hold, b.lastHit, b.lastRaise = 10, time.Time{}, time.Now().Add(-29*time.Second), time.Now().Add(-time.Minute)
	b.last, b.tokens = time.Now(), 5 // a full bucket: no Wait below has to wait
	b.mu.Unlock()
	b.Wait(ctx)
	if r := b.Rate(); r != 10 {
		t.Fatalf("grew before the calm: %v", r)
	}
	b.mu.Lock()
	b.lastHit = time.Now().Add(-31 * time.Second)
	b.mu.Unlock()
	b.Wait(ctx)
	b.Wait(ctx)
	if r := b.Rate(); r != 11 {
		t.Fatalf("after the calm: rate %v, want one step to 11", r)
	}
	b.mu.Lock()
	b.rate, b.lastRaise = 24.5, time.Now().Add(-2*time.Second)
	b.mu.Unlock()
	b.Wait(ctx)
	if r := b.Rate(); r != 0 {
		t.Fatalf("grown past OffRate: rate %v, want 0 (off)", r)
	}
}

// Delay says how long Wait would hold a message, and takes nothing itself.
func TestRateBrakeDelayTakesNothing(t *testing.T) {
	var b RateBrake
	now := time.Now()
	if d := b.Delay(now); d != 0 {
		t.Fatalf("not braked: Delay %v", d)
	}
	b.Hit(now) // nothing sent yet: the floor of 2 a second, after a 1 s hold
	if d := b.Delay(now); d != time.Second {
		t.Fatalf("in the hold: Delay %v, want 1s", d)
	}
	after := now.Add(time.Second)
	for i := 0; i < 3; i++ {
		if d := b.Delay(after); d != 500*time.Millisecond {
			t.Fatalf("look %d after the hold: Delay %v, want 500ms (a message at 2 a second)", i+1, d)
		}
	}
	if d := b.Delay(after.Add(500 * time.Millisecond)); d != 0 {
		t.Fatalf("once the message's time came: Delay %v", d)
	}
}

func TestZeroRateBrakeDoesNotPace(t *testing.T) {
	var b RateBrake
	began := time.Now()
	for i := 0; i < 1000; i++ {
		b.Wait(context.Background())
	}
	if took := time.Since(began); took > 200*time.Millisecond {
		t.Fatalf("1000 unbraked messages took %v", took)
	}
}
