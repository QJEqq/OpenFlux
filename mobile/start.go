package mobile

import (
	"errors"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// Bringing a channel up can take long when something is wrong with it: the
// carriers sign in one after another, each with its own timeout, and then the
// exit gets twenty seconds to answer the handshake. Whoever asked for the
// channel may have changed their mind by then - picked another server, or
// switched the tunnel off - and must not have to sit that out.

// errStartCancelled is what a start ends with when it was told to give up.
var errStartCancelled = errors.New("запуск отменён")

// stopWait is how long Stop waits for the carriers. A healthy one is gone in
// milliseconds; one in the middle of a sign-in, or saying goodbye over a dead
// network, takes seconds and finishes without us.
const stopWait = time.Second

// pendingStart is a start that has not returned yet. cancelled is closed when
// it should give up.
type pendingStart struct {
	cancelled chan struct{}
}

// CancelStart makes a StartSocks* that is still at work return at once, with an
// error. It does nothing when none is, and leaves a channel that is already up
// alone: taking that one down is Stop's job.
func CancelStart() {
	client.mu.Lock()
	defer client.mu.Unlock()
	client.cancelStartLocked()
}

// cancelStartLocked tells the start at work, if any, to give up, and frees the
// client for the next one.
func (c *packetClient) cancelStartLocked() {
	if c.starting == nil {
		return
	}
	close(c.starting.cancelled)
	c.starting = nil
	c.running = false
}

// beginStart claims the client for a start, or returns nil when it is taken.
func (c *packetClient) beginStart() *pendingStart {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running {
		return nil
	}
	c.running = true
	c.logs = nil
	c.starting = &pendingStart{cancelled: make(chan struct{})}
	return c.starting
}

// failStart gives the client back after a start that did not work out. One that
// was cancelled has nothing to give back: the client may be the next one's.
func (c *packetClient) failStart(p *pendingStart) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.starting == p {
		c.starting = nil
		c.running = false
	}
}

// finishStart has install hand the client what came up. It returns false, with
// nothing installed, when the start was cancelled at the last moment.
func (c *packetClient) finishStart(p *pendingStart, install func()) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.starting != p {
		return false
	}
	c.starting = nil
	install()
	return true
}

func (p *pendingStart) isCancelled() bool {
	select {
	case <-p.cancelled:
		return true
	default:
		return false
	}
}

// run starts trans and waits for it, but no longer than until the start is
// cancelled. A carrier cannot be interrupted in the middle of its sign-in, so
// trans may still be starting then: the caller has it stopped, see abandon.
func (p *pendingStart) run(trans transport.Transport) error {
	if p.isCancelled() {
		return errStartCancelled
	}
	started := make(chan error, 1)
	go func() { started <- trans.Start() }()
	select {
	case err := <-started:
		return err
	case <-p.cancelled:
		return errStartCancelled
	}
}

// abandon stops trans without waiting for it.
func abandon(trans transport.Transport) { stopWithin(trans, 0) }

// stopWithin stops trans and waits for that, but not longer than wait.
func stopWithin(trans transport.Transport, wait time.Duration) {
	stopped := make(chan struct{})
	utils.SafeGo("mobile.stop", func() {
		defer close(stopped)
		_ = trans.Stop()
	})
	if wait <= 0 {
		return
	}
	select {
	case <-stopped:
	case <-time.After(wait):
		utils.Debugf("[ANDROID] the transport is still stopping after %v, not waiting for it", wait)
	}
}
