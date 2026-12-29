package yandex

import (
	"errors"
	"sync"

	"github.com/pion/webrtc/v4"
)

// telemostCall is what one sign-in to the call has put to work: its media
// connections and the loops that feed them. A lane signs in again whenever its
// socket comes back, on a phone after every change of the network, and makes all of
// it anew. What the sign-in before had must end then: left alone, its loops go on
// sending filler beside the new ones, a hundred ticks a second each, and its
// connections keep their sockets and their memory.
type telemostCall struct {
	done  chan struct{} // closed when the call is over
	ready chan struct{} // filled when the publisher connects, see runPublisherKeepalive

	mu         sync.Mutex
	publisher  *webrtc.PeerConnection
	subscriber *webrtc.PeerConnection
}

var errCallOver = errors.New("the call is over")

// publishedStream is the video a sign-in sends to the call. It is replaced in one
// piece: the callbacks of the sign-in before may still look at it by then.
type publishedStream struct {
	track    *TelemostTrack
	plan     *videoTrackPlan
	mid      string
	ridExtID int
}

// beginCall ends the sign-in before and opens the next. It returns nil when the
// transport has been stopped. Called on the socket's goroutine, like everything
// that uses publisherPC and subscriberPC.
func (t *TelemostTransport) beginCall() *telemostCall {
	t.callMu.Lock()
	defer t.callMu.Unlock()
	if t.call != nil {
		go t.call.end() // closing can take a while when the network is gone
	}
	t.call, t.publisherPC, t.subscriberPC = nil, nil, nil
	if t.IsRunning() {
		t.call = &telemostCall{done: make(chan struct{}), ready: make(chan struct{}, 1)}
	}
	return t.call
}

// currentCall returns the call of the last sign-in, nil when there is none.
func (t *TelemostTransport) currentCall() *telemostCall {
	t.callMu.Lock()
	defer t.callMu.Unlock()
	return t.call
}

// endCall ends the last sign-in for good. Stop calls it once IsRunning says no, so
// that no other can begin.
func (t *TelemostTransport) endCall() {
	t.callMu.Lock()
	call := t.call
	t.call = nil
	t.callMu.Unlock()
	if call != nil {
		call.end()
	}
}

func (c *telemostCall) isOver() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// publishes and subscribes give the call a media connection to close with it. The
// one it had there before is closed; pc is, when the call is over.
func (c *telemostCall) publishes(pc *webrtc.PeerConnection) error  { return c.hold(&c.publisher, pc) }
func (c *telemostCall) subscribes(pc *webrtc.PeerConnection) error { return c.hold(&c.subscriber, pc) }

func (c *telemostCall) hold(place **webrtc.PeerConnection, pc *webrtc.PeerConnection) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isOver() {
		_ = pc.Close()
		return errCallOver
	}
	if *place != nil {
		_ = (*place).Close()
	}
	*place = pc
	return nil
}

// connections returns the media connections of the call, nil for one it does not
// have.
func (c *telemostCall) connections() (publisher, subscriber *webrtc.PeerConnection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.publisher, c.subscriber
}

func (c *telemostCall) end() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isOver() {
		return
	}
	close(c.done)
	for _, pc := range []*webrtc.PeerConnection{c.publisher, c.subscriber} {
		if pc != nil {
			_ = pc.Close()
		}
	}
}
