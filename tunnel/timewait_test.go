package tunnel

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
)

// Every stack that forwards connections keeps TIME-WAIT shorter than the wait
// before a SYN is sent again, PacketTunnel's (iPhone) too.
func TestForwardingStacksKeepTimeWaitShort(t *testing.T) {
	if tcpTimeWait >= tcp.InitialRTO {
		t.Fatalf("TIME-WAIT %s: a SYN repeated after %s would still find it", tcpTimeWait, tcp.InitialRTO)
	}
	_, b := newTransportPair()
	exit := NewTCPTunnelMode(b, true, ExitModeL4)
	defer exit.Close()
	pt := NewPacketTunnel(nil, 1500)
	defer pt.Close()
	sn := NewStreamNetDialer(nil)
	for name, s := range map[string]*stack.Stack{"exit": exit.gvisorStack, "PacketTunnel": pt.stack, "StreamNet": sn.stack} {
		var tw tcpip.TCPTimeWaitTimeoutOption
		if err := s.TransportProtocolOption(tcp.ProtocolNumber, &tw); err != nil || time.Duration(tw) != tcpTimeWait {
			t.Errorf("%s: TIME-WAIT %s, %v; want %s", name, time.Duration(tw), err, tcpTimeWait)
		}
	}
}

// openTwiceFromOnePort opens two connections one after the other from the
// same local port of the client stack s to the same address: a client whose
// random port pick lands on a port it has just used. Each time the far side
// sends one byte and closes first, as a site answering "Connection: close"
// does, so the stack that forwards the connection closes first too and keeps
// the four addresses in TIME-WAIT. The second connection must open all the
// same, within a SYN retransmission or two.
func openTwiceFromOnePort(t *testing.T, s *stack.Stack, to tcpip.FullAddress) {
	t.Helper()
	from := tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{10, 10, 10, 2}), Port: 40000}
	for i := 1; i <= 2; i++ {
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		var c net.Conn
		var err error
		for {
			c, err = gonet.DialTCPWithBind(ctx, s, from, to, ipv4.ProtocolNumber)
			// The connection before may hold the port a moment longer.
			if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "port is in use") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		if err != nil {
			t.Fatalf("connection %d from port %d: %v after %s", i, from.Port, err, time.Since(start).Round(time.Millisecond))
		}
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		got, err := io.ReadAll(c)
		_ = c.Close()
		if err != nil || string(got) != "x" {
			t.Fatalf("connection %d: read %q, %v", i, got, err)
		}
	}
}

// The exit keeps a connection the site closed in TIME-WAIT. A new connection
// from the same client port must still get through it.
func TestExitOpensAConnectionFromAPortJustClosed(t *testing.T) {
	localIP := testLANIPv4(t)
	site, err := net.Listen("tcp4", net.JoinHostPort(localIP.String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	defer site.Close()
	go func() {
		for {
			c, err := site.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("x"))
			_ = c.Close()
		}
	}()

	a, b := newTransportPair()
	exit := NewTCPTunnelMode(b, true, ExitModeL4)
	defer exit.Close()
	client := NewTCPTunnelMode(a, false, ExitModeL4)
	defer client.Close()

	ip := localIP.To4()
	openTwiceFromOnePort(t, client.gvisorStack, tcpip.FullAddress{
		NIC: 1, Addr: tcpip.AddrFrom4([4]byte{ip[0], ip[1], ip[2], ip[3]}), Port: uint16(site.Addr().(*net.TCPAddr).Port),
	})
}

// The same on a phone's StreamNet, whose apps pick their own ports.
func TestStreamNetOpensAConnectionFromAPortJustClosed(t *testing.T) {
	sn := NewStreamNetDialer(func(context.Context, string, int) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			_, _ = b.Write([]byte("x"))
			_ = b.Close()
		}()
		return a, nil
	})
	if err := sn.Start(); err != nil {
		t.Fatal(err)
	}
	dev := NewTCPTunnelMode(&deviceLink{n: sn}, false, ExitModeL4)
	t.Cleanup(func() { dev.Close(); sn.Stop() })

	openTwiceFromOnePort(t, dev.gvisorStack, tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4([4]byte{203, 0, 113, 9}), Port: 443})
}
