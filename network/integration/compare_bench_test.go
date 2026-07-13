//go:build linux && amd64

package integration

import (
	"gopoll/network/connection"
	"context"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
	gnet "github.com/panjf2000/gnet/v2"

	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/server"
)

// freePort probes an ephemeral TCP port by binding to :0, reading the assigned
// port, then closing the listener so the server-under-test can rebind to it.
// The brief close→rebind window is acceptable for a benchmark.
func freePort(t testing.TB) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// --- gnet echo server ---

type gnetEcho struct {
	gnet.BuiltinEventEngine
}

func (e *gnetEcho) OnTraffic(c gnet.Conn) (gnet.Action) {
	buf, _ := c.Next(c.InboundBuffered())
	_, _ = c.Write(buf)
	return 0
}

func startGnetEcho(b *testing.B, port int) {
	b.Helper()
	addr := "tcp://127.0.0.1:" + strconv.Itoa(port)
	go func() {
		_ = gnet.Run(&gnetEcho{}, addr, gnet.WithNumEventLoop(1))
	}()
}

// --- netpoll echo server ---

func startNetpollEcho(b *testing.B, port int) net.Listener {
	b.Helper()
	netpoll.Initialize()
	_ = netpoll.DisableGopool()
	ln, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		b.Fatalf("netpoll listen: %v", err)
	}
	el, err := netpoll.NewEventLoop(func(ctx context.Context, c netpoll.Connection) error {
		r := c.Reader()
		n := r.Len()
		if n == 0 {
			return nil
		}
		buf, _ := r.Next(n)
		w := c.Writer()
		_, _ = w.WriteBinary(buf)
		_ = w.Flush()
		return nil
	})
	if err != nil {
		b.Fatalf("netpoll NewEventLoop: %v", err)
	}
	go func() { _ = el.Serve(ln) }()
	return ln
}

// --- gopoll echo server ---

func startGopollEcho(b *testing.B, port int) *server.Server {
	b.Helper()
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:" + strconv.Itoa(port)
	r := server.New(opt, connection.EventHandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	if _, err := r.Listen(); err != nil {
		b.Fatalf("gopoll Listen: %v", err)
	}
	return r
}

// runEchoPingPong drives a stdlib client through a full echo round trip against
// the given address. Using the same client for all servers isolates the
// server-side I/O path differences.
func runEchoPingPong(b *testing.B, addr string) {
	b.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	frame := encodeFrame(1, []byte("ping"))
	resp := make([]byte, len(frame))
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := conn.Write(frame); err != nil {
			b.Fatalf("Write: %v", err)
		}
		if _, err := io.ReadFull(conn, resp); err != nil {
			b.Fatalf("Read: %v", err)
		}
	}
}

func BenchmarkCompareGnetEcho(b *testing.B) {
	port := freePort(b)
	startGnetEcho(b, port)
	// Give gnet a moment to bind.
	deadline := time.Now().Add(2 * time.Second)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	runEchoPingPong(b, addr)
}

func BenchmarkCompareNetpollEcho(b *testing.B) {
	port := freePort(b)
	startNetpollEcho(b, port)
	runEchoPingPong(b, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
}

func BenchmarkCompareGopollEcho(b *testing.B) {
	port := freePort(b)
	r := startGopollEcho(b, port)
	defer func() { _ = r.GracefulShutdown(); _ = r.Wait() }()
	runEchoPingPong(b, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
}
