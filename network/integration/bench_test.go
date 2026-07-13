//go:build linux && amd64

package integration

import (
	"gopoll/network/connection"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"gopoll/network/codec"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/client"
	"gopoll/network/server"
)

// benchEchoServer spins up a single-loop echo server bound to an
// ephemeral TCP port. The returned server (which also serves as the dial
// client) and address are wired through t.
func benchEchoServer(b *testing.B) (*server.Server, net.Addr) {
	b.Helper()
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := server.New(opt, connection.EventHandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = r.GracefulShutdown(); _ = r.Wait() })
	return r, addr
}

// BenchmarkTCPEchoPingPong measures the round-trip latency/throughput of a
// single-frame echo over TCP. It reports ns/op and allocs/op; the baseline goal
// is allocs/op trending toward 0 as buffer/codec pooling matures.
func BenchmarkTCPEchoPingPong(b *testing.B) {
	_, addr := benchEchoServer(b)
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	frame := encodeFrame(1, []byte("ping"))
	resp := make([]byte, len(frame))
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

// BenchmarkTCPEchoBatched drains a batch of in-flight frames per round-trip to
// approximate throughput under pipelining rather than strict ping-pong.
func BenchmarkTCPEchoBatched(b *testing.B) {
	_, addr := benchEchoServer(b)
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	frame := encodeFrame(2, []byte("batch"))
	const pipeline = 64
	batch := make([]byte, 0, len(frame)*pipeline)
	resp := make([]byte, len(frame))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch = batch[:0]
		for j := 0; j < pipeline; j++ {
			batch = append(batch, frame...)
		}
		if _, err := conn.Write(batch); err != nil {
			b.Fatalf("Write: %v", err)
		}
		for j := 0; j < pipeline; j++ {
			if _, err := io.ReadFull(conn, resp); err != nil {
				b.Fatalf("Read: %v", err)
			}
		}
	}
}

// BenchmarkUDSEchoPingPong measures round-trip echo over a Unix domain socket,
// which avoids the TCP stack overhead and isolates server/dispatch cost.
func BenchmarkUDSEchoPingPong(b *testing.B) {
	path := "/tmp/gopoll-bench-uds.sock"
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "uds"
	opt.Listener.Address = path
	r := server.New(opt, connection.EventHandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = r.GracefulShutdown(); _ = r.Wait() })
	conn, err := net.Dial("unix", addr.(*net.UnixAddr).Name)
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	frame := encodeFrame(3, []byte("upong"))
	resp := make([]byte, len(frame))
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

// BenchmarkLengthFieldDecodeThroughput measures the codec decode path in
// isolation: encoding N frames once, then decoding them repeatedly. This
// isolates the per-frame decode cost from syscall/epoll overhead.
func BenchmarkLengthFieldDecodeThroughput(b *testing.B) {
	c := codec.NewLengthFieldCodec(1024, 1024)
	payload := []byte("payload-data-here")
	frame, err := c.Encode(7, payload)
	if err != nil {
		b.Fatalf("Encode: %v", err)
	}
	const frames = 1024
	blob := make([]byte, 0, len(frame)*frames)
	for i := 0; i < frames; i++ {
		blob = append(blob, frame...)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		in := blob
		for len(in) >= 4 {
			res, err := c.Decode(in)
			if err != nil {
				b.Fatalf("Decode: %v", err)
			}
			if !res.Ready {
				break
			}
			in = in[res.Consumed:]
		}
	}
}

// BenchmarkEncodeThroughput measures the codec encode path in isolation.
func BenchmarkEncodeThroughput(b *testing.B) {
	c := codec.NewLengthFieldCodec(1024, 1024)
	payload := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Encode(5, payload); err != nil {
			b.Fatalf("Encode: %v", err)
		}
	}
	_ = binary.BigEndian
}

// clientEchoHandler is the dial-side handler used by the real-client benches.
// OnPacket copies the payload out of the (ephemeral) PacketView and signals the
// channel, so the benchmark goroutine can observe the round-trip off-loop.
type clientEchoHandler struct {
	got chan []byte
}

func (h *clientEchoHandler) OnOpen(connection.Connection)                       {}
func (h *clientEchoHandler) OnPacket(_ connection.Connection, p packet.PacketView) {
	cp := make([]byte, len(p.Payload))
	copy(cp, p.Payload)
	h.got <- cp
}
func (h *clientEchoHandler) OnClose(connection.Connection, error) {}
func (h *clientEchoHandler) OnError(connection.Connection, error)  {}

// dialEchoClient opens one gopoll-side dialed connection to the echo server and
// returns its facade plus the payload-echo channel. bufSize sizes the echo
// channel for the intended in-flight depth.
func dialEchoClient(b *testing.B, cli *client.Client, addr string, bufSize int) (connection.Connection, chan []byte) {
	b.Helper()
	got := make(chan []byte, bufSize)
	connected := make(chan connection.Connection, 1)
	if err := cli.Dial("tcp", addr, &clientEchoHandler{got: got}, 2*time.Second, func(c connection.Connection, err error) {
		if err != nil {
			b.Fatalf("Dial: %v", err)
		}
		connected <- c
	}); err != nil {
		b.Fatalf("Dial submit: %v", err)
	}
	select {
	case c := <-connected:
		return c, got
	case <-time.After(2 * time.Second):
		b.Fatal("Dial did not connect")
		return nil, nil
	}
}

// BenchmarkRealClientEchoPingPong drives a full gopoll->gopoll round trip: the
// client side is a dialed (RoleDialed) connection on the same server, not a
// stdlib net.Conn. This isolates the library's own dial+write+read+dispatch cost.
func BenchmarkRealClientEchoPingPong(b *testing.B) {
	_, addr := benchEchoServer(b)
	raddr, _ := addr.(*net.TCPAddr)
	cli := newClient(b)
	conn, got := dialEchoClient(b, cli, raddr.String(), 1)
	defer conn.Close()
	payload := []byte("realping")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := conn.WritePacket(1, payload); err != nil {
			b.Fatalf("WritePacket: %v", err)
		}
		select {
		case <-got:
		case <-time.After(time.Second):
			b.Fatal("echo did not arrive")
		}
	}
}

// BenchmarkRealClientEchoBatched pipelines N frames per round-trip through the
// gopoll client, measuring throughput under in-flight batching.
func BenchmarkRealClientEchoBatched(b *testing.B) {
	_, addr := benchEchoServer(b)
	raddr, _ := addr.(*net.TCPAddr)
	const pipeline = 64
	cli := newClient(b)
	conn, got := dialEchoClient(b, cli, raddr.String(), pipeline)
	defer conn.Close()
	payload := []byte("realbatch")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < pipeline; j++ {
			if err := conn.WritePacket(2, payload); err != nil {
				b.Fatalf("WritePacket: %v", err)
			}
		}
		for j := 0; j < pipeline; j++ {
			select {
			case <-got:
			case <-time.After(time.Second):
				b.Fatal("batched echo did not arrive")
			}
		}
	}
}
