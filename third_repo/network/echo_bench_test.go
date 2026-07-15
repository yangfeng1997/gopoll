//go:build linux && amd64

package network_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"gopoll/third_repo/network"
	"gopoll/third_repo/network/gnetadapter"
)

// frame: 4B 大端 len(payload) + payload（匹配 LengthFieldCodec）
func encodeNet(payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	copy(out[4:], payload)
	return out
}

type echoHandler struct{}

func (echoHandler) OnOpen(c network.Conn) error        { return nil }
func (echoHandler) OnPacket(c network.Conn, p []byte) { _ = c.WriteDirect(p) }
func (echoHandler) OnClose(c network.Conn, e error)   {}

func freePort(t testing.TB) int {
	t.Helper()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func startNetEcho(t testing.TB, port, loops int) (network.Server, context.Context, context.CancelFunc) {
	t.Helper()
	cfg := network.DefaultServerConfig()
	cfg.Network = "tcp"
	cfg.Address = "127.0.0.1:" + strconv.Itoa(port)
	cfg.NumLoop = loops
	srv, err := network.NewServer(cfg, echoHandler{}, gnetadapter.NewServerFactory(gnetadapter.Options{NumEventLoop: loops}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Serve(ctx) }()
	// 等 bind
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return srv, ctx, cancel
}

func benchNetClient(b *testing.B, port, conns int, dur time.Duration) float64 {
	b.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	frame := encodeNet([]byte("ping"))
	respSz := len(frame)
	clients := make([]net.Conn, conns)
	for i := range clients {
		c, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			b.Fatalf("dial %d: %v", i, err)
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()
	var ops atomic.Int64
	stop := make(chan struct{})
	var wg atomic.Int64
	wg.Add(int64(conns))
	for i := range clients {
		go func(c net.Conn) {
			defer wg.Add(-1)
			buf := make([]byte, respSz)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := c.Write(frame); err != nil {
					return
				}
				if _, err := io.ReadFull(c, buf); err != nil {
					return
				}
				ops.Add(1)
			}
		}(clients[i])
	}
	time.Sleep(dur)
	close(stop)
	for wg.Load() > 0 {
		time.Sleep(time.Millisecond)
	}
	return float64(ops.Load()) / dur.Seconds()
}

func BenchmarkNet_TCP_4L_1024C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 4)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 1024, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=4  conns=1024 dur=2s  qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_8L_1024C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 8)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 1024, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=8  conns=1024 dur=2s  qps=%9.0f\n", qps)
}

func TestNetEchoRoundTrip(t *testing.T) {
	port := freePort(t)
	srv, ctx, cancel := startNetEcho(t, port, 1)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	frame := encodeNet([]byte("ping"))
	resp := make([]byte, len(frame))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(resp[4:]) != "ping" {
		t.Fatalf("echo: got %q", resp[4:])
	}
	t.Log("net echo round-trip ok")
}

func BenchmarkNet_TCP_1L_1C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 1)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 1, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=1  conns=1    dur=2s  qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_8L_4096C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 8)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 4096, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=8  conns=4096 dur=2s  qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_16L_1024C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 16)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 1024, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=16 conns=1024 dur=2s  qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_16L_4096C(b *testing.B) {
	port := freePort(b)
	srv, ctx, cancel := startNetEcho(b, port, 16)
	defer func() { cancel(); _ = srv.Shutdown(context.Background()); _ = ctx }()
	qps := benchNetClient(b, port, 4096, 2*time.Second)
	fmt.Printf("thirdnet tcp  loops=16 conns=4096 dur=2s  qps=%9.0f\n", qps)
}
