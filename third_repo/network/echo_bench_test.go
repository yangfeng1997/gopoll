//go:build linux && amd64

package network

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
)

func encodeFrame(payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	copy(out[4:], payload)
	return out
}

func freePort(t testing.TB) int {
	t.Helper()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startEcho(t testing.TB, port, loops int) *Server {
	t.Helper()
	srv := NewServer(
		"tcp://127.0.0.1:"+strconv.Itoa(port),
		NewLengthFieldCodec(0),
		loops,
		Handler{OnPacket: func(c *Conn, p []byte) { _ = c.WriteDirect(p) }},
	)
	go func() { _ = srv.Start(context.Background()) }()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return srv
}

func TestEchoRoundTrip(t *testing.T) {
	port := freePort(t)
	srv := startEcho(t, port, 1)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	for _, payload := range [][]byte{[]byte("ping"), []byte("hello"), make([]byte, 200)} {
		frame := encodeFrame(payload)
		resp := make([]byte, len(frame))
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := conn.Write(frame); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := io.ReadFull(conn, resp); err != nil {
			t.Fatalf("read: %v", err)
		}
		if string(resp[4:]) != string(payload) {
			t.Fatalf("echo: got %q want %q", resp[4:], payload)
		}
	}
	t.Log("echo round-trip ok")
}

func benchClient(b *testing.B, port, conns int, dur time.Duration) float64 {
	b.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	frame := encodeFrame([]byte("ping"))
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

func BenchmarkNet_TCP_1L_1C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 1)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 1, 2*time.Second)
	fmt.Printf("net tcp loops=1 conns=1 dur=2s qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_4L_1024C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 4)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 1024, 2*time.Second)
	fmt.Printf("net tcp loops=4 conns=1024 dur=2s qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_8L_1024C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 8)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 1024, 2*time.Second)
	fmt.Printf("net tcp loops=8 conns=1024 dur=2s qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_8L_4096C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 8)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 4096, 2*time.Second)
	fmt.Printf("net tcp loops=8 conns=4096 dur=2s qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_16L_1024C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 16)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 1024, 2*time.Second)
	fmt.Printf("net tcp loops=16 conns=1024 dur=2s qps=%9.0f\n", qps)
}

func BenchmarkNet_TCP_16L_4096C(b *testing.B) {
	port := freePort(b)
	srv := startEcho(b, port, 16)
	defer func() { _ = srv.Shutdown(context.Background()) }()
	qps := benchClient(b, port, 4096, 2*time.Second)
	fmt.Printf("net tcp loops=16 conns=4096 dur=2s qps=%9.0f\n", qps)
}
