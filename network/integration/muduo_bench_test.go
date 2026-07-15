//go:build linux && amd64

package integration

import (
	"gopoll/network/connection"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/server"
)

// runMuduoServer starts the muduo pingpong server on the given port and
// returns a cleanup function.
func runMuduoServer(t testing.TB, port, threads int) func() {
	t.Helper()
	bin := "../../third_repo/muduo/build/bin/pingpong_server"
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("muduo binary not found at %s: %v", bin, err)
	}
	cmd := exec.Command(bin, "127.0.0.1", strconv.Itoa(port), strconv.Itoa(threads))
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("muduo server start: %v", err)
	}
	// Wait for server to be ready.
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
}

// benchMuduoQPS starts a muduo pingpong server with `threads` event loops,
// connects `conns` stdlib clients, and ping-pongs for dur.
func benchMuduoQPS(t testing.TB, port, threads, conns int, dur time.Duration) float64 {
	cleanup := runMuduoServer(t, port, threads)
	defer cleanup()

	return benchClientQPS(t, port, conns, dur, nil)
}

// benchGopollQPS starts a gopoll echo server (WriteDirect) and runs the
// same client-side benchmark.
func benchGopollQPS(t testing.TB, loops, conns int, dur time.Duration) float64 {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = loops
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := server.New(opt, connection.EventHandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = r.GracefulShutdown(); _ = r.Wait() }()

	_, portStr, _ := net.SplitHostPort(addr.String())
	port, _ := strconv.Atoi(portStr)
	done := make(chan struct{})
	return benchClientQPS(t, port, conns, dur, done)
}

func benchClientQPS(t testing.TB, port, conns int, dur time.Duration, stop <-chan struct{}) float64 {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	frame := encodeFrame(1, []byte("ping"))
	respSz := len(frame)

	clients := make([]net.Conn, conns)
	for i := 0; i < conns; i++ {
		c, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatalf("Dial %d: %v", i, err)
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	var ops atomic.Int64
	clientStop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(conns)
	for i := 0; i < conns; i++ {
		go func(c net.Conn) {
			defer wg.Done()
			buf := make([]byte, respSz)
			for {
				select {
				case <-clientStop:
					return
				case <-stop:
					return
				default:
				}
				c.Write(frame)
				readFull(c, buf)
				ops.Add(1)
			}
		}(clients[i])
	}

	time.Sleep(dur)
	close(clientStop)
	wg.Wait()

	return float64(ops.Load()) / dur.Seconds()
}

// --- muduo vs gopoll on TCP, same workload ---
func BenchmarkMuduo_TCP_1L_1C(b *testing.B) {
	qps := benchMuduoQPS(b, 33321, 1, 1, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=1  conns=1    dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1)
}
func BenchmarkMuduo_TCP_4L_256C(b *testing.B) {
	qps := benchMuduoQPS(b, 33322, 4, 256, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=4  conns=256  dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/256)
}
func BenchmarkMuduo_TCP_4L_1024C(b *testing.B) {
	qps := benchMuduoQPS(b, 33323, 4, 1024, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=4  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}
func BenchmarkMuduo_TCP_8L_1024C(b *testing.B) {
	qps := benchMuduoQPS(b, 33324, 8, 1024, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=8  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}

func BenchmarkGopoll_TCP_1L_1C(b *testing.B) {
	qps := benchGopollQPS(b, 1, 1, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=1  conns=1    dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1)
}
func BenchmarkGopoll_TCP_4L_256C(b *testing.B) {
	qps := benchGopollQPS(b, 4, 256, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=4  conns=256  dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/256)
}
func BenchmarkGopoll_TCP_4L_1024C(b *testing.B) {
	qps := benchGopollQPS(b, 4, 1024, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=4  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}
func BenchmarkGopoll_TCP_8L_1024C(b *testing.B) {
	qps := benchGopollQPS(b, 8, 1024, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=8  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}

func BenchmarkMuduo_TCP_8L_4096C(b *testing.B) {
	qps := benchMuduoQPS(b, 33325, 8, 4096, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=8  conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}
func BenchmarkMuduo_TCP_16L_1024C(b *testing.B) {
	qps := benchMuduoQPS(b, 33326, 16, 1024, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=16 conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}
func BenchmarkMuduo_TCP_16L_4096C(b *testing.B) {
	qps := benchMuduoQPS(b, 33327, 16, 4096, 2*time.Second)
	fmt.Printf("muduo  tcp  loops=16 conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}

func BenchmarkGopoll_TCP_8L_4096C(b *testing.B) {
	qps := benchGopollQPS(b, 8, 4096, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=8  conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}
func BenchmarkGopoll_TCP_16L_1024C(b *testing.B) {
	qps := benchGopollQPS(b, 16, 1024, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=16 conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}
func BenchmarkGopoll_TCP_16L_4096C(b *testing.B) {
	qps := benchGopollQPS(b, 16, 4096, 2*time.Second)
	fmt.Printf("gopoll tcp  loops=16 conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}
