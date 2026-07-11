//go:build linux && amd64

package integration

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopoll/network/handler"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/reactor"
)

// BenchmarkQPSMultiConnFanOut measures aggregate echo QPS with concurrent
// connections, each doing ping-pong. Allocate enough loops (4) to distribute
// the load. Use b.ReportMetric to surface ops/sec directly.
func BenchmarkQPSMultiConnFanOut(b *testing.B) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 4
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := reactor.New(opt, handler.HandlerFunc(func(c handler.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = r.GracefulShutdown(); _ = r.Wait() })

	const conns = 64
	frame := encodeFrame(1, []byte("ping"))
	respSize := len(frame)

	connsL := make([]net.Conn, conns)
	for i := 0; i < conns; i++ {
		c, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
		if err != nil {
			b.Fatalf("Dial %d: %v", i, err)
		}
		connsL[i] = c
	}

	var wg sync.WaitGroup
	var totalOps atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	wg.Add(conns)
	for i := 0; i < conns; i++ {
		go func(idx int) {
			defer wg.Done()
			conn := connsL[idx]
			resp := make([]byte, respSize)
			for j := 0; j < b.N; j++ {
				conn.Write(frame)
				io.ReadFull(conn, resp)
			}
			totalOps.Add(int64(b.N))
		}(i)
	}
	wg.Wait()
	b.ReportMetric(float64(totalOps.Load())/b.Elapsed().Seconds(), "qps")
	for _, c := range connsL {
		_ = c.Close()
	}
}
