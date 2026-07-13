//go:build linux && amd64

package integration

import (
	"gopoll/network/connection"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/server"
)

// benchQPS 的 network 是本库网络类型，仅支持 "tcp"/"uds"
// 拨号时 UDS 需用标准库的 "unix"
func benchQPS(t testing.TB, network, addr string, loops, conns int, dur time.Duration) (qps float64) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = loops
	opt.Listener.Network = network
	opt.Listener.Address = addr
	r := server.New(opt, connection.EventHandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WriteDirect(p.CmdID, p.Payload)
	}))
	listenAddr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	dialAddr := listenAddr.String()
	dialNetwork := network
	if ua, ok := listenAddr.(*net.UnixAddr); ok {
		dialAddr = ua.Name
		dialNetwork = "unix"
	}
	defer func() { _ = r.GracefulShutdown(); _ = r.Wait() }()
	if network == "uds" {
		defer os.Remove(addr)
	}

	frame := encodeFrame(1, []byte("ping"))
	respSz := len(frame)
	clients := make([]net.Conn, conns)
	for i := 0; i < conns; i++ {
		c, err := net.DialTimeout(dialNetwork, dialAddr, 5*time.Second)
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
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(conns)
	for i := 0; i < conns; i++ {
		go func(c net.Conn) {
			defer wg.Done()
			buf := make([]byte, respSz)
			for {
				select {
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
	close(stop)
	wg.Wait()

	qps = float64(ops.Load()) / dur.Seconds()
	fmt.Printf("%-4s loops=%-2d conns=%-4d dur=%.0fs  qps=%9.0f  qps_per_loop=%7.0f  qps_per_conn=%6.0f\n", network, loops, conns, dur.Seconds(), qps, qps/float64(loops), qps/float64(conns))
	return
}

func benchTCPQPS(t testing.TB, loops, conns int, dur time.Duration) float64 {
	return benchQPS(t, "tcp", "127.0.0.1:0", loops, conns, dur)
}
func benchUDSQPS(t testing.TB, loops, conns int, dur time.Duration) float64 {
	return benchQPS(t, "uds", fmt.Sprintf("/tmp/gopoll-qps-uds-%d.sock", time.Now().UnixNano()), loops, conns, dur)
}

func readFull(c net.Conn, buf []byte) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	read := 0
	for read < len(buf) {
		n, err := c.Read(buf[read:])
		read += n
		if err != nil {
			return read, err
		}
	}
	return read, nil
}

// --- TCP QPS ---
func BenchmarkQPS_TCP_1L_1C(b *testing.B)     { benchTCPQPS(b, 1, 1, 2*time.Second) }
func BenchmarkQPS_TCP_4L_64C(b *testing.B)    { benchTCPQPS(b, 4, 64, 2*time.Second) }
func BenchmarkQPS_TCP_4L_256C(b *testing.B)   { benchTCPQPS(b, 4, 256, 2*time.Second) }
func BenchmarkQPS_TCP_4L_1024C(b *testing.B)  { benchTCPQPS(b, 4, 1024, 2*time.Second) }
func BenchmarkQPS_TCP_8L_1024C(b *testing.B)  { benchTCPQPS(b, 8, 1024, 2*time.Second) }

// --- UDS QPS ---
func BenchmarkQPS_UDS_1L_1C(b *testing.B)     { benchUDSQPS(b, 1, 1, 2*time.Second) }
func BenchmarkQPS_UDS_4L_64C(b *testing.B)    { benchUDSQPS(b, 4, 64, 2*time.Second) }
func BenchmarkQPS_UDS_4L_256C(b *testing.B)   { benchUDSQPS(b, 4, 256, 2*time.Second) }
func BenchmarkQPS_UDS_4L_1024C(b *testing.B)  { benchUDSQPS(b, 4, 1024, 2*time.Second) }
func BenchmarkQPS_UDS_8L_1024C(b *testing.B)  { benchUDSQPS(b, 8, 1024, 2*time.Second) }
