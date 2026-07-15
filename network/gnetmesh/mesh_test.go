//go:build linux && amd64

package gnetmesh

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gnet "github.com/panjf2000/gnet/v2"
)

// encodeFrame: 4B 大端长度 + payload（与 gopoll echo bench 同格式）
func encodeFrame(payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	copy(out[4:], payload)
	return out
}

func freePort(t testing.TB) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startMesh(t testing.TB, port, loops int, handler func(*Session, []byte)) *Mesh {
	t.Helper()
	mgr := NewSessionMgr(handler)
	go mgr.Run()
	mesh := NewMesh(mgr)
	addr := "tcp://127.0.0.1:" + strconv.Itoa(port)
	go func() { _ = gnet.Run(mesh, addr, gnet.WithNumEventLoop(loops)) }()
	// 等 bind
	tcpAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", tcpAddr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return mesh
}

// TestEchoRoundTrip 验证完整链路：client 发帧 → gnet OnTraffic 拷贝投主线程 →
// SessionMgr echo → AsyncWrite 回包 → client 收到
func TestEchoRoundTrip(t *testing.T) {
	port := freePort(t)
	mesh := startMesh(t, port, 1, EchoHandler())
	_ = mesh // gnet.Run goroutine 在进程退出时回收

	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	for i, payload := range [][]byte{[]byte("ping"), []byte("hello"), make([]byte, 200)} {
		frame := encodeFrame(payload)
		resp := make([]byte, len(frame))
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := conn.Write(frame); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if _, err := io.ReadFull(conn, resp); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		// resp 应等于 frame（echo）
		if string(resp[4:]) != string(payload) {
			t.Fatalf("echo %d: got %q want %q", i, resp[4:], payload)
		}
	}
	t.Log("echo round-trip ok")
}

// benchClient 仿 gopoll 的 benchClientQPS：N 客户端 ping-pong dur 秒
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
	var wg sync.WaitGroup
	wg.Add(conns)
	for i := range clients {
		go func(c net.Conn) {
			defer wg.Done()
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
	wg.Wait()
	return float64(ops.Load()) / dur.Seconds()
}

func BenchmarkGnetMesh_TCP_4L_1024C(b *testing.B) {
	port := freePort(b)
	mesh := startMesh(b, port, 4, EchoHandler())
	_ = mesh // gnet.Run goroutine 在进程退出时回收
	qps := benchClient(b, port, 1024, 2*time.Second)
	fmt.Printf("gnetmesh tcp  loops=4  conns=1024 dur=2s  qps=%9.0f\n", qps)
}
