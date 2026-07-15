//go:build linux && amd64

package integration

import (
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	gnet "github.com/panjf2000/gnet/v2"
)

// gnetQpsEcho 是 gnet 的 echo server：OnTraffic 读全部缓冲字节、原样 Write 回去。
// 这是 gnet 的纯契约 in-loop 直写路径（Conn.Write 直接 unix.Write，无 activeConn、
// 无运行时检测），与 gopoll 纯契约 WriteDirect 同构。用于三方吞吐对比
type gnetQpsEcho struct {
	gnet.BuiltinEventEngine
}

func (e *gnetQpsEcho) OnTraffic(c gnet.Conn) gnet.Action {
	buf, _ := c.Next(c.InboundBuffered())
	_, _ = c.Write(buf)
	return 0
}

// benchGnetQPS 启动 gnet echo server（N loops），用与 muduo/gopoll bench 相同的
// benchClientQPS 驱动 1024 客户端，隔离服务端 I/O 路径差异
func benchGnetQPS(b *testing.B, loops, conns int, dur time.Duration) float64 {
	b.Helper()
	port := freePort(b)
	addr := "tcp://127.0.0.1:" + strconv.Itoa(port)
	go func() { _ = gnet.Run(&gnetQpsEcho{}, addr, gnet.WithNumEventLoop(loops)) }()
	// 等待 gnet bind 就绪
	tcpAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", tcpAddr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return benchClientQPS(b, port, conns, dur, nil)
}

func BenchmarkGnet_TCP_4L_1024C(b *testing.B) {
	qps := benchGnetQPS(b, 4, 1024, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=4  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}

func BenchmarkGnet_TCP_8L_1024C(b *testing.B) {
	qps := benchGnetQPS(b, 8, 1024, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=8  conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}

func BenchmarkGnet_TCP_1L_1C(b *testing.B) {
	qps := benchGnetQPS(b, 1, 1, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=1  conns=1    dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1)
}

func BenchmarkGnet_TCP_8L_4096C(b *testing.B) {
	qps := benchGnetQPS(b, 8, 4096, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=8  conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}

func BenchmarkGnet_TCP_16L_1024C(b *testing.B) {
	qps := benchGnetQPS(b, 16, 1024, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=16 conns=1024 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/1024)
}

func BenchmarkGnet_TCP_16L_4096C(b *testing.B) {
	qps := benchGnetQPS(b, 16, 4096, 2*time.Second)
	fmt.Printf("gnet  tcp  loops=16 conns=4096 dur=2s  qps=%9.0f  qps_per_conn=%6.0f\n", qps, qps/4096)
}
