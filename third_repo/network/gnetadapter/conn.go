//go:build linux && amd64

package gnetadapter

import (
	"errors"
	"io"
	"net"

	"github.com/panjf2000/gnet/v2"

	"gopoll/third_repo/network"
)

// connIO 把 gnet.Conn 适配为核心的 network.ConnIO。
//
// gnet.Conn 的 Reader/Writer 方法（Peek/Discard/Write/Flush/...）以及
// Context/SetContext/LocalAddr/RemoteAddr 均要求"只在 EventHandler 的
// 方法内调用"，不是并发安全的；只有 Socket 相关方法与 AsyncWrite/Close
// 才是并发安全的。而核心的 network.ConnIO 要求 RemoteAddr/LocalAddr 可
// 在任意 goroutine 调用（因为 network.Conn 会直接转发给业务）。
//
// 解决办法：LocalAddr/RemoteAddr 在 OnOpen（合法调用窗口内）时缓存为
// 普通字段，之后任意 goroutine 读取缓存值，不再回落到 gnet.Conn 上。
// Peek/Skip/Len/Write/Flush 则维持"仅所属事件循环 goroutine 调用"的契约，
// 与核心 Reader/Writer 接口的文档假设一致，直接转发即可。
type connIO struct {
	c gnet.Conn

	// localAddr/remoteAddr 在 OnOpen 时缓存，之后任意 goroutine 可安全读取。
	localAddr  net.Addr
	remoteAddr net.Addr
}

var _ network.ConnIO = (*connIO)(nil)

// newConnIO 构造一个 connIO，必须在 gnet 的 OnOpen 回调内调用
// （此时 c.LocalAddr()/c.RemoteAddr() 处于合法调用窗口）。
func newConnIO(c gnet.Conn) *connIO {
	return &connIO{
		c:          c,
		localAddr:  c.LocalAddr(),
		remoteAddr: c.RemoteAddr(),
	}
}

// Peek/Skip/Len 实现 network.Reader，仅所属事件循环 goroutine 调用。
func (io *connIO) Peek(n int) ([]byte, error) {
	buf, err := io.c.Peek(n)
	if err != nil {
		return nil, wrapReadErr(err)
	}
	return buf, nil
}

func (io *connIO) Skip(n int) error {
	_, err := io.c.Discard(n)
	return err
}

func (io *connIO) Len() int { return io.c.InboundBuffered() }

// Write/Flush 实现 network.Writer，仅所属事件循环 goroutine 调用。
func (io *connIO) Write(p []byte) (int, error) { return io.c.Write(p) }
func (io *connIO) Flush() error                { return io.c.Flush() }

// Close 实现 network.ConnIO，并发安全（gnet.Conn.Close 本身并发安全）。
func (io *connIO) Close() error { return io.c.Close() }

// AsyncWrite 实现 network.ConnIO，并发安全，提交给连接所属事件循环异步写出。
func (io *connIO) AsyncWrite(p []byte) error {
	return io.c.AsyncWrite(p, nil)
}

// RemoteAddr/LocalAddr 返回 OnOpen 时缓存的地址，任意 goroutine 安全。
func (io *connIO) RemoteAddr() net.Addr { return io.remoteAddr }
func (io *connIO) LocalAddr() net.Addr  { return io.localAddr }

// Pending 实现 network.ConnIO，仅所属事件循环 goroutine 调用。
func (io *connIO) Pending() int { return io.c.OutboundBuffered() }

// binding 是存放在 gnet.Conn 上下文中的每连接绑定：核心 Conn（session）与
// 其底层 connIO。OnTraffic/OnClose 通过 c.Context() 取回它。
type binding struct {
	conn network.Conn
	io   *connIO
}

// wrapReadErr 把 gnet 的 io.ErrShortBuffer（数据不足）归一化为
// network.ErrNeedMore，供核心 Codec/Dispatch 统一识别；其余错误原样返回。
func wrapReadErr(err error) error {
	if errors.Is(err, io.ErrShortBuffer) {
		return network.ErrNeedMore
	}
	return err
}
