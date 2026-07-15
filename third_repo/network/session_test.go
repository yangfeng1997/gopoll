package network_test

import (
	"context"
	"net"
	"sync"
	"testing"

	"gopoll/third_repo/network"
)

// fakeConnIO 是内存版 network.ConnIO 实现，用于在没有任何真实 socket/adapter
// 的情况下测试 server/client 核心（session.Send/Close/Context 等）。
// Write/Flush 落入 out；AsyncWrite 落入同一 out（加锁保护，模拟"提交回所属
// 循环"这一跨 goroutine 写入的最终效果）。
type fakeConnIO struct {
	mu     sync.Mutex
	out    []byte
	closed bool
}

func (io *fakeConnIO) Peek(int) ([]byte, error) { return nil, network.ErrNeedMore }
func (io *fakeConnIO) Skip(int) error           { return nil }
func (io *fakeConnIO) Len() int                 { return 0 }

func (io *fakeConnIO) Write(p []byte) (int, error) {
	io.mu.Lock()
	defer io.mu.Unlock()
	io.out = append(io.out, p...)
	return len(p), nil
}
func (io *fakeConnIO) Flush() error { return nil }

func (io *fakeConnIO) Close() error {
	io.mu.Lock()
	defer io.mu.Unlock()
	io.closed = true
	return nil
}

func (io *fakeConnIO) AsyncWrite(p []byte) error {
	io.mu.Lock()
	defer io.mu.Unlock()
	io.out = append(io.out, p...)
	return nil
}

func (io *fakeConnIO) RemoteAddr() net.Addr { return nil }
func (io *fakeConnIO) LocalAddr() net.Addr  { return nil }
func (io *fakeConnIO) Pending() int         { return 0 }

func (io *fakeConnIO) snapshot() []byte {
	io.mu.Lock()
	defer io.mu.Unlock()
	cp := make([]byte, len(io.out))
	copy(cp, io.out)
	return cp
}

// buildTestServer 构造一个仅用于单测的 Server：ServerAdapterFactory 不启动
// 任何真实事件循环，只把 Delegate 暴露出来供测试直接调用 NewConn，从而在
// 没有 gnet/netpoll 的情况下驱动 server 的 Delegate 实现与 session。
func buildTestServer(t *testing.T, h network.Handler) network.Delegate {
	t.Helper()
	var delegate network.Delegate
	factory := func(cfg network.ServerConfig, d network.Delegate) (network.ServerAdapter, error) {
		delegate = d
		return &noopServerAdapter{}, nil
	}
	if _, err := network.NewServer(network.DefaultServerConfig(), h, factory); err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return delegate
}

type noopServerAdapter struct{}

func (*noopServerAdapter) Serve(context.Context) error    { return nil }
func (*noopServerAdapter) Shutdown(context.Context) error { return nil }
func (*noopServerAdapter) Count() int                     { return 0 }

func TestSession_SendOffLoopEncodesAndAsyncWrites(t *testing.T) {
	h := &recordingHandler{}
	d := buildTestServer(t, h)

	io := &fakeConnIO{}
	conn := d.NewConn(io)

	if err := conn.Send([]byte("hi")); err != nil {
		t.Fatalf("Send: %v", err)
	}

	codec := network.DefaultCodec()
	got, err := codec.Decode(&memReader{buf: io.snapshot()})
	if err != nil {
		t.Fatalf("decode sent frame: %v", err)
	}
	if string(got) != "hi" {
		t.Fatalf("sent payload = %q, want %q", got, "hi")
	}
}

func TestSession_CloseIsIdempotentAndRejectsSendAfterClose(t *testing.T) {
	h := &recordingHandler{}
	d := buildTestServer(t, h)

	io := &fakeConnIO{}
	conn := d.NewConn(io)

	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if !io.closed {
		t.Fatalf("underlying ConnIO was not closed")
	}
	if err := conn.Send([]byte("x")); err != network.ErrClosed {
		t.Fatalf("Send after Close: err = %v, want ErrClosed", err)
	}
}

func TestSession_ContextRoundTrip(t *testing.T) {
	h := &recordingHandler{}
	d := buildTestServer(t, h)

	io := &fakeConnIO{}
	conn := d.NewConn(io)

	type sessionData struct{ playerID int }
	conn.SetContext(&sessionData{playerID: 42})

	got, ok := conn.Context().(*sessionData)
	if !ok || got.playerID != 42 {
		t.Fatalf("Context() = %#v, want playerID 42", conn.Context())
	}
}
