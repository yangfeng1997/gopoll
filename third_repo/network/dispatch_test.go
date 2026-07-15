package network_test

import (
	"errors"
	"net"
	"testing"

	"gopoll/third_repo/network"
)

// fakeConn 是最小的 network.Conn 实现，仅用于断言 Dispatch 传递给
// OnPacket 的 conn 参数与 payload 内容，不涉及任何真实 IO。
type fakeConn struct{ id uint64 }

func (c *fakeConn) ID() uint64           { return c.id }
func (c *fakeConn) RemoteAddr() net.Addr { return nil }
func (c *fakeConn) LocalAddr() net.Addr  { return nil }
func (c *fakeConn) Context() any         { return nil }
func (c *fakeConn) SetContext(any)       {}
func (c *fakeConn) Send(p []byte) error  { return nil }
func (c *fakeConn) WriteDirect(p []byte) error { return nil }
func (c *fakeConn) Close() error         { return nil }
func (c *fakeConn) Pending() int         { return 0 }

// recordingHandler 记录每次 OnPacket 收到的 payload 拷贝，用于断言。
type recordingHandler struct {
	packets [][]byte
}

func (h *recordingHandler) OnOpen(network.Conn) error { return nil }
func (h *recordingHandler) OnPacket(_ network.Conn, p []byte) {
	cp := make([]byte, len(p))
	copy(cp, p)
	h.packets = append(h.packets, cp)
}
func (h *recordingHandler) OnClose(network.Conn, error) {}

func TestDispatch_MultipleFrames(t *testing.T) {
	codec := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	for _, f := range []string{"foo", "bar", "baz"} {
		if err := codec.Encode(w, []byte(f)); err != nil {
			t.Fatalf("Encode(%q): %v", f, err)
		}
	}
	r := &memReader{buf: w.Bytes()}
	h := &recordingHandler{}
	conn := &fakeConn{id: 1}

	if err := network.Dispatch(r, codec, h, conn); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	want := []string{"foo", "bar", "baz"}
	if len(h.packets) != len(want) {
		t.Fatalf("got %d packets, want %d", len(h.packets), len(want))
	}
	for i, w := range want {
		if string(h.packets[i]) != w {
			t.Fatalf("packet[%d] = %q, want %q", i, h.packets[i], w)
		}
	}
}

func TestDispatch_PartialFrameStopsCleanly(t *testing.T) {
	codec := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	if err := codec.Encode(w, []byte("complete")); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	// 追加一个不完整帧的长度前缀 + 部分 payload。
	buf := w.Bytes()
	buf = append(buf, 0, 0, 0, 10, 'x', 'y') // 声明 10 字节，仅给 2 字节

	r := &memReader{buf: buf}
	h := &recordingHandler{}
	conn := &fakeConn{id: 1}

	if err := network.Dispatch(r, codec, h, conn); err != nil {
		t.Fatalf("Dispatch on partial trailing frame: %v", err)
	}
	if len(h.packets) != 1 || string(h.packets[0]) != "complete" {
		t.Fatalf("packets = %v, want [\"complete\"]", h.packets)
	}
}

func TestDispatch_FrameErrorPropagates(t *testing.T) {
	codec := network.NewLengthFieldCodec(4) // 上限 4 字节
	oversized := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	if err := oversized.Encode(w, []byte("toolong")); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	r := &memReader{buf: w.Bytes()}
	h := &recordingHandler{}
	conn := &fakeConn{id: 1}

	err := network.Dispatch(r, codec, h, conn)
	if !errors.Is(err, network.ErrFrameTooLarge) {
		t.Fatalf("Dispatch err = %v, want ErrFrameTooLarge", err)
	}
	if len(h.packets) != 0 {
		t.Fatalf("packets = %v, want none delivered before the error", h.packets)
	}
}
