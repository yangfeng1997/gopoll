package network_test

import (
	"bytes"
	"errors"
	"testing"

	"gopoll/third_repo/network"
)

// memReader 是一个最小的 network.Reader 实现，供 codec/dispatch 单测使用，
// 不依赖任何具体 adapter。
type memReader struct {
	buf []byte
	pos int
}

func (r *memReader) Peek(n int) ([]byte, error) {
	if r.pos+n > len(r.buf) {
		return nil, network.ErrNeedMore
	}
	return r.buf[r.pos : r.pos+n], nil
}

func (r *memReader) Skip(n int) error {
	if r.pos+n > len(r.buf) {
		return network.ErrNeedMore
	}
	r.pos += n
	return nil
}

func (r *memReader) Len() int { return len(r.buf) - r.pos }

// memWriter 是一个最小的 network.Writer 实现。
type memWriter struct {
	bytes.Buffer
}

func (w *memWriter) Flush() error { return nil }

func TestLengthFieldCodec_RoundTrip(t *testing.T) {
	codec := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	if err := codec.Encode(w, []byte("hello")); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	r := &memReader{buf: w.Bytes()}
	payload, err := codec.Decode(r)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if string(payload) != "hello" {
		t.Fatalf("payload = %q, want %q", payload, "hello")
	}
	if r.Len() != 0 {
		t.Fatalf("Len() = %d, want 0 (fully consumed)", r.Len())
	}
}

func TestLengthFieldCodec_NeedMore(t *testing.T) {
	codec := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	if err := codec.Encode(w, []byte("hello world")); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	full := w.Bytes()
	// 只喂前半段：连长度前缀都不完整。
	r := &memReader{buf: full[:2]}
	if _, err := codec.Decode(r); !errors.Is(err, network.ErrNeedMore) {
		t.Fatalf("Decode incomplete header: err = %v, want ErrNeedMore", err)
	}
	// 长度前缀完整但 payload 不完整。
	r2 := &memReader{buf: full[:6]}
	if _, err := codec.Decode(r2); !errors.Is(err, network.ErrNeedMore) {
		t.Fatalf("Decode incomplete payload: err = %v, want ErrNeedMore", err)
	}
}

func TestLengthFieldCodec_FrameTooLarge(t *testing.T) {
	codec := network.NewLengthFieldCodec(4)
	w := &memWriter{}
	if err := codec.Encode(w, []byte("toolong")); !errors.Is(err, network.ErrFrameTooLarge) {
		t.Fatalf("Encode over max: err = %v, want ErrFrameTooLarge", err)
	}

	// 构造一个声明超限长度的帧，验证 Decode 侧同样拒绝。
	oversizedCodec := network.NewLengthFieldCodec(0)
	buf := &memWriter{}
	_ = oversizedCodec.Encode(buf, []byte("toolong"))
	r := &memReader{buf: buf.Bytes()}
	if _, err := codec.Decode(r); !errors.Is(err, network.ErrFrameTooLarge) {
		t.Fatalf("Decode over max: err = %v, want ErrFrameTooLarge", err)
	}
}

func TestLengthFieldCodec_MultipleFramesInOneBuffer(t *testing.T) {
	codec := network.NewLengthFieldCodec(0)
	w := &memWriter{}
	frames := []string{"a", "bb", "ccc"}
	for _, f := range frames {
		if err := codec.Encode(w, []byte(f)); err != nil {
			t.Fatalf("Encode(%q): %v", f, err)
		}
	}
	r := &memReader{buf: w.Bytes()}
	for _, want := range frames {
		got, err := codec.Decode(r)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if string(got) != want {
			t.Fatalf("Decode = %q, want %q", got, want)
		}
	}
	if _, err := codec.Decode(r); !errors.Is(err, network.ErrNeedMore) {
		t.Fatalf("final Decode: err = %v, want ErrNeedMore", err)
	}
}
