//go:build linux && amd64

package option

import (
	"runtime"
	"testing"
	"time"
)

func TestDefaultNetworkOption(t *testing.T) {
	opt := DefaultNetworkOption()
	opt = opt.Normalize()

	if opt.EventLoop.NumEventLoop != runtime.GOMAXPROCS(0) {
		t.Fatalf("NumEventLoop = %d, want %d", opt.EventLoop.NumEventLoop, runtime.GOMAXPROCS(0))
	}
	if !opt.Listener.ReuseAddr || !opt.Listener.ReusePort {
		t.Fatalf("ReuseAddr and ReusePort must default to true")
	}
	if opt.Buffer.MaxPacketSize != 1<<20 {
		t.Fatalf("MaxPacketSize = %d, want 1MB", opt.Buffer.MaxPacketSize)
	}
	if opt.Buffer.MaxFrameSize != opt.Buffer.MaxPacketSize {
		t.Fatalf("MaxFrameSize = %d, want MaxPacketSize", opt.Buffer.MaxFrameSize)
	}
	if opt.Timer.Tick != 100*time.Millisecond {
		t.Fatalf("Timer.Tick = %s, want 100ms", opt.Timer.Tick)
	}
	if !opt.Listener.TCPNoDelay {
		t.Fatal("TCPNoDelay must default to true")
	}
	if !opt.Listener.KeepAlive {
		t.Fatal("KeepAlive must default to true")
	}
	if opt.Poller.MaxTasksPerTick != DefaultMaxTasksPerTick {
		t.Fatalf("MaxTasksPerTick = %d, want %d", opt.Poller.MaxTasksPerTick, DefaultMaxTasksPerTick)
	}
}

func TestNormalizeZeroCriticalDefaults(t *testing.T) {
	o := (NetworkOption{}).Normalize()
	if o.Buffer.ReadBufferSize <= 0 || o.Buffer.WriteBufferSize <= 0 || o.Buffer.SmallPacketSize <= 0 {
		t.Fatalf("buffer defaults not normalized: %+v", o.Buffer)
	}
	if o.Connection.ReadBudget <= 0 || o.Connection.WriteBudget <= 0 || o.Connection.MaxPacketsPerRead <= 0 {
		t.Fatalf("connection defaults not normalized: %+v", o.Connection)
	}
	if o.Poller.MaxTasksPerTick <= 0 || o.Backpressure.ConnHighWatermark <= 0 || o.Backpressure.ConnHardLimit <= 0 {
		t.Fatalf("poller/backpressure defaults not normalized: %+v %+v", o.Poller, o.Backpressure)
	}
}

func TestNormalizeBackpressureDisable(t *testing.T) {
	o := NetworkOption{Backpressure: BackpressureOption{
		ConnHighWatermark: 123,
		ConnHardLimit:     456,
		Disable:           true,
	}}.Normalize()
	if o.Backpressure.ConnHighWatermark != 0 || o.Backpressure.ConnHardLimit != 0 {
		t.Fatalf("disabled backpressure = %+v, want zero watermarks", o.Backpressure)
	}
}

func TestNormalizeMaxFrameSize(t *testing.T) {
	// Both zero: MaxFrameSize should equal normalized MaxPacketSize.
	o := NetworkOption{}
	o = o.Normalize()
	if o.Buffer.MaxPacketSize != DefaultMaxPacketSize {
		t.Fatalf("MaxPacketSize = %d, want default %d", o.Buffer.MaxPacketSize, DefaultMaxPacketSize)
	}
	if o.Buffer.MaxFrameSize != o.Buffer.MaxPacketSize {
		t.Fatalf("MaxFrameSize = %d, want %d (equal to MaxPacketSize after normalization)", o.Buffer.MaxFrameSize, o.Buffer.MaxPacketSize)
	}

	// MaxPacketSize set, MaxFrameSize zero: MaxFrameSize follows MaxPacketSize.
	o2 := NetworkOption{}
	o2.Buffer.MaxPacketSize = 4096
	o2 = o2.Normalize()
	if o2.Buffer.MaxFrameSize != 4096 {
		t.Fatalf("MaxFrameSize = %d, want 4096", o2.Buffer.MaxFrameSize)
	}

	// MaxFrameSize explicitly set, MaxPacketSize zero: MaxFrameSize preserved.
	o3 := NetworkOption{}
	o3.Buffer.MaxFrameSize = 2048
	o3 = o3.Normalize()
	if o3.Buffer.MaxFrameSize != 2048 {
		t.Fatalf("MaxFrameSize = %d, want 2048 (user-set value preserved)", o3.Buffer.MaxFrameSize)
	}

	// Both explicitly set: MaxFrameSize preserved.
	o4 := NetworkOption{}
	o4.Buffer.MaxPacketSize = 8192
	o4.Buffer.MaxFrameSize = 1024
	o4 = o4.Normalize()
	if o4.Buffer.MaxFrameSize != 1024 {
		t.Fatalf("MaxFrameSize = %d, want 1024 (user-set value preserved)", o4.Buffer.MaxFrameSize)
	}

	// MaxFrameSize > MaxPacketSize: clamped down.
	o5 := NetworkOption{}
	o5.Buffer.MaxPacketSize = 2048
	o5.Buffer.MaxFrameSize = 4096
	o5 = o5.Normalize()
	if o5.Buffer.MaxFrameSize != 2048 {
		t.Fatalf("MaxFrameSize = %d, want 2048 (clamped to MaxPacketSize)", o5.Buffer.MaxFrameSize)
	}
}
