//go:build linux && amd64

package option

import (
	"runtime"
	"time"

	"gopoll/network/codec"
	"gopoll/network/internal/logging"
)

type NetworkOption struct {
	Listener      ListenerOption
	EventLoop     EventLoopOption
	Poller        PollerOption
	Connection    ConnectionOption
	Buffer        BufferOption
	Codec         CodecOption
	Backpressure  BackpressureOption
	Timer         TimerOption
	Scheduler     SchedulerOption
	Observability ObservabilityOption
}

type ListenerOption struct {
	Network    string
	Address    string
	ReuseAddr  bool
	ReusePort  bool
	Backlog    int
	TCPNoDelay bool
	KeepAlive  bool
}

type EventLoopOption struct {
	NumEventLoop  int
	LockOSThread  bool
	HighWatermark int
}

type PollerOption struct {
	MaxEvents           int
	EdgeTriggered       bool
	MaxTasksPerTick     int
	MaxTaskNanosPerTick int64
}

type ConnectionOption struct {
	MaxConnections    int
	ReadBudget        int
	WriteBudget       int
	MaxPacketsPerRead int
	// IdleTimeout closes a connection that has seen no read activity for this
	// duration. Zero disables the idle timeout.
	IdleTimeout time.Duration
	// HeartbeatInterval schedules a periodic heartbeat callback. Zero disables.
	HeartbeatInterval time.Duration
	// WriteTimeout closes a connection whose pending writes have not fully
	// flushed within this duration since the last write enqueue. Zero disables.
	WriteTimeout time.Duration
}

type BufferOption struct {
	ReadBufferSize  int
	WriteBufferSize int
	MaxPacketSize   int
	MaxFrameSize    int
	SmallPacketSize int
	BlockSize       int
}

// CodecFactory creates a codec.Codec from BufferOption settings. The owning
// EventLoop calls the factory once per established connection.
type CodecFactory func(BufferOption) codec.Codec

type CodecOption struct {
	Factory CodecFactory
}

type BackpressureOption struct {
	ConnHighWatermark int
	ConnLowWatermark  int
	ConnHardLimit     int
	RuntimeHardLimit  int
	Disable           bool
}

type TimerOption struct {
	Tick      time.Duration
	WheelSize int
}

type SchedulerOption struct {
	Enable    bool
	WorkerNum int
}

type ObservabilityOption struct {
	EnableMetrics bool
	// Logger receives startup/shutdown/error messages. nil defaults to a stderr
	// logger; hot paths never log. Benchmarks should install NullLogger.
	Logger logging.Logger
	// Metrics is the low-overhead runtime counter hook. nil defaults to
	// NullMetrics (zero hot-path cost).
	Metrics logging.Metrics
}

func DefaultNetworkOption() NetworkOption {
	return NetworkOption{
		Listener: ListenerOption{
			ReuseAddr:  DefaultReuseAddr,
			ReusePort:  DefaultReusePort,
			Backlog:    DefaultBacklog,
			TCPNoDelay: DefaultTCPNoDelay,
			KeepAlive:  DefaultKeepAlive,
		},
		EventLoop:  EventLoopOption{NumEventLoop: DefaultNumEventLoop},
		Poller:     PollerOption{MaxEvents: DefaultMaxPollEvents, MaxTasksPerTick: DefaultMaxTasksPerTick},
		Connection: ConnectionOption{ReadBudget: DefaultReadBudget, WriteBudget: DefaultWriteBudget, MaxPacketsPerRead: DefaultMaxPacketsPerRead},
		Buffer: BufferOption{
			ReadBufferSize:  DefaultReadBufferSize,
			WriteBufferSize: DefaultWriteBufferSize,
			MaxPacketSize:   DefaultMaxPacketSize,
			MaxFrameSize:    DefaultMaxFrameSize,
			SmallPacketSize: DefaultSmallPacketSize,
			BlockSize:       DefaultBlockSize,
		},
		Codec:        CodecOption{Factory: DefaultCodecFactory},
		Backpressure: BackpressureOption{ConnHighWatermark: DefaultConnHighWatermark, ConnHardLimit: DefaultConnHardLimit},
		Timer:        TimerOption{Tick: DefaultTimingWheelTick, WheelSize: DefaultTimingWheelSize},
	}
}

func (o NetworkOption) Normalize() NetworkOption {
	if o.EventLoop.NumEventLoop <= 0 {
		o.EventLoop.NumEventLoop = runtime.GOMAXPROCS(0)
	}
	if o.EventLoop.HighWatermark <= 0 {
		o.EventLoop.HighWatermark = DefaultEventLoopHighWatermark
	}
	// Restore boolean defaults: zero-value structs (NetworkOption{}) must behave
	// identically to DefaultNetworkOption(). ReuseAddr, ReusePort, TCPNoDelay,
	// and KeepAlive should all default to true.
	if !o.Listener.ReuseAddr {
		o.Listener.ReuseAddr = true
	}
	if !o.Listener.ReusePort {
		o.Listener.ReusePort = true
	}
	if !o.Listener.TCPNoDelay {
		o.Listener.TCPNoDelay = true
	}
	if !o.Listener.KeepAlive {
		o.Listener.KeepAlive = true
	}
	if o.Listener.Backlog <= 0 {
		o.Listener.Backlog = DefaultBacklog
	}
	if o.Poller.MaxEvents <= 0 {
		o.Poller.MaxEvents = DefaultMaxPollEvents
	}
	if o.Poller.MaxTasksPerTick <= 0 {
		o.Poller.MaxTasksPerTick = DefaultMaxTasksPerTick
	}
	if o.Connection.ReadBudget <= 0 {
		o.Connection.ReadBudget = DefaultReadBudget
	}
	if o.Connection.WriteBudget <= 0 {
		o.Connection.WriteBudget = DefaultWriteBudget
	}
	if o.Connection.MaxPacketsPerRead <= 0 {
		o.Connection.MaxPacketsPerRead = DefaultMaxPacketsPerRead
	}
	if o.Buffer.ReadBufferSize <= 0 {
		o.Buffer.ReadBufferSize = DefaultReadBufferSize
	}
	if o.Buffer.WriteBufferSize <= 0 {
		o.Buffer.WriteBufferSize = DefaultWriteBufferSize
	}
	if o.Buffer.MaxPacketSize <= 0 {
		o.Buffer.MaxPacketSize = DefaultMaxPacketSize
	}
	if o.Buffer.MaxFrameSize <= 0 {
		o.Buffer.MaxFrameSize = o.Buffer.MaxPacketSize
	}
	// MaxFrameSize must not exceed MaxPacketSize. If a user explicitly sets a
	// larger frame size, clamp it down to keep envelope/frame semantics consistent.
	if o.Buffer.MaxFrameSize > o.Buffer.MaxPacketSize {
		o.Buffer.MaxFrameSize = o.Buffer.MaxPacketSize
	}
	if o.Buffer.SmallPacketSize <= 0 {
		o.Buffer.SmallPacketSize = DefaultSmallPacketSize
	}
	if o.Buffer.BlockSize <= 0 {
		o.Buffer.BlockSize = DefaultBlockSize
	}
	if o.Codec.Factory == nil {
		o.Codec.Factory = DefaultCodecFactory
	}
	if o.Backpressure.Disable {
		o.Backpressure.ConnHighWatermark = 0
		o.Backpressure.ConnLowWatermark = 0
		o.Backpressure.ConnHardLimit = 0
		o.Backpressure.RuntimeHardLimit = 0
	} else {
		if o.Backpressure.ConnHighWatermark <= 0 {
			o.Backpressure.ConnHighWatermark = DefaultConnHighWatermark
		}
		if o.Backpressure.ConnLowWatermark <= 0 {
			// Default low watermark is half of high (after high is normalized).
			o.Backpressure.ConnLowWatermark = o.Backpressure.ConnHighWatermark / 2
		}
		if o.Backpressure.ConnLowWatermark > o.Backpressure.ConnHighWatermark {
			o.Backpressure.ConnLowWatermark = o.Backpressure.ConnHighWatermark
		}
		if o.Backpressure.ConnHardLimit <= 0 {
			o.Backpressure.ConnHardLimit = DefaultConnHardLimit
		}
		if o.Backpressure.RuntimeHardLimit <= 0 {
			o.Backpressure.RuntimeHardLimit = DefaultRuntimeHardLimit
		}
	}
	if o.Timer.Tick <= 0 {
		o.Timer.Tick = DefaultTimingWheelTick
	}
	if o.Timer.WheelSize <= 0 {
		o.Timer.WheelSize = DefaultTimingWheelSize
	}
	if o.Observability.Logger == nil {
		o.Observability.Logger = logging.StdLogger{}
	}
	if o.Observability.Metrics == nil {
		o.Observability.Metrics = logging.NullMetrics{}
	}
	return o
}
