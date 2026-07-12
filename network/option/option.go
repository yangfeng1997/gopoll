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
	Network string
	Address string
	Backlog int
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
	// IdleTimeout 关闭在此时间段内无读活动的连接。零值禁用空闲超时
	IdleTimeout time.Duration
	// HeartbeatInterval 安排周期性心跳回调。零值禁用
	HeartbeatInterval time.Duration
	// WriteTimeout 关闭自上次写入入队以来在此时间段内待写数据
	// 未完全刷新的连接。零值禁用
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

// CodecFactory 从 BufferOption 设置创建 codec.Codec。所属的 EventLoop
// 在每个已建立的连接上调用该工厂一次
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
	// Logger 接收启动/关闭/错误消息。nil 默认使用 stderr 日志器；
	// 热路径从不记录日志。基准测试应安装 NullLogger
	Logger logging.Logger
	// Metrics 是低开销运行时计数器钩子。nil 默认使用 NullMetrics
	//（热路径零开销）
	Metrics logging.Metrics
}

func DefaultNetworkOption() NetworkOption {
	return NetworkOption{
		Listener: ListenerOption{
			Backlog: DefaultBacklog,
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
	// 网络类型仅支持 TCP IPv4 与 UDS：""/"tcp"/"tcp4" 统一为 "tcp4"，"uds" 保持
	// 其他值原样保留，由 listener/connector 拒绝
	switch o.Listener.Network {
	case "", "tcp", "tcp4":
		o.Listener.Network = "tcp4"
	case "uds":
		o.Listener.Network = "uds"
	}
	if o.EventLoop.NumEventLoop <= 0 {
		o.EventLoop.NumEventLoop = runtime.GOMAXPROCS(0)
	}
	if o.EventLoop.HighWatermark <= 0 {
		o.EventLoop.HighWatermark = DefaultEventLoopHighWatermark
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
	// MaxFrameSize 不能超过 MaxPacketSize。如果用户显式设置了更大的
	// 帧大小，将其截断以保持信封/帧语义一致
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
			// 默认低水位线为高水位线的一半（在高水位线标准化之后）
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
