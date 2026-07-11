//go:build linux && amd64

package option

import (
	"time"

	"gopoll/network/codec"
)

const (
	DefaultNumEventLoop           = 0
	DefaultBacklog                = 1024
	DefaultReadBufferSize         = 64 * 1024
	DefaultWriteBufferSize        = 64 * 1024
	DefaultMaxPacketSize          = 1 * 1024 * 1024
	DefaultMaxFrameSize           = DefaultMaxPacketSize
	DefaultSmallPacketSize        = 4 * 1024
	DefaultBlockSize              = 8 * 1024
	DefaultMaxPollEvents          = 1024
	DefaultReadBudget             = 256 * 1024
	DefaultWriteBudget            = 256 * 1024
	DefaultMaxPacketsPerRead      = 64
	DefaultConnHighWatermark      = 1 * 1024 * 1024
	DefaultConnLowWatermark       = DefaultConnHighWatermark / 2
	DefaultConnHardLimit          = 4 * 1024 * 1024
	DefaultRuntimeHardLimit       = 64 * 1024 * 1024
	DefaultEventLoopHighWatermark = 8 * 1024 * 1024
	DefaultTimingWheelSize        = 1024
	DefaultMaxTasksPerTick        = 256
)

const DefaultTimingWheelTick = 100 * time.Millisecond

// DefaultCodecFactory 生成一个长度字段编解码器，使用配置的 MaxFrameSize
// 作为帧大小限制，MaxPacketSize 作为信封限制
var DefaultCodecFactory CodecFactory = func(b BufferOption) codec.Codec {
	return codec.NewLengthFieldCodec(b.MaxPacketSize, b.MaxFrameSize)
}
