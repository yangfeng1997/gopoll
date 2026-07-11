//go:build linux && amd64

package option

import (
	"time"

	"gopoll/network/codec"
)

const (
	DefaultNumEventLoop           = 0
	DefaultReuseAddr              = true
	DefaultReusePort              = true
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
	DefaultTCPNoDelay             = true
	DefaultKeepAlive              = true
	DefaultMaxTasksPerTick        = 256
)

const DefaultTimingWheelTick = 100 * time.Millisecond

// DefaultCodecFactory produces a length-field codec that uses the configured
// MaxFrameSize as the frame-size limit and MaxPacketSize as the envelope limit.
var DefaultCodecFactory CodecFactory = func(b BufferOption) codec.Codec {
	return codec.NewLengthFieldCodec(b.MaxPacketSize, b.MaxFrameSize)
}
