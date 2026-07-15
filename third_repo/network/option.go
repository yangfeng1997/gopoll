package network

import (
	"time"

	"gopoll/third_repo/network/internal/logger"
)

// ServerConfig 聚合 Server 的全部可配置项。字段而非函数式选项——
// 与仓库内 logger 包的配置风格保持一致（值结构体 + NewXxx 构造）。
type ServerConfig struct {
	// Network 监听协议，"tcp"/"tcp4"/"uds"，默认 "tcp"。
	Network string
	// Address 监听地址，如 ":9000" 或 uds 下的 socket 文件路径。
	Address string
	// Codec 帧编解码器，nil 时使用 DefaultCodec()。
	Codec Codec
	// NumLoop 事件循环数量，<=0 时由 adapter 决定默认值（通常为 GOMAXPROCS）。
	NumLoop int
	// Tick 若大于 0，则周期性调用 Handler（若实现了 Ticker）的 OnTick。
	Tick time.Duration
	// Logger 供 adapter 记录内部错误/致命事件，nil 时使用 logger.L()。
	Logger logger.Logger
}

// DefaultServerConfig 返回默认服务端配置：tcp 协议、DefaultCodec、
// 不限制事件循环数量、不启用 tick。
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Network: "tcp",
		Codec:   DefaultCodec(),
		Logger:  logger.L(),
	}
}

// ClientConfig 聚合 Client 的全部可配置项。与 ServerConfig 相比不含
// Network/Address——Client 是纯客户端，目标地址在 Dial 时才指定。
type ClientConfig struct {
	Codec   Codec
	NumLoop int
	Tick    time.Duration
	Logger  logger.Logger
}

// DefaultClientConfig 返回默认客户端配置。
func DefaultClientConfig() ClientConfig {
	return ClientConfig{
		Codec:  DefaultCodec(),
		Logger: logger.L(),
	}
}

func (c ServerConfig) normalize() ServerConfig {
	if c.Network == "" {
		c.Network = "tcp"
	}
	if c.Codec == nil {
		c.Codec = DefaultCodec()
	}
	if c.Logger == nil {
		c.Logger = logger.L()
	}
	return c
}

func (c ClientConfig) normalize() ClientConfig {
	if c.Codec == nil {
		c.Codec = DefaultCodec()
	}
	if c.Logger == nil {
		c.Logger = logger.L()
	}
	return c
}
