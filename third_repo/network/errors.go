package network

import "errors"

// 哨兵错误。业务与 adapter 均可用 errors.Is 判断。
var (
	// ErrClosed 表示连接已关闭，Send/Close 等操作不再生效。
	ErrClosed = errors.New("network: connection closed")

	// ErrFrameTooLarge 表示单帧长度超过 Codec 配置的上限，连接会被关闭。
	ErrFrameTooLarge = errors.New("network: frame too large")

	// ErrNeedMore 表示当前缓冲区数据不足以解出一个完整帧，需等待更多数据。
	// 仅用于 Codec.Decode 内部返回，Dispatch 据此判断何时停止循环，不会向业务暴露。
	ErrNeedMore = errors.New("network: need more data")

	// ErrInvalidOption 表示 ServerConfig/ClientConfig 中存在非法配置项。
	ErrInvalidOption = errors.New("network: invalid option")
)
