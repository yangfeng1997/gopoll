//go:build linux && amd64

package buffer

// Block 为缓冲链中未来的每帧元数据预留。V1 使用 OutboundBuffer 管理的
// 普通 [][]byte 块；此类型作为帧级记账的扩展点保留（例如为 writev
// 头/体分离提供独立的 header/body 缓冲区）
type Block struct {
	Data []byte
}

func NewBlock(size int) Block {
	return Block{Data: make([]byte, 0, size)}
}
