//go:build linux && amd64

package buffer

// Block is reserved for future per-frame metadata in the buffer chain. V1 uses
// plain [][]byte blocks managed by OutboundBuffer; this type is kept as the
// extension point for frame-level accounting (e.g. separate header/body buffers
// for writev header/body splitting).
type Block struct {
	Data []byte
}

func NewBlock(size int) Block {
	return Block{Data: make([]byte, 0, size)}
}
