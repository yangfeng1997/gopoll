//go:build linux && amd64

package backpressure

// Conn 描述连接的出站队列背压状态
type Conn uint8

const (
	// Writable 表示待发送字节低于高水位线
	Writable Conn = iota
	// NonWritable 表示待发送字节超过高水位线但未超过硬限制
	NonWritable
	// HardLimitExceeded 表示待发送字节超过硬限制；应关闭连接且拒绝新的入队操作
	HardLimitExceeded
)

// Watermark 保存出站背压的高水位线和硬限制阈值
type Watermark struct {
	High int
	Hard int
}

// NewWatermark 使用给定的高水位线和硬限制构造 Watermark。任一限制的零值表示禁用
// 该阈值。
//
// 为确保构造函数不 panic 且不返回错误，颠倒的配置（high>0、hard>0 且 hard<high）
// 会通过交换两个值来规范化，使得 High<=Hard 始终成立。正确配置的调用者不受影响；
// 配置错误的调用者得到两种顺序中危害较小的那个，而不是 panic
func NewWatermark(high, hard int) Watermark {
	if high > 0 && hard > 0 && hard < high {
		high, hard = hard, high
	}
	return Watermark{High: high, Hard: hard}
}

// Check 根据给定的待发送字节数返回对应的背压 Conn 状态
func (w Watermark) Check(pending int) Conn {
	if w.Hard > 0 && pending > w.Hard {
		return HardLimitExceeded
	}
	if w.High > 0 && pending > w.High {
		return NonWritable
	}
	return Writable
}
