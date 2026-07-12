//go:build linux && amd64

package timer

// Callback 是定时器触发时执行的函数
type Callback func()

// Entry 表示一个已调度的定时器，可用于取消
type Entry struct {
	deadline  uint64
	cb        Callback
	cancelled bool
}

// Timer 是 EventLoop 本地的单层时间轮，每个 tick 逐桶推进，无全量扫描
type Timer struct {
	tick  uint64
	slots [][]*Entry
	size  uint64
}

// NewTimer 创建具有指定桶数的时间轮，size<=0 默认为 1024
func NewTimer(size int) *Timer {
	if size <= 0 {
		size = 1024
	}
	return &Timer{size: uint64(size), slots: make([][]*Entry, size)}
}

// After 在 delayTicks 个 tick 后执行 cb，delayTicks=0 视为 1
func (t *Timer) After(delayTicks uint64, cb Callback) *Entry {
	if delayTicks == 0 {
		delayTicks = 1
	}
	e := &Entry{deadline: t.tick + delayTicks, cb: cb}
	idx := e.deadline % t.size
	t.slots[idx] = append(t.slots[idx], e)
	return e
}

// Cancel 标记 entry 为已取消，nil Entry 安全
func (t *Timer) Cancel(e *Entry) {
	if e != nil {
		e.cancelled = true
	}
}

// Cancel 标记此定时器为已取消，nil 接收者安全
func (e *Entry) Cancel() {
	if e != nil {
		e.cancelled = true
	}
}

// Advance 推进一个 tick 并触发所有到期回调
func (t *Timer) Advance() {
	t.tick++
	idx := t.tick % t.size
	bucket := t.slots[idx]
	t.slots[idx] = nil
	for _, e := range bucket {
		if e.cancelled {
			continue
		}
		if e.deadline > t.tick {
			newIdx := e.deadline % t.size
			t.slots[newIdx] = append(t.slots[newIdx], e)
			continue
		}
		if e.cb != nil {
			e.cb()
		}
	}
}

// NowTick 返回当前 tick 计数
func (t *Timer) NowTick() uint64 { return t.tick }
