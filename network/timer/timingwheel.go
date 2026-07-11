//go:build linux && amd64

package timer

// Callback 是定时器触发时执行的函数类型
type Callback func()

// Entry 表示一个已调度的定时器回调
type Entry struct {
	deadline  uint64
	cb        Callback
	cancelled bool
	next      *Entry
}

// TimingWheel 是 EventLoop 本地的时间轮，通过在每个 tick 逐桶推进来避免全量扫描
type TimingWheel struct {
	tick  uint64
	slots [][]*Entry
	size  uint64
}

// NewTimingWheel 创建具有指定桶数的时间轮。如果 size <= 0，默认值为 1024
func NewTimingWheel(size int) *TimingWheel {
	if size <= 0 {
		size = 1024
	}
	return &TimingWheel{size: uint64(size), slots: make([][]*Entry, size)}
}

// After 调度 cb 在 delayTicks 个 tick 后执行。delayTicks 为 0 时视为 1。返回
// 可用于取消定时器的 Entry
func (w *TimingWheel) After(delayTicks uint64, cb Callback) *Entry {
	if delayTicks == 0 {
		delayTicks = 1
	}
	e := &Entry{deadline: w.tick + delayTicks, cb: cb}
	idx := e.deadline % w.size
	w.slots[idx] = append(w.slots[idx], e)
	return e
}

// Cancel 将 entry 标记为已取消。对 nil Entry 调用是安全的
func (w *TimingWheel) Cancel(e *Entry) {
	if e != nil {
		e.cancelled = true
	}
}

// Cancel 将此定时器标记为已取消，其回调不会触发。可从所属循环中安全调用。nil
// 接收者上无操作
func (e *Entry) Cancel() {
	if e != nil {
		e.cancelled = true
	}
}

// Advance 将时间轮向前推进一个 tick，并触发所有已到达截止时间的定时器。截止时间
// 仍在未来的 Entry 会被重新插入到对应的桶中
func (w *TimingWheel) Advance() {
	w.tick++
	idx := w.tick % w.size
	bucket := w.slots[idx]
	w.slots[idx] = nil
	for _, e := range bucket {
		if e.cancelled {
			continue
		}
		if e.deadline > w.tick {
			newIdx := e.deadline % w.size
			w.slots[newIdx] = append(w.slots[newIdx], e)
			continue
		}
		if e.cb != nil {
			e.cb()
		}
	}
}

// NowTick 返回当前的 tick 计数
func (w *TimingWheel) NowTick() uint64 { return w.tick }
