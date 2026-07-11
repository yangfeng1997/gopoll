//go:build linux && amd64

package poller

// EventKind 标识 Wait 返回的事件类型
type EventKind uint8

const (
	EventIO     EventKind = iota + 1 // fd I/O 事件（可读或可写）
	EventWakeup                      // 来自其他 goroutine 的 eventfd 唤醒
	EventTimer                       // timerfd tick 到期
)

// Attachment 携带与 epoll 集合中注册的 fd 关联的用户自定义数据。在 I/O 事件中通过
// Event 回传给调用者
type Attachment struct {
	FD       int
	UserData any
}

// Event 描述来自 poller 的单个事件
type Event struct {
	Kind        EventKind
	FD          int
	Readable    bool
	Writable    bool
	Hangup      bool
	Error       bool
	Attachment  *Attachment
	Expirations uint64
}
