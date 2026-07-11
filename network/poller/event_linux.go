//go:build linux && amd64

package poller

// EventKind identifies the type of event returned by Wait.
type EventKind uint8

const (
	EventIO     EventKind = iota + 1 // fd I/O event (readable or writable)
	EventWakeup                      // eventfd wakeup from another goroutine
	EventTimer                       // timerfd tick expiration
)

// Attachment carries the user-defined data associated with an fd registered
// in the epoll set. It is passed back to the caller in Event on I/O events.
type Attachment struct {
	FD       int
	UserData any
}

// Event describes a single event from the poller.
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
