//go:build linux && amd64

package poller

import (
	"encoding/binary"
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

// Poller is a Linux epoll abstraction that manages an epoll fd, an eventfd
// (for cross-goroutine wakeup), and optionally a timerfd (for periodic tick
// wakeup). It is not safe for concurrent use; the owning EventLoop goroutine
// is the only caller of Wait, AddRead, ModReadWrite, ModRead, and Delete.
// Wakeup is safe to call from any goroutine.
type Poller struct {
	epfd        int
	eventfd     int
	timerfd     int
	events      []unix.EpollEvent
	eventsOut   []Event
	attachments map[int]*Attachment
}

// Open creates a new Poller. If maxEvents <= 0, it defaults to 1024.
// If tick > 0, a timerfd is armed to fire every tick duration.
func Open(maxEvents int, tick time.Duration) (*Poller, error) {
	if maxEvents <= 0 {
		maxEvents = 1024
	}

	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}

	efd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		unix.Close(epfd)
		return nil, err
	}

	tfd, err := unix.TimerfdCreate(unix.CLOCK_MONOTONIC, unix.TFD_NONBLOCK|unix.TFD_CLOEXEC)
	if err != nil {
		unix.Close(efd)
		unix.Close(epfd)
		return nil, err
	}

	p := &Poller{
		epfd:        epfd,
		eventfd:     efd,
		timerfd:     tfd,
		events:      make([]unix.EpollEvent, maxEvents),
		eventsOut:   make([]Event, maxEvents),
		attachments: make(map[int]*Attachment),
	}

	// Add eventfd to epoll set for wakeup notifications.
	if err := p.addSpecial(efd); err != nil {
		p.Close()
		return nil, err
	}

	// Add timerfd to epoll set for tick notifications.
	if err := p.addSpecial(tfd); err != nil {
		p.Close()
		return nil, err
	}

	if tick > 0 {
		spec := unix.ItimerSpec{
			Interval: unix.NsecToTimespec(tick.Nanoseconds()),
			Value:    unix.NsecToTimespec(tick.Nanoseconds()),
		}
		if err := unix.TimerfdSettime(tfd, 0, &spec, nil); err != nil {
			p.Close()
			return nil, err
		}
	}

	return p, nil
}

// addSpecial registers an internal fd (eventfd or timerfd) into the epoll set
// with EPOLLIN interest.
func (p *Poller) addSpecial(fd int) error {
	ev := &unix.EpollEvent{
		Events: unix.EPOLLIN,
		Fd:     int32(fd),
	}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, ev)
}

// AddRead registers fd for readability. The Attachment is stored and returned
// in subsequent Event structs. If edge is true, EPOLLET is used.
func (p *Poller) AddRead(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLIN | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, a.FD, ev); err != nil {
		return err
	}
	p.attachments[a.FD] = a
	return nil
}

// AddConnect registers fd for writability to detect non-blocking connect(2)
// completion. EPOLLERR and EPOLLHUP are always reported by the kernel for
// connected sockets, so a connect failure surfaces as an EPOLLHUP/EPOLLERR
// event alongside (or instead of) EPOLLOUT.
func (p *Poller) AddConnect(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLOUT)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, a.FD, ev); err != nil {
		return err
	}
	p.attachments[a.FD] = a
	return nil
}

// ModReadWrite changes an already-registered fd to watch both readability
// and writability.
func (p *Poller) ModReadWrite(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLIN | unix.EPOLLOUT | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// ModRead changes an already-registered fd to watch only readability.
func (p *Poller) ModRead(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLIN | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// ModWrite changes an already-registered fd to watch only writability. This is
// used to pause reads under outbound backpressure: the fd stays registered for
// EPOLLOUT (so pending writes still flush) while EPOLLIN is removed so a fast
// producer cannot pile more data onto a slow consumer.
func (p *Poller) ModWrite(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLOUT | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// Delete removes fd from the epoll set and drops its attachment.
func (p *Poller) Delete(fd int) error {
	defer delete(p.attachments, fd)
	err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, fd, nil)
	if err == nil || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EBADF) {
		return nil
	}
	return err
}

// Wakeup writes 1 to the eventfd to wake a blocked Wait call. Safe to call
// from any goroutine. Returns nil on EAGAIN (eventfd counter saturated).
func (p *Poller) Wakeup() error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], 1)
	for {
		_, err := unix.Write(p.eventfd, buf[:])
		if err == nil || err == unix.EAGAIN {
			return nil
		}
		if err == unix.EINTR {
			continue
		}
		return err
	}
}

// Wait blocks until at least one event is ready, then returns up to max
// events. The returned slice is valid only until the next Wait call.
func (p *Poller) Wait(max int) ([]Event, error) {
	return p.WaitTimeout(max, -1)
}

// WaitTimeout waits with an epoll timeout in milliseconds. Zero is a
// non-blocking poll and a negative timeout blocks. The returned slice aliases
// Poller-owned storage and is valid only until the next wait.
func (p *Poller) WaitTimeout(max int, timeoutMS int) ([]Event, error) {
	if max <= 0 || max > len(p.events) {
		max = len(p.events)
	}

	n, err := unix.EpollWait(p.epfd, p.events[:max], timeoutMS)
	if err != nil {
		if err == unix.EINTR {
			return nil, nil
		}
		return nil, err
	}

	out := p.eventsOut[:0]
	for i := 0; i < n; i++ {
		ev := p.events[i]
		fd := int(ev.Fd)

		if fd == p.eventfd {
			p.drainCounter(fd)
			out = append(out, Event{Kind: EventWakeup, FD: fd})
			continue
		}

		if fd == p.timerfd {
			expirations := p.drainCounter(fd)
			out = append(out, Event{Kind: EventTimer, FD: fd, Expirations: expirations})
			continue
		}

		out = append(out, Event{
			Kind:       EventIO,
			FD:         fd,
			Readable:   ev.Events&unix.EPOLLIN != 0,
			Writable:   ev.Events&unix.EPOLLOUT != 0,
			Hangup:     ev.Events&(unix.EPOLLHUP|unix.EPOLLRDHUP) != 0,
			Error:      ev.Events&unix.EPOLLERR != 0,
			Attachment: p.attachments[fd],
		})
	}
	return out, nil
}

// drainCounter reads from an eventfd or timerfd until EAGAIN to reset the
// ready counter.
func (p *Poller) drainCounter(fd int) uint64 {
	var buf [8]byte
	var total uint64
	for {
		n, err := unix.Read(fd, buf[:])
		if n == len(buf) {
			value := binary.LittleEndian.Uint64(buf[:])
			if ^uint64(0)-total < value {
				total = ^uint64(0)
			} else {
				total += value
			}
		}
		if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			return total
		}
		if err != nil {
			return total
		}
	}
}

// Close releases all kernel resources. It is safe to call multiple times.
func (p *Poller) Close() error {
	// Close timerfd if it was created.
	if p.timerfd >= 0 {
		unix.Close(p.timerfd)
		p.timerfd = -1
	}
	// Close eventfd if it was created.
	if p.eventfd >= 0 {
		unix.Close(p.eventfd)
		p.eventfd = -1
	}
	// Close epoll fd. This is the primary resource.
	if p.epfd >= 0 {
		err := unix.Close(p.epfd)
		p.epfd = -1
		return err
	}
	return nil
}
