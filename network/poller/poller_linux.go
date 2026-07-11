//go:build linux && amd64

package poller

import (
	"encoding/binary"
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

// Poller 是 Linux epoll 的抽象，管理一个 epoll fd、一个 eventfd（用于跨 goroutine
// 唤醒）以及可选的 timerfd（用于周期性 tick 唤醒）。它不支持并发使用；拥有该 Poller
// 的 EventLoop goroutine 是 Wait、AddRead、ModReadWrite、ModRead 和 Delete 的唯一
// 调用者。Wakeup 可以从任意 goroutine 安全调用
type Poller struct {
	epfd        int
	eventfd     int
	timerfd     int
	events      []unix.EpollEvent
	eventsOut   []Event
	attachments map[int]*Attachment
}

// Open 创建一个新的 Poller。如果 maxEvents <= 0，默认值为 1024。
// 如果 tick > 0，会设置 timerfd 每隔 tick 时长触发一次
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

	// 将 eventfd 加入 epoll 集合以接收唤醒通知
	if err := p.addSpecial(efd); err != nil {
		p.Close()
		return nil, err
	}

	// 将 timerfd 加入 epoll 集合以接收 tick 通知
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

// addSpecial 将内部 fd（eventfd 或 timerfd）以 EPOLLIN 兴趣注册到 epoll 集合中
func (p *Poller) addSpecial(fd int) error {
	ev := &unix.EpollEvent{
		Events: unix.EPOLLIN,
		Fd:     int32(fd),
	}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, ev)
}

// AddRead 将 fd 注册为可读监听。Attachment 会被存储并在后续 Event 中返回。如果
// edge 为 true，则使用 EPOLLET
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

// AddConnect 将 fd 注册为可写监听，用于检测非阻塞 connect(2) 的完成状态。
// EPOLLERR 和 EPOLLHUP 对于已连接的 socket 总是由内核上报，因此连接失败会表现为
// EPOLLHUP/EPOLLERR 事件伴随（或替代）EPOLLOUT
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

// ModReadWrite 将已注册的 fd 修改为同时监听可读和可写
func (p *Poller) ModReadWrite(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLIN | unix.EPOLLOUT | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// ModRead 将已注册的 fd 修改为仅监听可读
func (p *Poller) ModRead(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLIN | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// ModWrite 将已注册的 fd 修改为仅监听可写。用于在出站背压下暂停读取：fd 保持
// EPOLLOUT 注册（以便待发送数据仍能刷新），同时移除 EPOLLIN，这样快速生产者不会向
// 慢速消费者继续堆积数据
func (p *Poller) ModWrite(a *Attachment, edge bool) error {
	events := uint32(unix.EPOLLOUT | unix.EPOLLRDHUP)
	if edge {
		events |= unix.EPOLLET
	}
	ev := &unix.EpollEvent{Events: events, Fd: int32(a.FD)}
	return unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, a.FD, ev)
}

// Delete 从 epoll 集合中移除 fd 并丢弃其 attachment
func (p *Poller) Delete(fd int) error {
	defer delete(p.attachments, fd)
	err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, fd, nil)
	if err == nil || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EBADF) {
		return nil
	}
	return err
}

// Wakeup 向 eventfd 写入 1 以唤醒阻塞的 Wait 调用。可从任意 goroutine 安全调用。
// 在 EAGAIN（eventfd 计数器饱和）时返回 nil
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

// Wait 阻塞直到至少有一个事件就绪，然后返回最多 max 个事件。返回的切片仅在
// 下一次 Wait 调用之前有效
func (p *Poller) Wait(max int) ([]Event, error) {
	return p.WaitTimeout(max, -1)
}

// WaitTimeout 以毫秒为单位的 epoll 超时等待。零表示非阻塞轮询，负数表示阻塞。
// 返回的切片引用 Poller 自身存储，仅在下一次等待之前有效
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

// drainCounter 从 eventfd 或 timerfd 读取直到 EAGAIN，以重置就绪计数器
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

// Close 释放所有内核资源。可多次安全调用
func (p *Poller) Close() error {
	// 如果已创建，关闭 timerfd
	if p.timerfd >= 0 {
		unix.Close(p.timerfd)
		p.timerfd = -1
	}
	// 如果已创建，关闭 eventfd
	if p.eventfd >= 0 {
		unix.Close(p.eventfd)
		p.eventfd = -1
	}
	// 关闭 epoll fd。这是主要资源
	if p.epfd >= 0 {
		err := unix.Close(p.epfd)
		p.epfd = -1
		return err
	}
	return nil
}
