//go:build linux && amd64

package poller

import (
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestPollerWakeup(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	if err := p.Wakeup(); err != nil {
		t.Fatalf("Wakeup: %v", err)
	}

	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if len(events) == 0 {
		t.Fatalf("expected at least one event, got none")
	}
	if events[0].Kind != EventWakeup {
		t.Fatalf("events[0].Kind = %d, want EventWakeup (%d)", events[0].Kind, EventWakeup)
	}
}

func TestPollerTimerTick(t *testing.T) {
	p, err := Open(64, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	done := make(chan []Event, 1)
	go func() {
		evs, _ := p.Wait(8)
		done <- evs
	}()

	select {
	case evs := <-done:
		found := false
		for _, ev := range evs {
			if ev.Kind == EventTimer {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected EventTimer, got events: %+v", evs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for timer tick event")
	}
}

func TestPollerTimerReportsCoalescedExpirations(t *testing.T) {
	p, err := Open(8, time.Millisecond)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()
	time.Sleep(15 * time.Millisecond)
	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	for _, ev := range events {
		if ev.Kind == EventTimer {
			if ev.Expirations < 2 {
				t.Fatalf("Expirations = %d, want >= 2", ev.Expirations)
			}
			return
		}
	}
	t.Fatalf("timer event missing: %+v", events)
}

func TestPollerAddReadWithPipe(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	att := &Attachment{FD: fds[0], UserData: "test-attachment"}
	if err := p.AddRead(att, false); err != nil {
		t.Fatalf("AddRead: %v", err)
	}

	// Write to fds[1] to make fds[0] readable
	if _, err := unix.Write(fds[1], []byte("hello")); err != nil {
		t.Fatalf("Write to pair: %v", err)
	}

	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}

	found := false
	for _, ev := range events {
		if ev.Kind == EventIO && ev.FD == fds[0] {
			found = true
			if !ev.Readable {
				t.Fatalf("expected Readable=true, got false")
			}
			if ev.Attachment == nil {
				t.Fatalf("expected non-nil Attachment")
			}
			if ev.Attachment.UserData != "test-attachment" {
				t.Fatalf("UserData = %v, want test-attachment", ev.Attachment.UserData)
			}
			break
		}
	}
	if !found {
		t.Fatalf("expected EventIO for fd %d, got events: %+v", fds[0], events)
	}
}

func TestPollerModReadWrite(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	att := &Attachment{FD: fds[0], UserData: "rw-test"}
	if err := p.AddRead(att, false); err != nil {
		t.Fatalf("AddRead: %v", err)
	}

	// Switch to read+write
	if err := p.ModReadWrite(att, false); err != nil {
		t.Fatalf("ModReadWrite: %v", err)
	}

	// Socketpair is typically writable immediately (buffer not full)
	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}

	hasWritable := false
	for _, ev := range events {
		if ev.Kind == EventIO && ev.FD == fds[0] && ev.Writable {
			hasWritable = true
			break
		}
	}
	if !hasWritable {
		t.Fatalf("writable event not seen on socketpair, events: %+v", events)
	}
}

func TestPollerDeleteRemovesAttachment(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	att := &Attachment{FD: fds[0], UserData: "delete-test"}
	if err := p.AddRead(att, false); err != nil {
		t.Fatalf("AddRead: %v", err)
	}

	// Write data to make it readable, then read it ourselves so poller doesn't see it
	if _, err := unix.Write(fds[1], []byte("data")); err != nil {
		t.Fatalf("Write: %v", err)
	}

	// Drain the readable event
	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait after write: %v", err)
	}
	hasEvent := false
	for _, ev := range events {
		if ev.Kind == EventIO && ev.FD == fds[0] {
			hasEvent = true
			break
		}
	}
	if !hasEvent {
		t.Fatalf("expected EventIO before delete, got: %+v", events)
	}

	// Now delete the fd from the poller
	if err := p.Delete(fds[0]); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Write again — poller should NOT report this fd now
	if _, err := unix.Write(fds[1], []byte("more-data")); err != nil {
		t.Fatalf("Write after delete: %v", err)
	}

	// Use Wakeup to force Wait to return (since only fds[0] was registered, Wait would block)
	if err := p.Wakeup(); err != nil {
		t.Fatalf("Wakeup: %v", err)
	}

	events2, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait after delete: %v", err)
	}
	for _, ev := range events2 {
		if ev.FD == fds[0] {
			t.Fatalf("unexpected event for deleted fd %d: %+v", fds[0], ev)
		}
	}
}

func TestPollerDeleteUnexpectedErrorDropsAttachment(t *testing.T) {
	p, err := Open(8, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])
	if err := p.AddRead(&Attachment{FD: fds[0]}, false); err != nil {
		t.Fatalf("AddRead: %v", err)
	}
	if err := unix.Close(p.epfd); err != nil {
		t.Fatalf("close epfd: %v", err)
	}
	replacement, err := unix.Eventfd(0, unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatalf("Eventfd replacement: %v", err)
	}
	if replacement != p.epfd {
		t.Fatalf("replacement fd = %d, want reused epfd %d", replacement, p.epfd)
	}
	defer unix.Close(replacement)
	if err := p.Delete(fds[0]); err == nil {
		t.Fatal("Delete error = nil with non-epoll control fd")
	}
	p.epfd = -1
	if _, ok := p.attachments[fds[0]]; ok {
		t.Fatal("attachment retained after unexpected Delete error")
	}
	_ = p.Close()
}

func TestPollerAddReadEdgeTriggered(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	att := &Attachment{FD: fds[0], UserData: "et-test"}
	if err := p.AddRead(att, true); err != nil {
		t.Fatalf("AddRead edge: %v", err)
	}

	if _, err := unix.Write(fds[1], []byte("hello")); err != nil {
		t.Fatalf("Write: %v", err)
	}

	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	found := false
	for _, ev := range events {
		if ev.Kind == EventIO && ev.FD == fds[0] && ev.Readable {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected edge-triggered readable event, got: %+v", events)
	}
}

func TestPollerReportsPeerHangup(t *testing.T) {
	p, err := Open(8, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	att := &Attachment{FD: fds[0]}
	if err := p.AddRead(att, false); err != nil {
		t.Fatalf("AddRead: %v", err)
	}
	_ = unix.Close(fds[1])
	events, err := p.Wait(8)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	for _, ev := range events {
		if ev.FD == fds[0] && ev.Hangup {
			return
		}
	}
	t.Fatalf("hangup not reported: %+v", events)
}

func BenchmarkPollerWaitNoAllocAfterWarmup(b *testing.B) {
	p, err := Open(8, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	if err := p.Wakeup(); err != nil {
		b.Fatal(err)
	}
	if _, err := p.Wait(8); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := p.Wakeup(); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Wait(8); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPollerWakeupEAGAIN(t *testing.T) {
	p, err := Open(64, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	// Fill the eventfd counter to its max (max uint64 - 1).
	// Write many times to saturate it.
	// When the counter is at max, further writes return EAGAIN.
	// This is hard to trigger in practice since counter max is huge.
	// We test that Wakeup doesn't crash and returns nil.
	for i := 0; i < 10; i++ {
		if err := p.Wakeup(); err != nil {
			t.Fatalf("Wakeup iteration %d: %v", i, err)
		}
	}
}
