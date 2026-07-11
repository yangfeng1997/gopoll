//go:build linux && amd64

package eventloop

import (
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopoll/network/codec"
	"gopoll/network/connection"
	"gopoll/network/handler"
	"gopoll/network/internal/connstate"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/poller"

	"golang.org/x/sys/unix"
)

const drainPanic = "eventloop: concurrent or reentrant TaskQueue.Drain"

func runOnceForTest(l *EventLoop, maxTasks int) (int, bool) {
	return l.tasks.Drain(maxTasks)
}

func TestTaskQueueDrain(t *testing.T) {
	q := NewTaskQueue()
	count := 0
	if becameNonEmpty := q.Push(func() { count++ }); !becameNonEmpty {
		t.Fatal("first Push should report non-empty transition")
	}
	if becameNonEmpty := q.Push(func() { count++ }); becameNonEmpty {
		t.Fatal("second Push should not report non-empty transition")
	}
	executed, remaining := q.Drain(8)
	if executed != 2 || remaining || count != 2 {
		t.Fatalf("Drain = (%d, %v), executed count = %d, want (2, false), 2", executed, remaining, count)
	}
}

func TestTaskQueueDrainEmptyReturnsZero(t *testing.T) {
	q := NewTaskQueue()
	if executed, remaining := q.Drain(8); executed != 0 || remaining {
		t.Fatalf("Drain on empty queue = (%d, %v), want (0, false)", executed, remaining)
	}
}

func TestTaskQueueDrainMaxPlusOnePreservesWakeupState(t *testing.T) {
	q := NewTaskQueue()
	const max = 8
	var count int
	for i := 0; i < max+1; i++ {
		q.Push(func() { count++ })
	}

	if executed, remaining := q.Drain(max); executed != max || !remaining {
		t.Fatalf("first Drain = (%d, %v), want (%d, true)", executed, remaining, max)
	}
	if count != max {
		t.Fatalf("count after first Drain = %d, want %d", count, max)
	}
	if executed, remaining := q.Drain(max); executed != 1 || remaining {
		t.Fatalf("second Drain = (%d, %v), want (1, false)", executed, remaining)
	}
	if count != max+1 {
		t.Fatalf("count after second Drain = %d, want %d", count, max+1)
	}
}

func TestTaskQueueLargeBacklogDrainsFIFO(t *testing.T) {
	q := NewTaskQueue()
	const total = 4097
	const batchSize = 31
	seen := make([]int, 0, total)
	for i := 0; i < total; i++ {
		index := i
		q.Push(func() { seen = append(seen, index) })
	}

	for len(seen) < total {
		executed, remaining := q.Drain(batchSize)
		if executed == 0 {
			t.Fatal("Drain returned zero with backlog")
		}
		if wantRemaining := len(seen) < total; remaining != wantRemaining {
			t.Fatalf("remaining after %d tasks = %v, want %v", len(seen), remaining, wantRemaining)
		}
	}
	for i, got := range seen {
		if got != i {
			t.Fatalf("seen[%d] = %d, want FIFO value %d", i, got, i)
		}
	}
}

func TestTaskQueueDrainClearsSourceAndBatchSlots(t *testing.T) {
	type captured struct{ value int }
	q := NewTaskQueue()
	objects := make([]*captured, 3)
	for i := range objects {
		objects[i] = &captured{value: i}
		object := objects[i]
		q.Push(func() { _ = object.value })
	}

	executed, remaining := q.Drain(2)
	if executed != 2 || !remaining {
		t.Fatalf("Drain = (%d, %v), want (2, true)", executed, remaining)
	}
	if q.head != 2 || q.tail != 3 || q.size != 1 || len(q.ring) != 16 {
		t.Fatalf("queue state = head %d tail %d size %d cap %d, want 2, 3, 1, 16", q.head, q.tail, q.size, len(q.ring))
	}
	if q.ring[0] != nil || q.ring[1] != nil {
		t.Fatal("executed source slots retain captured closures")
	}
	if q.ring[2] == nil {
		t.Fatal("remaining source slot was cleared")
	}
	if q.batch[0] != nil || q.batch[1] != nil {
		t.Fatal("batch slots retain captured closures")
	}
}

func TestTaskQueueDrainMaxDefaultWhenNonPositive(t *testing.T) {
	q := NewTaskQueue()
	for i := 0; i < 3; i++ {
		q.Push(func() {})
	}
	if executed, remaining := q.Drain(0); executed != 3 || remaining {
		t.Fatalf("Drain(0) = (%d, %v), want (3, false)", executed, remaining)
	}
}

func TestTaskQueueDrainDoesNotHoldLockDuringExecution(t *testing.T) {
	q := NewTaskQueue()
	pushed := false
	q.Push(func() {
		q.Push(func() { pushed = true })
	})
	executed, remaining := q.Drain(8)
	if executed != 1 || remaining {
		t.Fatalf("first Drain = (%d, %v), want (1, false snapshot)", executed, remaining)
	}
	if pushed {
		t.Fatal("re-pushed task ran in the same Drain batch")
	}
	if executed, remaining := q.Drain(8); executed != 1 || remaining || !pushed {
		t.Fatalf("next Drain = (%d, %v), pushed = %v, want (1, false), true", executed, remaining, pushed)
	}
}

func TestTaskQueueReentrantDrainPanics(t *testing.T) {
	q := NewTaskQueue()
	var recovered any
	q.Push(func() {
		func() {
			defer func() { recovered = recover() }()
			q.Drain(1)
		}()
	})
	if executed, remaining := q.Drain(1); executed != 1 || remaining {
		t.Fatalf("outer Drain = (%d, %v), want (1, false)", executed, remaining)
	}
	if recovered != drainPanic {
		t.Fatalf("reentrant Drain panic = %v, want %q", recovered, drainPanic)
	}
}

func TestTaskQueueConcurrentDrainPanics(t *testing.T) {
	q := NewTaskQueue()
	started := make(chan struct{})
	release := make(chan struct{})
	q.Push(func() {
		close(started)
		<-release
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.Drain(1)
	}()
	<-started

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		q.Drain(1)
	}()
	close(release)
	<-done
	if recovered != drainPanic {
		t.Fatalf("concurrent Drain panic = %v, want %q", recovered, drainPanic)
	}
}

func TestTaskQueueDrainPanicCleansInternalState(t *testing.T) {
	q := NewTaskQueue()
	q.Push(func() { panic("task failed") })
	func() {
		defer func() {
			if recovered := recover(); recovered != "task failed" {
				t.Fatalf("task panic = %v, want task failed", recovered)
			}
		}()
		q.Drain(1)
	}()

	if q.draining.Load() {
		t.Fatal("draining guard remained set after task panic")
	}
	if q.batch[0] != nil {
		t.Fatal("batch retained task after panic")
	}

	// This recovery exists only to inspect TaskQueue's deferred cleanup. The
	// production EventLoop.Run does not recover per task or continue its loop.
	q.Push(func() {})
	if executed, remaining := q.Drain(1); executed != 1 || remaining {
		t.Fatalf("Drain after test recovery = (%d, %v), want (1, false)", executed, remaining)
	}
}

func TestTaskQueueConcurrentPushDrainExactlyOnce(t *testing.T) {
	q := NewTaskQueue()
	const producers = 8
	const perProducer = 500
	const total = producers * perProducer
	counts := make([]atomic.Int32, total)

	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for producer := 0; producer < producers; producer++ {
		producer := producer
		go func() {
			defer producersWG.Done()
			for i := 0; i < perProducer; i++ {
				index := producer*perProducer + i
				q.Push(func() { counts[index].Add(1) })
			}
		}()
	}
	producersDone := make(chan struct{})
	go func() {
		producersWG.Wait()
		close(producersDone)
	}()

outer:
	for {
		select {
		case <-producersDone:
			// Producers have all returned. Once we observe this, every Push
			// that will ever happen has already happened, so a Drain started
			// here sees the final state. We must keep draining until a Drain
			// that began after observing producersDone reports the queue is
			// truly empty; otherwise a Drain taken just before the last Push
			// could return an empty snapshot and let us exit with work pending.
			for {
				executed, remaining := q.Drain(256)
				if executed == 0 && !remaining {
					break outer
				}
			}
		default:
			executed, _ := q.Drain(256)
			if executed == 0 {
				runtime.Gosched()
			}
		}
	}

	for index := range counts {
		if got := counts[index].Load(); got != 1 {
			t.Fatalf("task %d executed %d times, want exactly once", index, got)
		}
	}
}

func TestTaskQueueInterleavedDrainPushKeepsRingCapacityAndFIFO(t *testing.T) {
	var q TaskQueue
	const backlog = 4096
	const rounds = 32768
	seen := make([]int, 0, backlog+rounds)
	for i := 0; i < backlog; i++ {
		value := i
		q.Push(func() { seen = append(seen, value) })
	}
	initialCapacity := len(q.ring)
	for i := 0; i < rounds; i++ {
		if executed, remaining := q.Drain(1); executed != 1 || !remaining {
			t.Fatalf("round %d Drain = (%d, %v), want (1, true)", i, executed, remaining)
		}
		value := backlog + i
		if becameNonEmpty := q.Push(func() { seen = append(seen, value) }); becameNonEmpty {
			t.Fatalf("round %d Push reported empty transition with full backlog", i)
		}
		if len(q.ring) != initialCapacity || q.size != backlog {
			t.Fatalf("round %d ring capacity/size = %d/%d, want %d/%d", i, len(q.ring), q.size, initialCapacity, backlog)
		}
	}
	for q.size > 0 {
		q.Drain(256)
	}
	for i, got := range seen {
		if got != i {
			t.Fatalf("seen[%d] = %d, want %d", i, got, i)
		}
	}
}

func BenchmarkTaskQueueDrainNoAllocAfterWarmup(b *testing.B) {
	q := NewTaskQueue()
	for i := 0; i < 256; i++ {
		q.Push(func() {})
	}
	q.Drain(256)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Push(func() {})
		q.Drain(1)
	}
}

func BenchmarkTaskQueueInterleavedBacklog(b *testing.B) {
	const backlog = 65536
	q := NewTaskQueue()
	for i := 0; i < backlog; i++ {
		q.Push(func() {})
	}
	capacity := len(q.ring)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Drain(1)
		q.Push(func() {})
	}
	b.StopTimer()
	if len(q.ring) != capacity || q.size != backlog {
		b.Fatalf("ring capacity/size = %d/%d, want %d/%d", len(q.ring), q.size, capacity, backlog)
	}
}

func TestEventLoopNewNormalizesOptions(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if l.ID() != 0 {
		t.Fatalf("ID = %d, want 0", l.ID())
	}
}

func TestEventLoopSubmitNilReturnsError(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.Submit(nil); err != neterr.ErrInvalidOption {
		t.Fatalf("Submit(nil) = %v, want ErrInvalidOption", err)
	}
}

func TestEventLoopSubmitExecutesOnPrivateDrainHelper(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	var ran atomic.Int32
	for i := 0; i < 3; i++ {
		if err := l.Submit(func() { ran.Add(1) }); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	executed, remaining := runOnceForTest(l, 8)
	if executed != 3 || remaining {
		t.Fatalf("RunOnceForTest = (%d, %v), want (3, false)", executed, remaining)
	}
	if got := ran.Load(); got != 3 {
		t.Fatalf("ran = %d, want 3", got)
	}
}

func TestEventLoopPrivateDrainHelperPartial(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	var ran atomic.Int32
	for i := 0; i < 5; i++ {
		_ = l.Submit(func() { ran.Add(1) })
	}
	if executed, remaining := runOnceForTest(l, 2); executed != 2 || !remaining {
		t.Fatalf("first RunOnceForTest = (%d, %v), want (2, true)", executed, remaining)
	}
	if executed, remaining := runOnceForTest(l, 8); executed != 3 || remaining {
		t.Fatalf("second RunOnceForTest = (%d, %v), want (3, false)", executed, remaining)
	}
}

func TestEventLoopSubmitFromTaskDoesNotDeadlock(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	var laterRan atomic.Int32
	_ = l.Submit(func() {
		_ = l.Submit(func() { laterRan.Add(1) })
	})
	done := make(chan struct{})
	go func() {
		runOnceForTest(l, 8)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunOnceForTest deadlocked on Submit-from-task")
	}
	if executed, remaining := runOnceForTest(l, 8); executed != 1 || remaining {
		t.Fatalf("next RunOnceForTest = (%d, %v), want (1, false)", executed, remaining)
	}
	if got := laterRan.Load(); got != 1 {
		t.Fatalf("laterRan = %d, want 1", got)
	}
}

func TestCleanupRemovesClosedButRegisteredConnection(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])
	if err := l.registerAccepted(&fdHandle{fd: fds[0]}, handler.HandlerFunc(func(handler.Connection, packet.PacketView) {})); err != nil {
		t.Fatalf("registerAccepted: %v", err)
	}
	owner := l.owners[fds[0]]
	if owner == nil || !owner.CloseDirect() {
		t.Fatal("failed to create closed-but-registered state")
	}
	done := make(chan struct{})
	go func() {
		l.cleanup()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cleanup looped forever on closed-but-registered connection")
	}
	if len(l.connections) != 0 || len(l.owners) != 0 || len(l.conns) != 0 {
		t.Fatalf("cleanup retained connections/owners/conns = %d/%d/%d", len(l.connections), len(l.owners), len(l.conns))
	}
	if err := unix.Close(fds[0]); !errors.Is(err, unix.EBADF) {
		t.Fatalf("connection fd close = %v, want EBADF", err)
	}
}

func TestRegisterAcceptedAddReadFailureLeavesNoState(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer l.cleanup()
	// An invalid fd makes the poller's AddRead fail, exercising the failure
	// path before any global or local map entry is written.
	invalidFD := -1
	err := l.registerAccepted(&fdHandle{fd: invalidFD}, handler.HandlerFunc(func(handler.Connection, packet.PacketView) {}))
	if err == nil {
		t.Fatal("registerAccepted with invalid fd unexpectedly succeeded")
	}
	if len(l.connections) != 0 || len(l.owners) != 0 || len(l.conns) != 0 {
		t.Fatalf("registerAccepted failure leaked state: connections=%d owners=%d conns=%d", len(l.connections), len(l.owners), len(l.conns))
	}
}

func TestLookupLocalRejectsStaleGeneration(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer l.cleanup()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])
	if err := l.registerAccepted(&fdHandle{fd: fds[0]}, handler.HandlerFunc(func(handler.Connection, packet.PacketView) {})); err != nil {
		t.Fatalf("registerAccepted: %v", err)
	}
	owner := l.owners[fds[0]]
	if owner == nil {
		t.Fatal("expected registered owner")
	}
	if got := l.lookupLocal(owner.ID(), owner.Generation()); got != owner {
		t.Fatalf("lookupLocal with correct generation = %v, want %v", got, owner)
	}
	if got := l.lookupLocal(owner.ID(), owner.Generation()+1); got != nil {
		t.Fatalf("lookupLocal with stale generation = %v, want nil", got)
	}
	if got := l.lookupLocal(owner.ID()+1000, owner.Generation()); got != nil {
		t.Fatalf("lookupLocal with unknown id = %v, want nil", got)
	}
}

func TestEventLoopGroupSubmitConnRoutesAndDropsStale(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	if err := g.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = g.Stop()
		_ = g.Wait()
	}()

	loop1 := g.loops[1]
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])
	regDone := make(chan error, 1)
	if err := loop1.Submit(func() {
		regDone <- loop1.registerAccepted(&fdHandle{fd: fds[0]}, handler.HandlerFunc(func(handler.Connection, packet.PacketView) {}))
	}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := <-regDone; err != nil {
		t.Fatalf("registerAccepted: %v", err)
	}

	ownerCh := make(chan struct {
		id  connection.ID
		gen connection.Generation
	}, 1)
	if err := loop1.Submit(func() {
		owner := loop1.owners[fds[0]]
		ownerCh <- struct {
			id  connection.ID
			gen connection.Generation
		}{owner.ID(), owner.Generation()}
	}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	identity := <-ownerCh

	called := make(chan struct{}, 1)
	if err := g.SubmitConn(1, identity.id, identity.gen, func(*connstate.State) {
		called <- struct{}{}
	}); err != nil {
		t.Fatalf("SubmitConn valid: %v", err)
	}
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("SubmitConn with valid identity never invoked task")
	}

	staleCalled := make(chan struct{}, 1)
	if err := g.SubmitConn(1, identity.id, identity.gen+1, func(*connstate.State) {
		staleCalled <- struct{}{}
	}); err != nil {
		t.Fatalf("SubmitConn stale: %v", err)
	}
	// Round-trip through the loop with a no-op task to ensure the stale
	// submission has already been processed (or silently dropped) before
	// asserting it never invoked the task.
	syncDone := make(chan struct{}, 1)
	if err := loop1.Submit(func() { syncDone <- struct{}{} }); err != nil {
		t.Fatalf("Submit sync: %v", err)
	}
	<-syncDone
	select {
	case <-staleCalled:
		t.Fatal("SubmitConn with stale generation invoked task, want silent drop")
	default:
	}
}

func TestEventLoopGroupDefaultLoopCount(t *testing.T) {
	g := NewGroup(option.DefaultNetworkOption().Normalize())
	if g.Len() != runtime.GOMAXPROCS(0) {
		t.Fatalf("Len = %d, want GOMAXPROCS %d", g.Len(), runtime.GOMAXPROCS(0))
	}
}

func TestEventLoopGroupPickRoundRobin(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	if g.Len() != 2 {
		t.Fatalf("Len = %d, want 2", g.Len())
	}
	if g.Pick().ID() != 0 || g.Pick().ID() != 1 || g.Pick().ID() != 0 {
		t.Fatal("round-robin Pick did not cycle")
	}
}

func TestEventLoopGroupSubmitExecutes(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	var ran atomic.Int32
	if err := g.Submit(1, func() { ran.Add(1) }); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if executed, remaining := runOnceForTest(g.loops[1], 8); executed != 1 || remaining {
		t.Fatalf("RunOnceForTest = (%d, %v), want (1, false)", executed, remaining)
	}
	if got := ran.Load(); got != 1 {
		t.Fatalf("ran = %d, want 1", got)
	}
}

func TestEventLoopGroupSubmitOutOfRangeReturnsError(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	for _, loopID := range []int{-1, 2, 99} {
		if err := g.Submit(loopID, func() {}); err == nil {
			t.Fatalf("Submit(%d) = nil, want error", loopID)
		}
	}
}

func TestEventLoopGroupSubmitNilTaskReturnsError(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	g := NewGroup(opt)
	if err := g.Submit(0, nil); err == nil {
		t.Fatal("Submit(0, nil) = nil, want error")
	}
}

func TestNewGroupAtLeastOneLoop(t *testing.T) {
	g := NewGroup(option.NetworkOption{})
	if g.Len() < 1 {
		t.Fatalf("NewGroup Len = %d, want >= 1", g.Len())
	}
}

func TestEventLoopRunDrainsRemainingWithoutSecondWakeup(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Poller.MaxTasksPerTick = 4
	l := New(0, opt)
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	const total = 5
	var ran atomic.Int32
	done := make(chan struct{})
	for i := 0; i < total; i++ {
		if err := l.Submit(func() {
			if ran.Add(1) == total {
				close(done)
			}
		}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("only %d/%d tasks ran", ran.Load(), total)
	}
	_ = l.Stop()
	_ = l.Wait()
}

func TestEventLoopWaitErrorCallsFatalHook(t *testing.T) {
	injected := errors.New("injected poller wait failure")
	l := New(0, option.DefaultNetworkOption())
	l.waitPoller = func(*poller.Poller, int, int) ([]poller.Event, error) { return nil, injected }
	fatal := make(chan error, 1)
	l.setFatalHook(func(err error) { fatal <- err })
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	select {
	case err := <-fatal:
		if !errors.Is(err, injected) {
			t.Fatalf("fatal hook error = %v, want injected failure", err)
		}
	case <-time.After(time.Second):
		t.Fatal("fatal hook not called for Wait error")
	}
	if err := l.Wait(); !errors.Is(err, injected) {
		t.Fatalf("Wait = %v, want injected failure", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.poller != nil {
		t.Fatal("poller was not cleaned up after Wait error")
	}
}

func TestEventLoopNormalStopDoesNotCallFatalHook(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	var calls atomic.Int32
	l.setFatalHook(func(error) { calls.Add(1) })
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	if err := l.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := l.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("fatal hook calls = %d, want 0", got)
	}
}

func TestEventLoopFatalHookPanicDoesNotBlockCleanup(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	l.setFatalHook(func(error) { panic("hook failed") })
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	if err := l.Submit(func() { panic("task failed") }); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- l.Wait() }()
	select {
	case err := <-waitDone:
		if err == nil || !strings.Contains(err.Error(), "fatal hook panic") {
			t.Fatalf("Wait = %v, want joined hook panic", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cleanup blocked after fatal hook panic")
	}
}

func TestEventLoopTaskPanicIsFatal(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	fatal := make(chan error, 1)
	l.setFatalHook(func(err error) { fatal <- err })
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	var after atomic.Bool
	if err := l.Submit(func() { panic("fatal task") }); err != nil {
		t.Fatalf("Submit panic: %v", err)
	}
	_ = l.Submit(func() { after.Store(true) })
	select {
	case err := <-fatal:
		if err == nil {
			t.Fatal("fatal hook got nil")
		}
	case <-time.After(time.Second):
		t.Fatal("fatal hook not called")
	}
	if err := l.Wait(); err == nil {
		t.Fatal("Wait error = nil after task panic")
	}
	if after.Load() {
		t.Fatal("loop continued after task panic")
	}
}

func TestEventLoopGroupPartialStartFailureRollsBack(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 3
	g := NewGroup(opt)

	pollerOpenMu.Lock()
	original := pollerOpen
	calls := 0
	pollerOpen = func(maxEvents int, tick time.Duration) (*poller.Poller, error) {
		calls++
		if calls == 2 {
			return nil, errors.New("injected poller open failure")
		}
		return poller.Open(maxEvents, tick)
	}
	pollerOpenMu.Unlock()
	t.Cleanup(func() {
		pollerOpenMu.Lock()
		pollerOpen = original
		pollerOpenMu.Unlock()
	})

	if err := g.Start(); err == nil {
		t.Fatal("Start error = nil, want injected failure")
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- g.Wait() }()
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("Group.Wait hung after partial Start failure")
	}
	for i, loop := range g.loops {
		loop.mu.Lock()
		if loop.poller != nil || !loop.stopped {
			t.Errorf("loop %d poller/stopped = %v/%v, want nil/true", i, loop.poller, loop.stopped)
		}
		loop.mu.Unlock()
		select {
		case <-loop.done:
		default:
			t.Errorf("loop %d done remains open", i)
		}
	}
}

func TestEventLoopGroupReentrantStopDuringPartialStartFailure(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	fatalEntered := make(chan struct{})
	g.SetFatalHook(func(error) {
		close(fatalEntered)
		_ = g.Stop()
	})

	pollerOpenMu.Lock()
	original := pollerOpen
	calls := 0
	pollerOpen = func(maxEvents int, tick time.Duration) (*poller.Poller, error) {
		calls++
		if calls == 2 {
			<-fatalEntered
			return nil, errors.New("injected second poller failure")
		}
		return poller.Open(maxEvents, tick)
	}
	pollerOpenMu.Unlock()
	t.Cleanup(func() {
		pollerOpenMu.Lock()
		pollerOpen = original
		pollerOpenMu.Unlock()
	})

	startResult := make(chan error, 1)
	go func() { startResult <- g.Start() }()
	deadline := time.Now().Add(time.Second)
	for {
		g.loops[0].mu.Lock()
		running := g.loops[0].running
		g.loops[0].mu.Unlock()
		if running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("loop 0 did not start")
		}
		runtime.Gosched()
	}
	if err := g.loops[0].Submit(func() { panic("fatal during group start") }); err != nil {
		t.Fatalf("Submit fatal task: %v", err)
	}
	select {
	case err := <-startResult:
		if err == nil {
			t.Fatal("Start error = nil, want poller failure")
		}
	case <-time.After(time.Second):
		t.Fatal("Start deadlocked with reentrant Stop")
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- g.Wait() }()
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("Wait deadlocked after partial start failure")
	}
	for i, loop := range g.loops {
		loop.mu.Lock()
		if loop.poller != nil {
			t.Errorf("loop %d poller leaked", i)
		}
		loop.mu.Unlock()
	}
}

func TestRegistrationRunningPanicOwnsAndClosesFD(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	running := make(chan *registration, 1)
	l.registrationRunningForTest = func(r *registration) {
		running <- r
		panic("registration after handoff")
	}
	go func() { _ = l.Run() }()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])
	result := make(chan error, 1)
	go func() {
		result <- l.RegisterAccepted(fds[0], handler.HandlerFunc(func(handler.Connection, packet.PacketView) {}))
	}()
	var reg *registration
	select {
	case reg = <-running:
	case <-time.After(time.Second):
		t.Fatal("registration never reached running state")
	}
	select {
	case err := <-result:
		if !errors.Is(err, neterr.ErrClosed) {
			t.Fatalf("RegisterAccepted = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RegisterAccepted hung after running panic")
	}
	if err := l.Wait(); err == nil {
		t.Fatal("Wait error = nil after registration panic")
	}
	if !reg.handle.closed.Load() {
		t.Fatal("loop owner did not close registration fd")
	}
	replacement, err := unix.Eventfd(0, unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatalf("Eventfd: %v", err)
	}
	defer unix.Close(replacement)
	if err := unix.Dup3(replacement, fds[0], unix.O_CLOEXEC); err != nil {
		t.Fatalf("Dup3 reused fd: %v", err)
	}
	defer unix.Close(fds[0])
	if err := reg.handle.Close(); err != nil {
		t.Fatalf("second owner close = %v, want nil", err)
	}
	var counter [8]byte
	counter[0] = 1
	if _, err := unix.Write(fds[0], counter[:]); err != nil {
		t.Fatalf("reused fd was double-closed: %v", err)
	}
}

func TestEventLoopSubmitCleanupRace(t *testing.T) {
	for i := 0; i < 100; i++ {
		l := New(0, option.DefaultNetworkOption())
		if err := l.start(); err != nil {
			t.Fatalf("iteration %d start: %v", i, err)
		}
		go func() { _ = l.Run() }()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := l.Submit(func() {}); errors.Is(err, neterr.ErrClosed) {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			_ = l.Stop()
		}()
		wg.Wait()
		if err := l.Wait(); err != nil {
			t.Fatalf("iteration %d Wait: %v", i, err)
		}
		if err := l.Submit(func() {}); !errors.Is(err, neterr.ErrClosed) {
			t.Fatalf("iteration %d Submit after Wait = %v", i, err)
		}
	}
}

func TestEventLoopFatalBarrierRejectsSubmitDuringHook(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	entered := make(chan struct{})
	release := make(chan struct{})
	l.setFatalHook(func(error) {
		close(entered)
		<-release
	})
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	if err := l.Submit(func() { panic("fatal") }); err != nil {
		t.Fatalf("Submit panic: %v", err)
	}
	<-entered
	if err := l.Submit(func() {}); !errors.Is(err, neterr.ErrClosed) {
		t.Fatalf("Submit during fatal hook = %v, want ErrClosed", err)
	}
	close(release)
	_ = l.Wait()
}

func TestEventLoopRunOnlyOnce(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	deadline := time.Now().Add(time.Second)
	for {
		l.mu.Lock()
		running := l.running
		l.mu.Unlock()
		if running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first Run did not start")
		}
		runtime.Gosched()
	}
	if err := l.Run(); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("second Run = %v, want ErrInvalidOption", err)
	}
	_ = l.Stop()
	_ = l.Wait()
}

func TestRegisterAcceptedCancelledOnFatalExitClosesFD(t *testing.T) {
	l := New(0, option.DefaultNetworkOption())
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	started := make(chan struct{})
	release := make(chan struct{})
	if err := l.Submit(func() {
		close(started)
		<-release
		panic("stop before registration")
	}); err != nil {
		t.Fatalf("Submit fatal: %v", err)
	}
	<-started
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])
	result := make(chan error, 1)
	go func() {
		result <- l.RegisterAccepted(fds[0], handler.HandlerFunc(func(handler.Connection, packet.PacketView) {}))
	}()
	close(release)
	select {
	case err := <-result:
		if !errors.Is(err, neterr.ErrClosed) {
			t.Fatalf("RegisterAccepted = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RegisterAccepted hung after fatal exit")
	}
	if err := unix.Close(fds[0]); !errors.Is(err, unix.EBADF) {
		t.Fatalf("registration fd close = %v, want EBADF", err)
	}
	_ = l.Wait()
}

func TestEventLoopTimerExpirationAdvancesWheel(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Timer.Tick = time.Millisecond
	l := New(0, opt)
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	go func() { _ = l.Run() }()
	fired := make(chan struct{})
	if err := l.Submit(func() { l.wheel.After(5, func() { close(fired) }) }); err != nil {
		t.Fatalf("Submit timer: %v", err)
	}
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("timing wheel did not catch up timerfd expirations")
	}
	_ = l.Stop()
	_ = l.Wait()
	if l.wheel.NowTick() < 5 {
		t.Fatalf("wheel tick = %d, want >= 5", l.wheel.NowTick())
	}
}

func TestNewGroupExplicitLoopCount(t *testing.T) {
	opt := option.DefaultNetworkOption()
	opt.EventLoop.NumEventLoop = 4
	g := NewGroup(opt)
	if g.Len() != 4 {
		t.Fatalf("Len = %d, want 4", g.Len())
	}
	for i := 0; i < g.Len(); i++ {
		if g.loops[i].ID() != i {
			t.Fatalf("loop %d ID = %d, want %d", i, g.loops[i].ID(), i)
		}
	}
}

type lifecycleRecorder struct {
	handler.HandlerFunc
	opens  atomic.Int32
	closes atomic.Int32
	cause  atomic.Value // stores error
}

func (r *lifecycleRecorder) OnOpen(c handler.Connection) { r.opens.Add(1) }

func (r *lifecycleRecorder) OnClose(c handler.Connection, cause error) {
	r.closes.Add(1)
	if cause != nil {
		r.cause.Store(cause)
	}
}

func TestOnOpenOnCloseExactlyOnce(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])

	opt := option.DefaultNetworkOption().Normalize()
	l := New(0, opt)
	if err := l.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = l.Stop(); _ = l.Wait() }()
	go func() { _ = l.Run() }()

	rec := &lifecycleRecorder{}
	if err := l.RegisterAccepted(fds[0], rec); err != nil {
		t.Fatalf("RegisterAccepted: %v", err)
	}
	if n := rec.opens.Load(); n != 1 {
		t.Fatalf("OnOpen calls = %d, want 1", n)
	}
	if n := rec.closes.Load(); n != 0 {
		t.Fatalf("OnClose after register = %d, want 0", n)
	}

	// Close the connection via the internal path (the owning loop directly).
	var closed bool
	_ = l.Submit(func() {
		owner := l.owners[fds[0]]
		if owner == nil {
			return
		}
		_ = l.closeConnection(owner, neterr.ErrClosed)
		closed = true
	})
	// Wait for the submitted task to execute.
	_ = l.Stop()
	_ = l.Wait()
	if !closed {
		t.Fatal("close task did not execute")
	}
	if n := rec.closes.Load(); n != 1 {
		t.Fatalf("OnClose calls = %d, want 1", n)
	}
	if n := rec.opens.Load(); n != 1 {
		t.Fatalf("OnOpen calls after close = %d, want 1 (exactly once)", n)
	}
}

func TestCodecFactoryInjected(t *testing.T) {
	factoryCalled := atomic.Bool{}
	custom := option.CodecFactory(func(b option.BufferOption) codec.Codec {
		factoryCalled.Store(true)
		return codec.NewLengthFieldCodec(b.MaxPacketSize, b.MaxFrameSize)
	})

	opt := option.DefaultNetworkOption()
	opt.EventLoop.NumEventLoop = 1
	opt.Codec.Factory = custom
	g := NewGroup(opt)
	if g.Len() != 1 {
		t.Fatalf("Len = %d, want 1", g.Len())
	}
	// Start the group so the options flow through.
	if err := g.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(); _ = g.Wait() }()

	// Register a connection to trigger the codec factory call.
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[1])

	loop := g.Pick()
	if err := loop.RegisterAccepted(fds[0], handler.HandlerFunc(func(handler.Connection, packet.PacketView) {})); err != nil {
		t.Fatalf("RegisterAccepted: %v", err)
	}
	if !factoryCalled.Load() {
		t.Fatal("custom codec factory was never invoked")
	}
}

func TestLoadAwarePickSkipsOverloadedLoop(t *testing.T) {
	opt := option.DefaultNetworkOption()
	opt.EventLoop.NumEventLoop = 2
	g := NewGroup(opt)
	if g.Len() != 2 {
		t.Fatalf("Len = %d, want 2", g.Len())
	}
	// Artificially inflate loop 0's pending load so Pick must avoid it.
	g.loops[0].pendingLoad.Store(1 << 20)
	for i := 0; i < 16; i++ {
		if picked := g.Pick(); picked != g.loops[1] {
			t.Fatalf("Pick[%d] = loop %d, want 1 (loop 0 is overloaded)", i, picked.ID())
		}
	}
	// Equalize loads: Pick should distribute across both loops via round-robin.
	g.loops[0].pendingLoad.Store(0)
	seen := map[int]int{}
	for i := 0; i < 64; i++ {
		seen[g.Pick().ID()]++
	}
	if len(seen) != 2 {
		t.Fatalf("Pick distribution = %v, want both loops used", seen)
	}
}
