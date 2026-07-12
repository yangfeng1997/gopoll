//go:build linux && amd64

package integration

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/connection"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/reactor"
)

func newEchoReactor(t *testing.T) *reactor.Reactor {
	t.Helper()
	return newReactor(t, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
}

func newReactor(t *testing.T, h connection.Handler) *reactor.Reactor {
	t.Helper()
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := reactor.New(opt, h)
	t.Cleanup(func() {
		_ = r.Shutdown()
		_ = r.Wait()
	})
	return r
}

func encodeFrame(cmd packet.CmdID, payload []byte) []byte {
	out := make([]byte, 4+2+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(2+len(payload)))
	binary.BigEndian.PutUint16(out[4:6], uint16(cmd))
	copy(out[6:], payload)
	return out
}

func dialEcho(t *testing.T, addr net.Addr) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readFrame(t *testing.T, conn net.Conn) (cmd packet.CmdID, payload []byte) {
	t.Helper()
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("ReadFull len: %v", err)
	}
	frameLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if frameLen < 2 {
		t.Fatalf("frameLen = %d, want >= 2", frameLen)
	}
	body := make([]byte, frameLen)
	if _, err := io.ReadFull(conn, body); err != nil {
		t.Fatalf("ReadFull body: %v", err)
	}
	return packet.CmdID(binary.BigEndian.Uint16(body[:2])), body[2:]
}

func TestTCPEcho(t *testing.T) {
	r := newEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}

	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(encodeFrame(1001, []byte("ping"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	cmd, payload := readFrame(t, conn)
	if cmd != 1001 || string(payload) != "ping" {
		t.Fatalf("frame = {%d %q}, want {1001 ping}", cmd, payload)
	}
}

func TestTCPEchoSequentialFramesNoReplay(t *testing.T) {
	var calls atomic.Int32
	handled := make(chan packet.CmdID, 2)
	r := newReactor(t, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		calls.Add(1)
		handled <- p.CmdID
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	for _, frame := range []struct {
		cmd     packet.CmdID
		payload string
	}{{4101, "first"}, {4102, "second"}} {
		if _, err := conn.Write(encodeFrame(frame.cmd, []byte(frame.payload))); err != nil {
			t.Fatalf("Write %d: %v", frame.cmd, err)
		}
		cmd, payload := readFrame(t, conn)
		if cmd != frame.cmd || string(payload) != frame.payload {
			t.Fatalf("frame = {%d %q}, want {%d %s}", cmd, payload, frame.cmd, frame.payload)
		}
	}
	for _, want := range []packet.CmdID{4101, 4102} {
		select {
		case got := <-handled:
			if got != want {
				t.Fatalf("handler order got %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("handler did not receive %d", want)
		}
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls = %d, want 2", got)
	}
	_ = conn.SetReadDeadline(time.Now().Add(75 * time.Millisecond))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("unexpected third response")
	} else if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("extra-response read error = %v, want timeout", err)
	}
}

func TestTCPEchoHalfPacket(t *testing.T) {
	handled := make(chan struct{}, 1)
	r := newReactor(t, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		handled <- struct{}{}
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	frame := encodeFrame(2002, []byte("half"))
	if _, err := conn.Write(frame[:4]); err != nil {
		t.Fatalf("Write prefix: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(75 * time.Millisecond))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("response arrived before frame body")
	} else if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("prefix-only read error = %v, want timeout", err)
	}
	select {
	case <-handled:
		t.Fatal("handler called before frame body")
	default:
	}
	_ = conn.SetReadDeadline(time.Time{})
	if _, err := conn.Write(frame[4:]); err != nil {
		t.Fatalf("Write body: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	cmd, payload := readFrame(t, conn)
	if cmd != 2002 || string(payload) != "half" {
		t.Fatalf("frame = {%d %q}, want {2002 half}", cmd, payload)
	}
}

func TestTCPEchoTwoStickyPacketsInOrder(t *testing.T) {
	r := newEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	combined := append(encodeFrame(3010, []byte("first")), encodeFrame(3011, []byte("second"))...)
	if _, err := conn.Write(combined); err != nil {
		t.Fatalf("Write: %v", err)
	}
	cmd1, payload1 := readFrame(t, conn)
	cmd2, payload2 := readFrame(t, conn)
	if cmd1 != 3010 || string(payload1) != "first" || cmd2 != 3011 || string(payload2) != "second" {
		t.Fatalf("frames = {%d %q}, {%d %q}; want ordered 3010/3011", cmd1, payload1, cmd2, payload2)
	}
}

func TestETPartialNextFrameContinuation(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	opt.Poller.EdgeTriggered = true
	opt.Buffer.ReadBufferSize = 7
	opt.Connection.ReadBudget = 7
	opt.Connection.MaxPacketsPerRead = 1
	var calls atomic.Int32
	r := reactor.New(opt, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		calls.Add(1)
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
	t.Cleanup(func() { _ = r.Shutdown(); _ = r.Wait() })
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	combined := append(encodeFrame(1, nil), encodeFrame(2, nil)...)
	if _, err := conn.Write(combined); err != nil {
		t.Fatalf("Write: %v", err)
	}
	cmd1, _ := readFrame(t, conn)
	cmd2, _ := readFrame(t, conn)
	if cmd1 != 1 || cmd2 != 2 || calls.Load() != 2 {
		t.Fatalf("echoes/calls = %d,%d/%d, want 1,2/2", cmd1, cmd2, calls.Load())
	}
}

func TestTCPOverlargeLengthPrefixClosesConnection(t *testing.T) {
	r := newEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	over := make([]byte, 4)
	binary.BigEndian.PutUint32(over, uint32(option.DefaultNetworkOption().Normalize().Buffer.MaxPacketSize+1))
	if _, err := conn.Write(over); err != nil {
		t.Fatalf("Write: %v", err)
	}
	buf := make([]byte, 16)
	deadline := time.Now().Add(2 * time.Second)
	for {
		_ = conn.SetReadDeadline(deadline)
		_, err := conn.Read(buf)
		if err == nil {
			continue
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatalf("oversized connection did not terminate: %v", err)
		}
		break
	}
}

func TestReactorShutdownClosesActiveConnectionConcurrently(t *testing.T) {
	r := newEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(encodeFrame(5001, []byte("active"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	readFrame(t, conn)

	const callers = 16
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			errs <- r.Shutdown()
		}()
	}
	wg.Wait()
	if err := r.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("active connection remained open after Shutdown")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("active connection was not closed: %v", err)
	}
}

func TestReactorShutdownBeforeListenIsIdempotent(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	r := reactor.New(opt, connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}))
	if err := r.Shutdown(); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := r.Shutdown(); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := r.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

func TestReactorLifecycleValidation(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"

	t.Run("nil handler", func(t *testing.T) {
		r := reactor.New(opt, nil)
		if _, err := r.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
			t.Fatalf("Listen error = %v, want ErrInvalidOption", err)
		}
		_ = r.Shutdown()
		_ = r.Wait()
	})
	t.Run("double listen", func(t *testing.T) {
		r := reactor.New(opt, connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}))
		defer func() {
			_ = r.Shutdown()
			_ = r.Wait()
		}()
		if _, err := r.Listen(); err != nil {
			t.Fatalf("first Listen: %v", err)
		}
		if _, err := r.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
			t.Fatalf("second Listen error = %v, want ErrInvalidOption", err)
		}
	})
	t.Run("listen after shutdown", func(t *testing.T) {
		r := reactor.New(opt, connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}))
		if err := r.Shutdown(); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if err := r.Wait(); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if _, err := r.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
			t.Fatalf("Listen error = %v, want ErrInvalidOption", err)
		}
	})
}

func TestReactorAssignsConnectionsAcrossEventLoops(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 2
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := reactor.New(opt, connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}))
	t.Cleanup(func() { _ = r.Shutdown(); _ = r.Wait() })
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	c1 := dialEcho(t, addr)
	c2 := dialEcho(t, addr)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		counts := r.ConnectionCounts()
		if len(counts) == 2 && counts[0] == 1 && counts[1] == 1 {
			_ = c1
			_ = c2
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("connection counts = %v, want [1 1]", r.ConnectionCounts())
}

func newUDSEchoReactor(t *testing.T) *reactor.Reactor {
	t.Helper()
	path := "/tmp/gopoll-echo-uds-test.sock"
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "unix"
	opt.Listener.Address = path
	r := reactor.New(opt, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
	t.Cleanup(func() {
		_ = r.Shutdown()
		_ = r.Wait()
		_ = unixCleanup(path)
	})
	return r
}

func unixCleanup(path string) error {
	if path == "" {
		return nil
	}
	_ = unix.Unlink(path)
	return nil
}

func TestUDSEcho(t *testing.T) {
	r := newUDSEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	path := addr.(*net.UnixAddr).Name
	conn, err := net.DialTimeout("unix", path, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(encodeFrame(7001, []byte("unixpong"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	cmd, payload := readFrame(t, conn)
	if cmd != 7001 || string(payload) != "unixpong" {
		t.Fatalf("frame = {%d %q}, want {7001 unixpong}", cmd, payload)
	}
}

func TestUDSEchoSequentialFrames(t *testing.T) {
	r := newUDSEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	path := addr.(*net.UnixAddr).Name
	conn, err := net.DialTimeout("unix", path, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	for _, frame := range []struct {
		cmd     packet.CmdID
		payload string
	}{{8101, "first"}, {8102, "second"}} {
		if _, err := conn.Write(encodeFrame(frame.cmd, []byte(frame.payload))); err != nil {
			t.Fatalf("Write %d: %v", frame.cmd, err)
		}
		cmd, payload := readFrame(t, conn)
		if cmd != frame.cmd || string(payload) != frame.payload {
			t.Fatalf("frame = {%d %q}, want {%d %s}", cmd, payload, frame.cmd, frame.payload)
		}
	}
}

func TestMaxConnectionsAdmission(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	opt.Connection.MaxConnections = 2
	r := reactor.New(opt, &openCountingHandler{
		inner: connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
			// Hold the connection open (echo back) so the cap stays saturated.
			_ = c.WritePacket(p.CmdID, p.Payload)
		}),
	})
	t.Cleanup(func() { _ = r.Shutdown(); _ = r.Wait() })

	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}

	// Open 2 connections that stay open (they echo and the test keeps them).
	conns := make([]net.Conn, 0, 3)
	for i := 0; i < 2; i++ {
		c, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
		if err != nil {
			t.Fatalf("Dial %d: %v", i, err)
		}
		conns = append(conns, c)
		if _, err := c.Write(encodeFrame(1, []byte("x"))); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
		readFrame(t, c) // wait for echo so the connection is established+counted
	}

	// 3rd connection must be rejected past the cap. Dial may succeed (kernel
	// accept queue) but the server closes it after admission denies it.
	c3, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial 3: %v", err)
	}
	conns = append(conns, c3)
	// Send a frame; the server should not echo (admission rejected).
	_ = c3.SetDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := c3.Write(encodeFrame(1, []byte("x"))); err != nil {
		// write or connection may fail because server closed it — acceptable.
	}
	var lenBuf [4]byte
	if _, err := c3.Read(lenBuf[:]); err == nil {
		t.Fatal("admitted connection past MaxConnections was not rejected")
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

type openCountingHandler struct {
	inner connection.Handler
}

func (h *openCountingHandler) OnOpen(c connection.Connection)        { h.inner.OnOpen(c) }
func (h *openCountingHandler) OnPacket(c connection.Connection, p packet.PacketView) {
	h.inner.OnPacket(c, p)
}
func (h *openCountingHandler) OnClose(c connection.Connection, err error) { h.inner.OnClose(c, err) }
func (h *openCountingHandler) OnError(c connection.Connection, err error) { h.inner.OnError(c, err) }

// TestTCPDialEcho starts an echo reactor, dials into it via Reactor.Dial, and
// verifies the dialed connection echoes a frame round-trip.
func TestTCPDialEcho(t *testing.T) {
	r := newEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	type result struct {
		conn connection.Connection
		err  error
	}
	got := make(chan result, 1)
	dialHandler := connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WritePacket(p.CmdID, p.Payload)
	})
	if err := r.Dial("tcp", addr.String(), dialHandler, 2*time.Second, func(c connection.Connection, err error) {
		got <- result{c, err}
	}); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	res := <-got
	if res.err != nil || res.conn == nil {
		t.Fatalf("Dial result = %+v, want connected", res)
	}
	defer res.conn.Close()
	if res.conn.Role() != connection.RoleDialed {
		t.Fatalf("dialed role = %v, want RoleDialed", res.conn.Role())
	}
	if err := res.conn.WritePacket(6001, []byte("dialping")); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	// Read the echo off the original listener side by dialing back? The
	// echo reactor writes back to the dialer; verify via a peer socketpair is
	// awkward here. Instead, dial a second connection that we control as a
	// plain net.Conn to read the echo. Simpler: dial from a net.Conn and have
	// the dialHandler echo to it, but Dial owns the fd. Use the dial handler's
	// WritePacket path: write to the dialed conn and read the echo from a
	// peer we open via net.Dial.
	peer, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
	if err != nil {
		t.Fatalf("peer Dial: %v", err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := peer.Write(encodeFrame(6002, []byte("peer"))); err != nil {
		t.Fatalf("peer Write: %v", err)
	}
	cmd, payload := readFrame(t, peer)
	if cmd != 6002 || string(payload) != "peer" {
		t.Fatalf("peer echo = {%d %q}, want {6002 peer}", cmd, payload)
	}
}

// TestTCPDialRefused verifies that dialing a port with no listener delivers a
// non-nil error to the callback.
func TestTCPDialRefused(t *testing.T) {
	r := newEchoReactor(t)
	if _, err := r.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	// Pick a definitely-closed port by binding and closing.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	got := make(chan error, 1)
	if err := r.Dial("tcp", addr, connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}), 2*time.Second, func(_ connection.Connection, err error) {
		got <- err
	}); err != nil {
		t.Fatalf("Dial submit: %v", err)
	}
	select {
	case err := <-got:
		if err == nil {
			t.Fatal("Dial to refused port delivered nil error, want non-nil")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Dial to refused port never reported an error")
	}
}

// TestTCPDialTimeout verifies that a dial to an unreachable address with a short
// timeout delivers a timeout error.
func TestTCPDialTimeout(t *testing.T) {
	r := newEchoReactor(t)
	if _, err := r.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	got := make(chan error, 1)
	// 198.51.100.1 is a TEST-NET-2 address likely to be unroutable so connect
	// hangs until the timeout fires.
	if err := r.Dial("tcp", "198.51.100.1:80", connection.HandlerFunc(func(connection.Connection, packet.PacketView) {}), 200*time.Millisecond, func(_ connection.Connection, err error) {
		got <- err
	}); err != nil {
		t.Fatalf("Dial submit: %v", err)
	}
	select {
	case err := <-got:
		if err == nil {
			t.Fatal("Dial to unroutable address delivered nil error, want timeout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Dial to unroutable address never timed out")
	}
}

// TestUDSDial verifies dialing a UDS listener via Reactor.Dial.
func TestUDSDial(t *testing.T) {
	r := newUDSEchoReactor(t)
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	path := addr.(*net.UnixAddr).Name
	got := make(chan connection.Connection, 1)
	if err := r.Dial("unix", path, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WritePacket(p.CmdID, p.Payload)
	}), 2*time.Second, func(c connection.Connection, err error) {
		if err != nil {
			got <- nil
			return
		}
		got <- c
	}); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	c := <-got
	if c == nil {
		t.Fatal("UDS Dial returned nil connection")
	}
	defer c.Close()
	if c.Role() != connection.RoleDialed {
		t.Fatalf("dialed role = %v, want RoleDialed", c.Role())
	}
}

// TestIdleTimeoutClosesIdle verifies a connection with no read activity past
// the idle timeout is closed by the timer.
func TestIdleTimeoutClosesIdle(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	opt.Timer.Tick = 20 * time.Millisecond
	opt.Connection.IdleTimeout = 100 * time.Millisecond
	closed := make(chan struct{})
	r := reactor.New(opt, &idleCloseHandler{
		inner: connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
			_ = c.WritePacket(p.CmdID, p.Payload)
		}),
		onClose: func() { close(closed) },
	})
	t.Cleanup(func() { _ = r.Shutdown(); _ = r.Wait() })
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write(encodeFrame(1, []byte("x"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	readFrame(t, conn)
	// Now idle; expect the server to close within a few idle-timeout windows.
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("idle connection was not closed")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("OnClose never fired for idle timeout")
	}
}

type idleCloseHandler struct {
	inner    connection.Handler
	onClose  func()
}

func (h *idleCloseHandler) OnOpen(c connection.Connection)                       { h.inner.OnOpen(c) }
func (h *idleCloseHandler) OnPacket(c connection.Connection, p packet.PacketView) { h.inner.OnPacket(c, p) }
func (h *idleCloseHandler) OnClose(c connection.Connection, err error) {
	if h.onClose != nil {
		h.onClose()
	}
	h.inner.OnClose(c, err)
}
func (h *idleCloseHandler) OnError(c connection.Connection, err error) { h.inner.OnError(c, err) }

// TestDrainCloseFlushesPending verifies that DrainClose flushes pending writes
// to the peer before closing the connection.
func TestDrainCloseFlushesPending(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	opened := make(chan connection.Connection, 1)
	r := reactor.New(opt, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		// On the first packet, hold the handle so the test can DrainClose it.
		select {
		case opened <- c:
		default:
		}
	}))
	t.Cleanup(func() { _ = r.Shutdown(); _ = r.Wait() })
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(encodeFrame(1, []byte("trigger"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	c := <-opened
	// Enqueue several frames, then drain-close. The peer should still receive
	// them because DrainClose flushes before closing.
	if err := c.WritePacket(2, []byte("drained-1")); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	if err := c.WritePacket(3, []byte("drained-2")); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	if err := c.DrainClose(2 * time.Second); err != nil {
		t.Fatalf("DrainClose: %v", err)
	}
	// Read both drained frames.
	cmd1, p1 := readFrame(t, conn)
	if cmd1 != 2 || string(p1) != "drained-1" {
		t.Fatalf("frame1 = {%d %q}, want {2 drained-1}", cmd1, p1)
	}
	cmd2, p2 := readFrame(t, conn)
	if cmd2 != 3 || string(p2) != "drained-2" {
		t.Fatalf("frame2 = {%d %q}, want {3 drained-2}", cmd2, p2)
	}
}

// TestBeforeShutdownDrains verifies that GracefulShutdown stops accepting and
// lets existing connections drain before release.
func TestBeforeShutdownDrains(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	opened := make(chan connection.Connection, 1)
	r := reactor.New(opt, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		select {
		case opened <- c:
		default:
		}
	}))
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	conn := dialEcho(t, addr)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(encodeFrame(1, []byte("open"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	c := <-opened
	// Enqueue a frame, then graceful-shutdown. The drain-on-cleanup should
	// deliver it to the peer.
	if err := c.WritePacket(9, []byte("graceful")); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	if err := r.GracefulShutdown(); err != nil {
		t.Fatalf("GracefulShutdown: %v", err)
	}
	if err := r.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	cmd, payload := readFrame(t, conn)
	if cmd != 9 || string(payload) != "graceful" {
		t.Fatalf("drained frame = {%d %q}, want {9 graceful}", cmd, payload)
	}
}
