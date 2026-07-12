//go:build linux && amd64

package module

import (
	"gopoll/network/connection"
	"net"
	"testing"
	"time"

	"gopoll/network/option"
	"gopoll/network/packet"
)

func TestNetworkModuleLifecycle(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	m := New(opt, connection.HandlerFunc(func(c connection.Connection, p packet.PacketView) {
		_ = c.WritePacket(p.CmdID, p.Payload)
	}))
	if err := m.Init(); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if got := m.Conn(); got != StateInited {
		t.Fatalf("state after Init = %v, want StateInited", got)
	}
	addr, err := m.AfterInit()
	if err != nil {
		t.Fatalf("AfterInit: %v", err)
	}
	if m.Conn() != StateRunning {
		t.Fatalf("state after AfterInit = %v, want StateRunning", m.Conn())
	}
	if addr == nil {
		t.Fatal("addr = nil, want bound address")
	}
	// Smoke-test a real connection round-trip through the module.
	conn, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte{0, 0, 0, 2, 0, 1}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	var lenBuf [4]byte
	if _, err := readFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("Read len: %v", err)
	}
	if err := m.BeforeShutdown(); err != nil {
		t.Fatalf("BeforeShutdown: %v", err)
	}
	if err := m.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := m.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if m.Conn() != StateShutdown {
		t.Fatalf("state after Shutdown = %v, want StateShutdown", m.Conn())
	}
	// Idempotent shutdown.
	if err := m.Shutdown(); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	read := 0
	for read < len(buf) {
		n, err := conn.Read(buf[read:])
		read += n
		if err != nil {
			return read, err
		}
	}
	return read, nil
}
