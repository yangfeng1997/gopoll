//go:build linux && amd64

package client

import (
	"errors"
	"testing"
	"time"

	"gopoll/network/connection"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
)

func TestClientLifecycle(t *testing.T) {
	c := New(option.DefaultNetworkOption())
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := c.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	// 幂等关闭
	if err := c.Shutdown(); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := c.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

func TestClientStartTwiceRejected(t *testing.T) {
	c := New(option.DefaultNetworkOption())
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = c.Shutdown(); _ = c.Wait() }()
	if err := c.Start(); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("second Start = %v, want ErrInvalidOption", err)
	}
}

func TestClientDialBeforeStartRejected(t *testing.T) {
	c := New(option.DefaultNetworkOption())
	err := c.Dial("tcp", "127.0.0.1:1",
		connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}),
		time.Second,
		func(connection.Connection, error) {})
	if !errors.Is(err, neterr.ErrClosed) {
		t.Fatalf("Dial before Start = %v, want ErrClosed", err)
	}
}

func TestClientDialNilHandlerRejected(t *testing.T) {
	c := New(option.DefaultNetworkOption())
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = c.Shutdown(); _ = c.Wait() }()
	if err := c.Dial("tcp", "127.0.0.1:1", nil, time.Second, func(connection.Connection, error) {}); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("Dial nil handler = %v, want ErrInvalidOption", err)
	}
}
