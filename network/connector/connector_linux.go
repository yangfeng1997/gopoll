//go:build linux && amd64

// Package connector creates non-blocking sockets and initiates connect(2)
// without blocking the caller. It classifies the connect result so the owning
// EventLoop can either register the fd for immediate I/O (already connected)
// or for writability to await connect completion.
package connector

import (
	"errors"
	"fmt"
	"net"
	"strconv"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
)

// Outcome classifies the result of a non-blocking connect attempt.
type Outcome uint8

const (
	// OutcomeInProgress means connect is in progress (EINPROGRESS); the fd is
	// writable and EPOLLOUT will fire when connect completes (or fails).
	OutcomeInProgress Outcome = iota
	// OutcomeImmediate means the connect completed immediately (loopback).
	OutcomeImmediate
)

// Result holds the connected fd and the connect outcome.
type Result struct {
	FD      int
	Outcome Outcome
}

// CreateAndConnect creates a nonblocking, close-on-exec socket appropriate for
// the network and initiates a non-blocking connect(2). The returned fd is owned
// by the caller. On any error the fd is closed and a non-nil error returned.
//
// Supported networks: "tcp", "tcp4" (IPv4 stream), "unix" (AF_UNIX stream).
// TCP_NODELAY is set on TCP sockets; UDS sockets are left with default options.
func CreateAndConnect(network, address string) (*Result, error) {
	switch network {
	case "", "tcp", "tcp4":
		return connectTCP4(address)
	case "unix":
		return connectUnix(address)
	default:
		return nil, fmt.Errorf("%w: unsupported connector network %q", neterr.ErrInvalidOption, network)
	}
}

func connectTCP4(address string) (*Result, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("%w: connector address %q: %v", neterr.ErrInvalidOption, address, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("%w: connector port %q must be in [0, 65535]", neterr.ErrInvalidOption, portStr)
	}
	var ip4 [4]byte
	if host != "" {
		ip := net.ParseIP(host)
		if ip == nil || ip.To4() == nil {
			return nil, fmt.Errorf("%w: connector host %q must be a literal IPv4 address", neterr.ErrInvalidOption, host)
		}
		copy(ip4[:], ip.To4())
	} else {
		ip4 = [4]byte{127, 0, 0, 1}
	}

	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("connector: socket: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("connector: TCP_NODELAY: %w", err)
	}
	sa := &unix.SockaddrInet4{Port: port, Addr: ip4}
	outcome, err := attemptConnect(fd, sa)
	if err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return &Result{FD: fd, Outcome: outcome}, nil
}

func connectUnix(path string) (*Result, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: unix connector requires a non-empty socket path", neterr.ErrInvalidOption)
	}
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("connector: unix socket: %w", err)
	}
	sa := &unix.SockaddrUnix{Name: path}
	outcome, err := attemptConnect(fd, sa)
	if err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return &Result{FD: fd, Outcome: outcome}, nil
}

// attemptConnect issues a non-blocking connect and classifies the result.
// EISCONN (already connected, rare on loopback) is treated as immediate.
// EINPROGRESS means the connect is pending. EINTR is retried. Other errors
// (ECONNREFUSED, ENETUNREACH, EADDRNOTAVAIL) fail immediately.
func attemptConnect(fd int, sa unix.Sockaddr) (Outcome, error) {
	for {
		err := unix.Connect(fd, sa)
		switch {
		case err == nil:
			return OutcomeImmediate, nil
		case errors.Is(err, unix.EISCONN):
			return OutcomeImmediate, nil
		case errors.Is(err, unix.EINPROGRESS):
			return OutcomeInProgress, nil
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ECONNREFUSED),
			errors.Is(err, unix.ENETUNREACH),
			errors.Is(err, unix.EADDRNOTAVAIL),
			errors.Is(err, unix.EACCES),
			errors.Is(err, unix.EPERM):
			return 0, fmt.Errorf("connector: connect: %w", err)
		default:
			return 0, fmt.Errorf("connector: connect: %w", err)
		}
	}
}

// SOError reads the pending socket error via SO_ERROR. A zero value means the
// connect succeeded; a non-zero value is the connect failure errno.
func SOError(fd int) (int, error) {
	return unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ERROR)
}
