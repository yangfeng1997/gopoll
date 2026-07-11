//go:build linux && amd64

// Package connector 创建非阻塞 socket 并发起 connect(2)，不阻塞调用者
// 它对连接结果进行分类，使所属的 EventLoop 可以为即时 I/O（已连接）注册 fd，或为可写事件注册 fd 以等待连接完成
package connector

import (
	"errors"
	"fmt"
	"net"
	"strconv"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
)

// Outcome 分类非阻塞连接尝试的结果
type Outcome uint8

const (
	// OutcomeInProgress 表示连接正在进行中（EINPROGRESS），fd 可写，EPOLLOUT 将在连接完成（或失败）时触发
	OutcomeInProgress Outcome = iota
	// OutcomeImmediate 表示连接立即完成（loopback）
	OutcomeImmediate
)

// Result 保存已连接的 fd 和连接结果
type Result struct {
	FD      int
	Outcome Outcome
}

// CreateAndConnect 创建适用于该网络的非阻塞、close-on-exec socket，并发起非阻塞 connect(2)
// 返回的 fd 归调用者所有，发生任何错误时 fd 会被关闭并返回非 nil 错误
//
// 支持的网络类型："tcp"、"tcp4"（IPv4 流）、"unix"（AF_UNIX 流）
// TCP socket 会设置 TCP_NODELAY，UDS socket 保留默认选项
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

// attemptConnect 发起非阻塞 connect 并对结果进行分类
// EISCONN（已连接，在 loopback 上少见）视为即时完成
// EINPROGRESS 表示连接正在进行，EINTR 会被重试
// 其他错误（ECONNREFUSED、ENETUNREACH、EADDRNOTAVAIL）会立即失败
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

// SOError 通过 SO_ERROR 读取挂起的 socket 错误
// 零值表示连接成功，非零值为连接失败的 errno
func SOError(fd int) (int, error) {
	return unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ERROR)
}
