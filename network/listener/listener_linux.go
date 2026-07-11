//go:build linux && amd64

package listener

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
)

// Listener 封装了一个非阻塞、close-on-exec 的监听 socket 及其解析后的地址。
// Close 是并发安全的，且仅释放 fd 一次
type Listener struct {
	Addr net.Addr

	mu sync.Mutex
	fd int
}

// Listen 创建一个 TCP IPv4 监听 socket。支持的网络类型为 "tcp"
// 和 "tcp4"。空地址表示 ":0"；空主机绑定 IPv4 通配地址。
// 非字面量或非 IPv4 主机将被拒绝，因为 DNS 和 IPv6 不在本 listener
// 当前范围内
func Listen(opt option.ListenerOption) (*Listener, error) {
	network := opt.Network
	if network == "" {
		network = "tcp"
	}
	switch network {
	case "tcp", "tcp4":
		return listenTCP4(opt)
	case "unix", "unixpacket":
		return listenUnix(opt)
	default:
		return nil, fmt.Errorf("%w: unsupported listener network %q", neterr.ErrInvalidOption, network)
	}
}

func listenTCP4(opt option.ListenerOption) (*Listener, error) {
	address := opt.Address
	if address == "" {
		address = ":0"
	}
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("%w: listener address %q: %v", neterr.ErrInvalidOption, address, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("%w: listener port %q must be in [0, 65535]", neterr.ErrInvalidOption, portStr)
	}
	var ip4 [4]byte
	if host != "" {
		ip := net.ParseIP(host)
		if ip == nil || ip.To4() == nil {
			return nil, fmt.Errorf("%w: listener host %q must be a literal IPv4 address", neterr.ErrInvalidOption, host)
		}
		copy(ip4[:], ip.To4())
	}

	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("listener: socket: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: SO_REUSEADDR: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEPORT, 1); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: SO_REUSEPORT: %w", err)
	}

	sa := &unix.SockaddrInet4{Port: port, Addr: ip4}
	if err := unix.Bind(fd, sa); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: bind %s: %w", address, err)
	}
	backlog := opt.Backlog
	if backlog <= 0 {
		backlog = 128
	}
	if err := unix.Listen(fd, backlog); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: listen: %w", err)
	}
	addr, err := unix.Getsockname(fd)
	if err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: getsockname: %w", err)
	}
	inet, ok := addr.(*unix.SockaddrInet4)
	if !ok {
		safeClose(fd)
		return nil, fmt.Errorf("listener: getsockname returned %T, want *SockaddrInet4", addr)
	}
	return &Listener{
		fd:   fd,
		Addr: &net.TCPAddr{IP: net.IPv4(inet.Addr[0], inet.Addr[1], inet.Addr[2], inet.Addr[3]), Port: inet.Port},
	}, nil
}

// FD 返回借出的监听 socket fd 用于启动接线，Close 后返回 -1。
// 此借用仅在 Acceptor 启动前和并发 Close 前有效；
// FD 不是通用的并发使用所有权 API。Listener 保留所有权
func (l *Listener) FD() int {
	if l == nil {
		return -1
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.fd
}

func listenUnix(opt option.ListenerOption) (*Listener, error) {
	path := opt.Address
	if path == "" {
		return nil, fmt.Errorf("%w: unix listener requires a non-empty socket path", neterr.ErrInvalidOption)
	}
	// 删除残留的 socket 文件，避免 bind 因 EADDRINUSE 失败
	_ = os.Remove(path)

	sockType := unix.SOCK_STREAM
	if opt.Network == "unixpacket" {
		sockType = unix.SOCK_SEQPACKET
	}
	fd, err := unix.Socket(unix.AF_UNIX, sockType|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("listener: unix socket: %w", err)
	}
	sa := &unix.SockaddrUnix{Name: path}
	if err := unix.Bind(fd, sa); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: unix bind %s: %w", path, err)
	}
	backlog := opt.Backlog
	if backlog <= 0 {
		backlog = 128
	}
	if err := unix.Listen(fd, backlog); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: unix listen: %w", err)
	}
	addr, err := unix.Getsockname(fd)
	if err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: unix getsockname: %w", err)
	}
	unixAddr, ok := addr.(*unix.SockaddrUnix)
	if !ok {
		safeClose(fd)
		return nil, fmt.Errorf("listener: getsockname returned %T, want *SockaddrUnix", addr)
	}
	return &Listener{
		fd:   fd,
		Addr: &net.UnixAddr{Name: unixAddr.Name, Net: opt.Network},
	}, nil
}

// Close 恰好一次地放弃并关闭监听 socket。持有 mutex 时清除 fd
// 可防止后续 Close 关闭已复用的 fd
func (l *Listener) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	fd := l.fd
	if fd < 0 {
		l.mu.Unlock()
		return nil
	}
	l.fd = -1
	l.mu.Unlock()
	return unix.Close(fd)
}

func safeClose(fd int) {
	_ = unix.Close(fd)
}
