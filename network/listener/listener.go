//go:build linux && amd64

package listener

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/errors"
	"gopoll/network/option"
)

// Listener 封装了一个非阻塞、close-on-exec 的监听 socket 及其解析后的地址。
// Close 是并发安全的，且仅释放 fd 一次
type Listener struct {
	Addr net.Addr

	mu sync.Mutex
	fd int
}

// New 创建一个监听 socket，仅支持 TCP IPv4 与 UDS 两种网络类型
// ""/"tcp"/"tcp4" 均表示 TCP IPv4，"uds" 表示 Unix domain socket
// TCP 空地址表示 ":0"，空主机绑定 IPv4 通配地址
// 非字面量或非 IPv4 主机将被拒绝，因为 DNS 和 IPv6 不在本 listener
// 当前范围内
func New(opt option.ListenerOption) (*Listener, error) {
	switch opt.Network {
	case "", "tcp", "tcp4":
		return listenTCP4(opt)
	case "uds":
		return listenUDS(opt)
	default:
		return nil, fmt.Errorf("%w: unsupported listener network %q", neterr.ErrInvalidOption, opt.Network)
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
	return bindListen(fd, &unix.SockaddrInet4{Port: port, Addr: ip4}, opt.Backlog, address, func(gsa unix.Sockaddr) (net.Addr, error) {
		inet, ok := gsa.(*unix.SockaddrInet4)
		if !ok {
			return nil, fmt.Errorf("listener: getsockname returned %T, want *SockaddrInet4", gsa)
		}
		return &net.TCPAddr{IP: net.IPv4(inet.Addr[0], inet.Addr[1], inet.Addr[2], inet.Addr[3]), Port: inet.Port}, nil
	})
}

// bindListen 完成 bind→listen→getsockname→构造 Listener 的公共收尾，失败时 fd 已关闭
// backlog<=0 时回退到 option.DefaultBacklog，使未经 Normalize 的直接调用方也有合理默认
func bindListen(fd int, sa unix.Sockaddr, backlog int, label string, makeAddr func(unix.Sockaddr) (net.Addr, error)) (*Listener, error) {
	if backlog <= 0 {
		backlog = option.DefaultBacklog
	}
	if err := unix.Bind(fd, sa); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: bind %s: %w", label, err)
	}
	if err := unix.Listen(fd, backlog); err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: listen: %w", err)
	}
	gsa, err := unix.Getsockname(fd)
	if err != nil {
		safeClose(fd)
		return nil, fmt.Errorf("listener: getsockname: %w", err)
	}
	addr, err := makeAddr(gsa)
	if err != nil {
		safeClose(fd)
		return nil, err
	}
	return &Listener{fd: fd, Addr: addr}, nil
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

func listenUDS(opt option.ListenerOption) (*Listener, error) {
	path := opt.Address
	if path == "" {
		return nil, fmt.Errorf("%w: uds listener requires a non-empty socket path", neterr.ErrInvalidOption)
	}
	// 删除残留的 socket 文件，避免 bind 因 EADDRINUSE 失败
	_ = os.Remove(path)

	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("listener: socket: %w", err)
	}
	return bindListen(fd, &unix.SockaddrUnix{Name: path}, opt.Backlog, path, func(gsa unix.Sockaddr) (net.Addr, error) {
		unixAddr, ok := gsa.(*unix.SockaddrUnix)
		if !ok {
			return nil, fmt.Errorf("listener: getsockname returned %T, want *SockaddrUnix", gsa)
		}
		return &net.UnixAddr{Name: unixAddr.Name, Net: "uds"}, nil
	})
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
