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

// Listener wraps a nonblocking, close-on-exec listening socket and its resolved
// address. Close is concurrent-safe and relinquishes the fd exactly once.
type Listener struct {
	Addr net.Addr

	mu sync.Mutex
	fd int
}

// Listen creates a TCP IPv4 listening socket. The supported networks are "tcp"
// and "tcp4". An empty address means ":0"; an empty host binds the IPv4
// wildcard. Non-literal or non-IPv4 hosts are rejected because DNS and IPv6 are
// outside this listener's current scope.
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
	if opt.ReuseAddr {
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			safeClose(fd)
			return nil, fmt.Errorf("listener: SO_REUSEADDR: %w", err)
		}
	}
	if opt.ReusePort {
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEPORT, 1); err != nil {
			safeClose(fd)
			return nil, fmt.Errorf("listener: SO_REUSEPORT: %w", err)
		}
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

// FD returns a borrowed listen socket fd for startup wiring, or -1 after Close.
// The lease is valid only before the Acceptor starts and before concurrent Close;
// FD is not a general concurrent-use ownership API. Listener retains ownership.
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
	// Unlink stale socket file so bind does not fail with EADDRINUSE.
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

// Close relinquishes and closes the listen socket exactly once. Clearing fd
// while holding the mutex prevents a later Close from closing a reused fd.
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
