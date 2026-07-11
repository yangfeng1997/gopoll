//go:build linux && amd64

package listener

import (
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
)

func TestListenTCP4BindsActualPort(t *testing.T) {
	opt := option.ListenerOption{
		Network:   "tcp",
		Address:   "127.0.0.1:0",
		ReuseAddr: true,
		ReusePort: true,
		Backlog:   64,
	}
	l, err := Listen(opt)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer l.Close()
	if l.FD() < 0 {
		t.Fatalf("FD = %d, want >= 0", l.FD())
	}
	tcp, ok := l.Addr.(*net.TCPAddr)
	if !ok {
		t.Fatalf("Addr type = %T, want *net.TCPAddr", l.Addr)
	}
	if tcp.Port == 0 {
		t.Fatalf("resolved port = 0, want real port for port-0 bind")
	}
	// getsockname should agree with what we can dial.
	c, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(tcp.Port)))
	if err != nil {
		t.Fatalf("Dial bound addr: %v", err)
	}
	c.Close()
}

func TestListenRejectsUnsupportedNetwork(t *testing.T) {
	_, err := Listen(option.ListenerOption{Network: "udp", Address: "127.0.0.1:0"})
	if !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("err = %v, want ErrInvalidOption for udp", err)
	}
	_, err = Listen(option.ListenerOption{Network: "sctp", Address: "127.0.0.1:0"})
	if !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("err = %v, want ErrInvalidOption for sctp", err)
	}
}

func TestListenBadAddress(t *testing.T) {
	_, err := Listen(option.ListenerOption{Network: "tcp", Address: "not-a-valid-addr", Backlog: 64})
	if !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("Listen bad address error = %v, want ErrInvalidOption", err)
	}
}

func TestListenAddressValidation(t *testing.T) {
	tests := []struct {
		name    string
		network string
		address string
	}{
		{name: "hostname", network: "tcp", address: "localhost:0"},
		{name: "ipv6 tcp4", network: "tcp4", address: "[::1]:0"},
		{name: "negative port", network: "tcp", address: "127.0.0.1:-1"},
		{name: "large port", network: "tcp", address: "127.0.0.1:65536"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Listen(option.ListenerOption{Network: tt.network, Address: tt.address})
			if !errors.Is(err, neterr.ErrInvalidOption) {
				t.Fatalf("Listen error = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestListenEmptyAddressBindsWildcard(t *testing.T) {
	l, err := Listen(option.ListenerOption{Network: "tcp", Address: ""})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer l.Close()
	addr := l.Addr.(*net.TCPAddr)
	if !addr.IP.Equal(net.IPv4zero) {
		t.Fatalf("IP = %v, want IPv4 wildcard", addr.IP)
	}
	if addr.Port == 0 {
		t.Fatal("port = 0, want assigned port")
	}
}

func TestListenerSecondCloseDoesNotCloseReusedFD(t *testing.T) {
	l, err := Listen(option.ListenerOption{Network: "tcp", Address: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	oldFD := l.FD()
	if err := l.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	newFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatalf("Eventfd: %v", err)
	}
	if newFD != oldFD {
		if err := unix.Dup2(newFD, oldFD); err != nil {
			_ = unix.Close(newFD)
			t.Fatalf("Dup2 to reused fd: %v", err)
		}
		_ = unix.Close(newFD)
	}
	defer unix.Close(oldFD)
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	var one [8]byte
	one[0] = 1
	if _, err := unix.Write(oldFD, one[:]); err != nil {
		t.Fatalf("reused fd was closed by second Close: %v", err)
	}
}

func TestListenerConcurrentCloseIsIdempotent(t *testing.T) {
	l, err := Listen(option.ListenerOption{Network: "tcp", Address: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	const callers = 32
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			errs <- l.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if got := l.FD(); got != -1 {
		t.Fatalf("FD after Close = %d, want -1", got)
	}
}

func TestListenUnixBindsAndAcceptsConnection(t *testing.T) {
	path := "/tmp/gopoll-listener-test.sock"
	_ = os.Remove(path)
	defer os.Remove(path)

	l, err := Listen(option.ListenerOption{Network: "unix", Address: path})
	if err != nil {
		t.Fatalf("Listen unix: %v", err)
	}
	defer l.Close()

	unixAddr, ok := l.Addr.(*net.UnixAddr)
	if !ok {
		t.Fatalf("Addr type = %T, want *net.UnixAddr", l.Addr)
	}
	if unixAddr.Name != path {
		t.Fatalf("Addr.Name = %s, want %s", unixAddr.Name, path)
	}
	// Dial the socket to confirm it's listening.
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("Dial unix: %v", err)
	}
	c.Close()
}

func TestListenUnixpacketBinds(t *testing.T) {
	path := "/tmp/gopoll-listener-unixpacket-test.sock"
	_ = os.Remove(path)
	defer os.Remove(path)

	l, err := Listen(option.ListenerOption{Network: "unixpacket", Address: path})
	if err != nil {
		t.Fatalf("Listen unixpacket: %v", err)
	}
	defer l.Close()
	if l.FD() < 0 {
		t.Fatalf("FD = %d, want >= 0", l.FD())
	}
}

func TestListenUnixEmptyPathRejected(t *testing.T) {
	_, err := Listen(option.ListenerOption{Network: "unix", Address: ""})
	if !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("err = %v, want ErrInvalidOption", err)
	}
}
