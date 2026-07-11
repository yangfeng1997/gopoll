//go:build linux && amd64

package connector

import (
	"errors"
	"net"
	"os"
	"testing"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
)

func TestCreateAndConnectTCPImmediateOrInProgress(t *testing.T) {
	// Listen on an ephemeral TCP port, then connect to it. The connect either
	// completes immediately (loopback) or reports in-progress; either is valid.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()

	res, err := CreateAndConnect("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("CreateAndConnect: %v", err)
	}
	defer unix.Close(res.FD)
	if res.Outcome != OutcomeImmediate && res.Outcome != OutcomeInProgress {
		t.Fatalf("Outcome = %v, want Immediate or InProgress", res.Outcome)
	}
	// If in-progress, settle it by polling for writability.
	if res.Outcome == OutcomeInProgress {
		pollWritable(t, res.FD)
	}
	soe, err := SOError(res.FD)
	if err != nil {
		t.Fatalf("SOError: %v", err)
	}
	if soe != 0 {
		t.Fatalf("SO_ERROR = %d, want 0 after connecting to a live listener", soe)
	}
}

func TestCreateAndConnectTCPRefused(t *testing.T) {
	// Find a port that is not listening by binding and closing immediately.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	res, err := CreateAndConnect("tcp", addr)
	if err != nil {
		// connect() returned the refusal synchronously — acceptable.
		return
	}
	// Non-blocking connect may instead return EINPROGRESS; the refusal surfaces
	// asynchronously via SO_ERROR once the fd becomes writable.
	defer unix.Close(res.FD)
	if res.Outcome != OutcomeInProgress {
		t.Fatalf("Outcome = %v, want InProgress (refusal is deferred)", res.Outcome)
	}
	pollWritable(t, res.FD)
	soe, err := SOError(res.FD)
	if err != nil {
		t.Fatalf("SOError: %v", err)
	}
	if soe == 0 {
		t.Fatal("SO_ERROR = 0, want non-zero (ECONNREFUSED) for refused port")
	}
	if unix.Errno(soe) != unix.ECONNREFUSED {
		t.Fatalf("SO_ERROR = %v, want ECONNREFUSED", unix.Errno(soe))
	}
}

func TestCreateAndConnectUnix(t *testing.T) {
	path := "/tmp/gopoll-connector-unix-test.sock"
	_ = os.Remove(path)
	defer os.Remove(path)

	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("Listen unix: %v", err)
	}
	defer ln.Close()

	res, err := CreateAndConnect("unix", path)
	if err != nil {
		t.Fatalf("CreateAndConnect unix: %v", err)
	}
	defer unix.Close(res.FD)
	if res.Outcome != OutcomeImmediate && res.Outcome != OutcomeInProgress {
		t.Fatalf("Outcome = %v, want Immediate or InProgress", res.Outcome)
	}
	if res.Outcome == OutcomeInProgress {
		pollWritable(t, res.FD)
	}
	soe, err := SOError(res.FD)
	if err != nil {
		t.Fatalf("SOError: %v", err)
	}
	if soe != 0 {
		t.Fatalf("SO_ERROR = %d, want 0", soe)
	}
}

func TestCreateAndConnectUnsupportedNetwork(t *testing.T) {
	_, err := CreateAndConnect("sctp", "127.0.0.1:0")
	if !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("err = %v, want ErrInvalidOption", err)
	}
}

func pollWritable(t *testing.T, fd int) {
	t.Helper()
	pfds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}
	for i := 0; i < 200; i++ {
		n, err := unix.Poll(pfds, 100)
		if err != nil && err != unix.EINTR {
			t.Fatalf("Poll: %v", err)
		}
		if n > 0 && pfds[0].Revents&unix.POLLOUT != 0 {
			return
		}
	}
	t.Fatal("connect fd never became writable")
}
