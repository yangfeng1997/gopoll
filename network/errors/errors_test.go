//go:build linux && amd64

package neterr

import (
	"testing"
)

func TestErrPacketTooLarge(t *testing.T) {
	if ErrPacketTooLarge == nil {
		t.Fatal("ErrPacketTooLarge is nil")
	}
	if got, want := ErrPacketTooLarge.Error(), "network: packet too large"; got != want {
		t.Fatalf("ErrPacketTooLarge.Error() = %q, want %q", got, want)
	}
}

func TestErrClosed(t *testing.T) {
	if ErrClosed == nil {
		t.Fatal("ErrClosed is nil")
	}
	if got, want := ErrClosed.Error(), "network: closed"; got != want {
		t.Fatalf("ErrClosed.Error() = %q, want %q", got, want)
	}
}

func TestErrWouldBlock(t *testing.T) {
	if ErrWouldBlock == nil {
		t.Fatal("ErrWouldBlock is nil")
	}
	if got, want := ErrWouldBlock.Error(), "network: operation would block"; got != want {
		t.Fatalf("ErrWouldBlock.Error() = %q, want %q", got, want)
	}
}

func TestErrInvalidOption(t *testing.T) {
	if ErrInvalidOption == nil {
		t.Fatal("ErrInvalidOption is nil")
	}
	if got, want := ErrInvalidOption.Error(), "network: invalid option"; got != want {
		t.Fatalf("ErrInvalidOption.Error() = %q, want %q", got, want)
	}
}
