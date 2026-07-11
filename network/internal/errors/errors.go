//go:build linux && amd64

package errors

import "errors"

var (
	ErrPacketTooLarge = errors.New("network: packet too large")
	ErrFrameTooLarge  = errors.New("network: frame too large")
	ErrClosed         = errors.New("network: closed")
	ErrWouldBlock     = errors.New("network: operation would block")
	ErrInvalidOption  = errors.New("network: invalid option")
)
