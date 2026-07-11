//go:build linux && amd64

// Package connection defines the public identity metadata of a network
// connection. Runtime socket state is deliberately kept in network/internal.
package connection

// Role describes whether a connection was accepted or actively dialed.
type Role uint8

const (
	RoleAccepted Role = iota + 1
	RoleDialed
)

type ID uint64
type Generation uint64
