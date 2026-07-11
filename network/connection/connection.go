//go:build linux && amd64

// Package connection 定义了网络连接的公共身份元数据。运行时 socket 状态有意放在
// network/internal 中
package connection

// Role 描述连接是被接受的还是主动拨出的
type Role uint8

const (
	RoleAccepted Role = iota + 1
	RoleDialed
)

type ID uint64
type Generation uint64
