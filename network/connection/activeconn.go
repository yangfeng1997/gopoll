//go:build linux && amd64

package connection

import "sync/atomic"

// activeConn 持有当前正由某个所属 loop 的 OnPacket handler 分派的连接。
// 由 EventLoop 在调用 OnPacket 前 Set、调用后 Clear（栈式保护），
// 供 WriteDirect 执行内联写入而无需异步提交回 loop。
//
// 进程级而非 per-loop：WriteDirect 是每包调用的非内联热路径，其判定需读
// activeConn。全局 atomic.Pointer.Load 在 x86 编译为单条 MOV（地址固定、
// L1 常驻）；而 per-loop 方案须经 Callbacks 的 **Conn 依赖性双解引用（先读
// Conn 内的指针字段，再解引用到 EventLoop 字段），实测 4L_1024C 慢 ~12%、
// 8L_1024C 慢 ~18% 且方差显著变大。故保留进程级单变量——多 loop 抢写
// 造成的 false-sharing 远小于双解引用的 cache miss 代价
var activeConn atomic.Pointer[Conn]

// SetActiveConn 将 owner 标记为 OnPacket 分派执行中
func SetActiveConn(owner *Conn) { activeConn.Store(owner) }

// ClearActiveConn 清除分派执行中标记
func ClearActiveConn() { activeConn.Store(nil) }
