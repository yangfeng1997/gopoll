//go:build linux && amd64

package logging

import (
	"fmt"
	"io"
	"os"
)

type Logger interface {
	Printf(format string, args ...any)
}

type StdLogger struct {
	Writer io.Writer
}

func (l StdLogger) Printf(format string, args ...any) {
	w := l.Writer
	if w == nil {
		w = os.Stderr
	}
	fmt.Fprintf(w, format+"\n", args...)
}

type NullLogger struct{}

func (NullLogger) Printf(string, ...any) {}

// Metrics 是低开销运行时计数器的可观测性钩子。钩子方法仅在安装了非 nil 的 Metrics
// 时调用，且当使用 NullMetrics 时不得在热路径上分配 labels/strings/maps
type Metrics interface {
	// IncrConnection 增加/减少连接计数器
	IncrConnection(role uint8, delta int64)
	// IncrAccepted 增加接受计数器
	IncrAccepted(delta int64)
	// ObservePending 报告所有循环的当前聚合待发送字节数
	ObservePending(bytes int64)
}

// NullMetrics 是默认的空操作 metrics 钩子：所有方法都被内联为空，因此在禁用
// metrics 时热路径零开销
type NullMetrics struct{}

func (NullMetrics) IncrConnection(uint8, int64)  {}
func (NullMetrics) IncrAccepted(int64)            {}
func (NullMetrics) ObservePending(int64)         {}
