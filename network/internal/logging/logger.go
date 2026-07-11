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

// Metrics is the observability hook for low-overhead runtime counters. Hook
// methods are invoked only when a non-nil Metrics is installed, and must not
// allocate labels/strings/maps on the hot path when the NullMetrics is used.
type Metrics interface {
	// IncrConnection opens/closes a connection counter.
	IncrConnection(role uint8, delta int64)
	// IncrAccepted increments the accept counter.
	IncrAccepted(delta int64)
	// ObservePending reports the current aggregate pending bytes across loops.
	ObservePending(bytes int64)
}

// NullMetrics is the default no-op metrics hook: all methods are inlined to
// nothing, so the hot path pays zero cost when metrics are disabled.
type NullMetrics struct{}

func (NullMetrics) IncrConnection(uint8, int64)  {}
func (NullMetrics) IncrAccepted(int64)            {}
func (NullMetrics) ObservePending(int64)         {}
