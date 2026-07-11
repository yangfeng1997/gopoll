//go:build linux && amd64

package logging

import (
	"bytes"
	"testing"
)

func TestStdLoggerAppendsNewline(t *testing.T) {
	var buf bytes.Buffer
	l := StdLogger{Writer: &buf}
	l.Printf("hello")
	got := buf.String()
	if got != "hello\n" {
		t.Fatalf("StdLogger.Printf = %q, want %q", got, "hello\n")
	}
}

func TestStdLoggerWritesToSpecifiedWriter(t *testing.T) {
	var buf bytes.Buffer
	l := StdLogger{Writer: &buf}
	l.Printf("msg %d", 42)
	if buf.Len() == 0 {
		t.Fatal("StdLogger did not write to specified writer")
	}
	if buf.String() != "msg 42\n" {
		t.Fatalf("got %q, want %q", buf.String(), "msg 42\n")
	}
}

func TestNullLoggerNoWrite(t *testing.T) {
	l := NullLogger{}
	// This should not panic and should not write anything.
	// We verify it compiles and runs without any output side-effect.
	l.Printf("should not appear anywhere")
	l.Printf("also this %d", 123)
}

// TestLoggerNoHotPathAlloc asserts the disabled-observability hooks (NullLogger,
// NullMetrics) allocate zero bytes per call, so the hot path pays no cost when
// logging/metrics are off (design §observability: near-zero cost when disabled).
func TestLoggerNoHotPathAlloc(t *testing.T) {
	l := NullLogger{}
	m := NullMetrics{}
	allocs := testing.AllocsPerRun(100, func() {
		l.Printf("reactor: accept %d", 1)
		m.IncrAccepted(1)
		m.IncrConnection(0, 1)
		m.ObservePending(42)
	})
	if allocs != 0 {
		t.Fatalf("disabled observability hooks allocated %v objs/run, want 0", allocs)
	}
}
