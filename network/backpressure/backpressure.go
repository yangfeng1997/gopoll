//go:build linux && amd64

package backpressure

// State describes the backpressure state of a connection's outbound queue.
type State uint8

const (
	// Writable means pending bytes are below the high watermark.
	Writable State = iota
	// NonWritable means pending bytes exceed the high watermark but not the hard limit.
	NonWritable
	// HardLimitExceeded means pending bytes exceed the hard limit; the connection
	// should be closed and new enqueues must be rejected.
	HardLimitExceeded
)

// Watermark holds the high and hard thresholds for outbound backpressure.
type Watermark struct {
	High int
	Hard int
}

// NewWatermark constructs a Watermark with the given high and hard limits.
// A zero value for either limit disables that threshold.
//
// To keep the constructor panic-free and return no error, an inverted
// configuration (high>0, hard>0 and hard<high) is normalized by swapping the
// two values, so that High<=Hard always holds. A well-formed caller is
// unaffected; a misconfigured caller gets the less dangerous of the two
// orderings rather than a panic.
func NewWatermark(high, hard int) Watermark {
	if high > 0 && hard > 0 && hard < high {
		high, hard = hard, high
	}
	return Watermark{High: high, Hard: hard}
}

// Check returns the backpressure State for the given pending byte count.
func (w Watermark) Check(pending int) State {
	if w.Hard > 0 && pending > w.Hard {
		return HardLimitExceeded
	}
	if w.High > 0 && pending > w.High {
		return NonWritable
	}
	return Writable
}
