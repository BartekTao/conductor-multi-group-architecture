package worker

// Unit tests for the worker's timing logic (MVP-4 spec section 9):
// wake short re-poll backoff sequence, Notify reconnect backoff,
// fallback poll jitter range.

import (
	"testing"
	"time"
)

func TestWakeRepollBackoff(t *testing.T) {
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}
	if len(wakeRepollBackoff) != len(want) {
		t.Fatalf("backoff len=%d want %d", len(wakeRepollBackoff), len(want))
	}
	var total time.Duration
	for i, d := range wakeRepollBackoff {
		if d != want[i] {
			t.Fatalf("backoff[%d]=%s want %s", i, d, want[i])
		}
		total += d
	}
	// Whole chain must stay well under the fallback poll interval so
	// an early-announced retry is caught by re-poll, not fallback.
	if total > 10*time.Second {
		t.Fatalf("repoll chain total %s too long", total)
	}
}

func TestReconnectBackoff(t *testing.T) {
	d := time.Second
	for _, want := range []time.Duration{2, 4, 8, 16, 32, 32, 32} {
		d = nextReconnectBackoff(d)
		if d != want*time.Second {
			t.Fatalf("backoff=%s want %ss (cap 32s)", d, want)
		}
	}
}

func TestFallbackDelayJitterRange(t *testing.T) {
	w := New(Config{FallbackPollSec: 40})
	lo, hi := 30*time.Second, 50*time.Second // 40s +/-25%
	for i := 0; i < 500; i++ {
		if d := w.fallbackDelay(); d < lo || d >= hi {
			t.Fatalf("fallbackDelay=%s outside [%s,%s)", d, lo, hi)
		}
	}
}
