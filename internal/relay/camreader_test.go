package relay

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestWatchdogFiresOnSilence verifies the watchdog triggers onDead when no
// packets arrive within the stale window. Models the 27/05 Foucherolles
// incident: RTSP session alive but emitting nothing.
func TestWatchdogFiresOnSilence(t *testing.T) {
	sr := NewStreamReader("cam-x", "main", "rtsp://stub", 0, 1, nil)
	var fired atomic.Bool
	sr.SetOnDead(func() { fired.Store(true) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sr.watchdog(ctx, 10*time.Millisecond, 50*time.Millisecond)

	deadline := time.After(500 * time.Millisecond)
	for {
		if fired.Load() {
			return
		}
		select {
		case <-deadline:
			t.Fatal("watchdog did not fire onDead within 500ms")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// TestWatchdogDoesNotFireWhilePacketsFlow verifies the watchdog stays quiet
// as long as the packet counter advances within the stale window.
func TestWatchdogDoesNotFireWhilePacketsFlow(t *testing.T) {
	sr := NewStreamReader("cam-x", "main", "rtsp://stub", 0, 1, nil)
	var fired atomic.Bool
	sr.SetOnDead(func() { fired.Store(true) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sr.watchdog(ctx, 10*time.Millisecond, 50*time.Millisecond)

	// Bump the counter every 15ms for 200ms — well inside the 50ms stale
	// window each time. The watchdog must not fire.
	stop := time.After(200 * time.Millisecond)
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
loop:
	for {
		select {
		case <-stop:
			break loop
		case <-tick.C:
			sr.received.Add(1)
		}
	}
	if fired.Load() {
		t.Fatal("watchdog fired onDead despite continuous packet flow")
	}
}

// TestFireDeadOnlyRunsOnce guards the sync.Once: both the Wait() monitor and
// the watchdog can race to declare the reader dead — onDead must run exactly
// once or the Relay would double-remove and double-release indices.
func TestFireDeadOnlyRunsOnce(t *testing.T) {
	sr := NewStreamReader("cam-x", "main", "rtsp://stub", 0, 1, nil)
	var count atomic.Int32
	sr.SetOnDead(func() { count.Add(1) })

	for i := 0; i < 5; i++ {
		go sr.fireDead("race")
	}
	time.Sleep(50 * time.Millisecond)
	if got := count.Load(); got != 1 {
		t.Fatalf("expected onDead to run once, got %d", got)
	}
}
