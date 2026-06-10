package relay

import (
	"testing"
	"time"
)

// waitUntil polls cond every 10 ms for up to 2 s. Returns true if the
// deadline was exceeded without cond holding.
func waitUntil(t *testing.T, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return !cond()
}

// TestIndexAllocatorFullRange guards the off-by-one that made index 255
// unallocatable: all 256 indices must be handed out before exhaustion.
func TestIndexAllocatorFullRange(t *testing.T) {
	var a indexAllocator
	seen := make(map[uint8]bool)
	for i := 0; i < 256; i++ {
		idx, ok := a.take()
		if !ok {
			t.Fatalf("allocator exhausted after %d indices, want 256", i)
		}
		if seen[idx] {
			t.Fatalf("index %d handed out twice", idx)
		}
		seen[idx] = true
	}
	if _, ok := a.take(); ok {
		t.Fatal("allocator handed out a 257th index")
	}
	a.release(42)
	idx, ok := a.take()
	if !ok || idx != 42 {
		t.Fatalf("expected recycled index 42, got %d (ok=%v)", idx, ok)
	}
}

// TestRemoveStreamIfIdentity guards the check-then-act race: a death signal
// from an OLD reader must not tear down the NEW reader that a reconcile
// already installed under the same key.
func TestRemoveStreamIfIdentity(t *testing.T) {
	r := New(Config{})
	k := streamKey{cameraID: "cam-1", stream: "main"}
	oldReader := NewStreamReader("cam-1", "main", "rtsp://stub", 0, 1, nil)
	newReader := NewStreamReader("cam-1", "main", "rtsp://stub", 2, 3, nil)

	r.streams[k] = &activeStream{key: k, reader: newReader, videoIdx: 2, audioIdx: 3}

	// Old reader's death signal arrives late: the entry must survive.
	r.removeStreamIf(k, oldReader)
	if _, ok := r.streams[k]; !ok {
		t.Fatal("removeStreamIf removed an entry owned by a different reader")
	}

	// The owning reader's death signal must remove it.
	r.removeStreamIf(k, newReader)
	if _, ok := r.streams[k]; ok {
		t.Fatal("removeStreamIf did not remove the entry owned by the dead reader")
	}
}

// TestRemoveStreamReleasesAudioIndexEventually guards the audio index leak:
// addStream always allocates audioIdx, so removal must always recycle it —
// including for cameras without an audio track (audioParams == nil). The
// release is delayed by indexReleaseDelay, hence the eventual check via the
// allocator's free list under lock.
func TestRemoveStreamReleasesAudioIndex(t *testing.T) {
	old := indexReleaseDelay
	indexReleaseDelay = 10 * time.Millisecond
	defer func() { indexReleaseDelay = old }()

	r := New(Config{})
	k := streamKey{cameraID: "cam-1", stream: "main"}
	v, _ := r.indices.take()
	a, _ := r.indices.take()
	sr := NewStreamReader("cam-1", "main", "rtsp://stub", v, a, nil)
	// audioParams nil = camera without audio, the leaking case.
	r.streams[k] = &activeStream{key: k, reader: sr, videoIdx: v, audioIdx: a, audioParams: nil}

	r.removeStream(k)

	// finishRemoveLocked schedules the release via time.AfterFunc; poll the
	// allocator until both indices come back.
	deadlineExceeded := waitUntil(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.indices.free) == 2
	})
	if deadlineExceeded {
		r.mu.Lock()
		n := len(r.indices.free)
		r.mu.Unlock()
		t.Fatalf("expected 2 recycled indices after removal, got %d", n)
	}
}
