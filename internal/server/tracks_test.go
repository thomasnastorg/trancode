package server

import "testing"

// TestRegisterReusesTrackAcrossRestart guards the "permanent black screen on
// stream restart" bug: a stream_stop + stream_start must hand back the SAME
// KeyframeTrack instance, because every subscribed PeerConnection is bound to
// that exact object — a fresh track would never feed them again.
func TestRegisterReusesTrackAcrossRestart(t *testing.T) {
	r := NewTrackRegistry()
	key := StreamKey{CameraID: "cam-1", Stream: "main"}

	first, err := r.Register(key, "h264", 1)
	if err != nil {
		t.Fatalf("first register: %v", err)
	}
	r.Unregister(key, 1)
	if _, ok := r.Snapshot(key); ok {
		t.Fatal("entry still active after Unregister")
	}

	second, err := r.Register(key, "h264", 2)
	if err != nil {
		t.Fatalf("second register: %v", err)
	}
	if first != second {
		t.Fatal("restart created a new KeyframeTrack — bound subscribers are orphaned")
	}
	if _, ok := r.Snapshot(key); !ok {
		t.Fatal("entry not active after re-register")
	}
}

// TestUnregisterRespectsOwnership guards the relay-reconnect race: the old
// half-open connection's deferred teardown must not deactivate an entry the
// new connection has re-claimed.
func TestUnregisterRespectsOwnership(t *testing.T) {
	r := NewTrackRegistry()
	key := StreamKey{CameraID: "cam-1", Stream: "main"}

	if _, err := r.Register(key, "h264", 1); err != nil {
		t.Fatalf("register conn 1: %v", err)
	}
	// New connection re-claims the key while the old one is still half-open.
	if _, err := r.Register(key, "h264", 2); err != nil {
		t.Fatalf("register conn 2: %v", err)
	}
	// Old connection finally dies; its deferred Unregister must be a no-op.
	r.Unregister(key, 1)
	if _, ok := r.Snapshot(key); !ok {
		t.Fatal("old connection's teardown deactivated the new connection's entry")
	}
	// The rightful owner can deactivate it.
	r.Unregister(key, 2)
	if _, ok := r.Snapshot(key); ok {
		t.Fatal("owner's Unregister did not deactivate the entry")
	}
}

// TestSnapshotAudioOnlyEntry guards the nil-video panic: an entry created by
// RegisterAudio alone (audio arrives before video, or audio-only intercom)
// must be invisible to subscribers until the video track exists.
func TestSnapshotAudioOnlyEntry(t *testing.T) {
	r := NewTrackRegistry()
	key := StreamKey{CameraID: "intercom-1", Stream: "main"}

	if _, err := r.RegisterAudio(key, "pcmu", 1); err != nil {
		t.Fatalf("register audio: %v", err)
	}
	if entry, ok := r.Snapshot(key); ok && entry.Track == nil {
		// Acceptable only if handleWebRTCOffer guards Track == nil; the
		// registry keeps such entries inactive so it never gets that far.
		t.Fatal("audio-only entry visible to subscribers with a nil video track")
	}

	if _, err := r.Register(key, "h264", 1); err != nil {
		t.Fatalf("register video: %v", err)
	}
	entry, ok := r.Snapshot(key)
	if !ok || entry.Track == nil || entry.AudioTrack == nil {
		t.Fatalf("expected active entry with video+audio, got ok=%v entry=%+v", ok, entry)
	}
}
