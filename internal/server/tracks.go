package server

import (
	"fmt"
	"log"
	"sync"

	"github.com/pion/webrtc/v4"
)

// StreamKey identifies a camera/stream pair across the server (ingest → registry → watcher).
type StreamKey struct {
	CameraID string
	Stream   string
}

// TrackEntry holds the video (and optional audio) WebRTC fan-out tracks for a
// single ingest stream.
//
// Entries are NEVER deleted once created: a stream restart (camera reboot,
// relay reconnect) re-registers the same key and must reuse the same
// KeyframeTrack instances, because every subscribed PeerConnection is bound to
// those exact objects. Swapping in a fresh track on restart left all connected
// viewers bound to an orphan no one fed anymore — permanent black screen until
// a manual refresh.
type TrackEntry struct {
	Key        StreamKey
	Codec      string
	Track      *KeyframeTrack
	AudioCodec string
	AudioTrack *KeyframeTrack

	// owner is the ingest-connection ID that last registered this entry.
	// Unregister is a no-op for any other owner: when a relay reconnects
	// while its previous TCP session is still half-open (≤ 30 s watchdog
	// window), the old connection's deferred teardown must not deactivate
	// the entry the new connection just claimed (21/05 incident pattern).
	owner uint64

	// active gates new subscriptions: false between a stream_stop and the
	// next stream_start (handleWebRTCOffer answers 404), while the tracks
	// stay alive for already-bound subscribers.
	active bool
}

// TrackRegistry maps StreamKey → TrackEntry. The track receives RTP packets
// from the ingest path and pion fans them out to every subscribed
// PeerConnection.
type TrackRegistry struct {
	mu     sync.RWMutex
	tracks map[StreamKey]*TrackEntry
}

func NewTrackRegistry() *TrackRegistry {
	return &TrackRegistry{tracks: make(map[StreamKey]*TrackEntry)}
}

// Register creates (or reactivates) the video track for key/codec on behalf
// of ingest connection owner, and returns the track the caller must feed. The
// audio track for the same key is attached separately via RegisterAudio so
// video and audio are bundled in one TrackEntry.
func (r *TrackRegistry) Register(key StreamKey, codec string, owner uint64) (*KeyframeTrack, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.tracks[key]
	if !ok {
		entry = &TrackEntry{Key: key}
		r.tracks[key] = entry
	}

	if entry.Track != nil && entry.Codec == codec {
		// Stream restart: reuse the existing fan-out track so subscribers
		// bound to it keep receiving after the source comes back. Reset its
		// AU/keyframe state — the new RTSP session has fresh sequence
		// numbers and the cached keyframe belongs to the old bitstream.
		entry.Track.ResetForNewSource()
		entry.owner = owner
		entry.active = true
		log.Printf("tracks: re-registered %s/%s video codec=%s (track reused, owner=%d)",
			key.CameraID, key.Stream, codec, owner)
		return entry.Track, nil
	}

	var cap webrtc.RTPCodecCapability
	switch codec {
	case "h264":
		// We advertise Constrained Baseline (42e01f) rather than plain Baseline
		// (42001f) because that's what current iOS/Chrome clients offer; Pion
		// matches profile-level-id byte-for-byte (h264.go profileLevelIDMatches).
		// Hikvision cameras emit Baseline-compatible bitstreams that decode fine
		// under Constrained Baseline — same syntax, stricter subset.
		cap = webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		}
	case "vp8":
		cap = webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		}
	case "pcmu":
		cap = webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypePCMU,
			ClockRate: 8000,
			Channels:  1,
		}
	default:
		return nil, fmt.Errorf("unsupported codec %q for WebRTC track", codec)
	}

	if entry.Track != nil {
		// Codec changed across restarts (e.g. camera reconfigured H.264→H.265
		// passthrough/transcode flip). Subscribers bound to the old track
		// can't follow a codec change mid-PC; they need to re-subscribe.
		log.Printf("tracks: %s/%s codec changed %s→%s — existing subscribers must reconnect",
			key.CameraID, key.Stream, entry.Codec, codec)
	}

	trackID := fmt.Sprintf("%s_%s_v", key.CameraID, key.Stream)
	streamID := key.CameraID
	track := NewKeyframeTrack(cap, codec, trackID, streamID)

	entry.Codec = codec
	entry.Track = track
	entry.owner = owner
	entry.active = true
	log.Printf("tracks: registered %s/%s video codec=%s (owner=%d)", key.CameraID, key.Stream, codec, owner)
	return track, nil
}

// RegisterAudio attaches an audio track to the entry at the given key,
// creating the entry if needed. codec must be one supported by the
// MediaEngine (currently only "pcmu").
func (r *TrackRegistry) RegisterAudio(key StreamKey, codec string, owner uint64) (*KeyframeTrack, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if codec != "pcmu" {
		return nil, fmt.Errorf("unsupported audio codec %q", codec)
	}

	entry, ok := r.tracks[key]
	if !ok {
		entry = &TrackEntry{Key: key}
		r.tracks[key] = entry
	}

	if entry.AudioTrack != nil {
		entry.AudioTrack.ResetForNewSource()
		entry.owner = owner
		log.Printf("tracks: re-registered %s/%s audio codec=%s (track reused, owner=%d)",
			key.CameraID, key.Stream, codec, owner)
		return entry.AudioTrack, nil
	}

	cap := webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypePCMU,
		ClockRate: 8000,
		Channels:  1,
	}
	trackID := fmt.Sprintf("%s_%s_a", key.CameraID, key.Stream)
	streamID := key.CameraID
	track := NewKeyframeTrack(cap, "pcmu", trackID, streamID)

	entry.AudioCodec = codec
	entry.AudioTrack = track
	entry.owner = owner
	log.Printf("tracks: registered %s/%s audio codec=%s (owner=%d)", key.CameraID, key.Stream, codec, owner)
	return track, nil
}

// Snapshot returns a copy of the entry at key, taken under the registry lock,
// so callers (handleWebRTCOffer) never read fields concurrently mutated by
// Register/RegisterAudio. ok is false when no active stream exists at key.
func (r *TrackRegistry) Snapshot(key StreamKey) (TrackEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.tracks[key]
	if !ok || !entry.active {
		return TrackEntry{}, false
	}
	return *entry, true
}

// Unregister deactivates the entry at key if (and only if) it is still owned
// by the given ingest connection. The tracks themselves are kept so bound
// subscribers survive a stream restart.
func (r *TrackRegistry) Unregister(key StreamKey, owner uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.tracks[key]
	if !ok {
		return
	}
	if entry.owner != owner {
		log.Printf("tracks: skip unregister %s/%s — entry re-claimed by newer connection (owner=%d, caller=%d)",
			key.CameraID, key.Stream, entry.owner, owner)
		return
	}
	entry.active = false
	log.Printf("tracks: deactivated %s/%s (owner=%d)", key.CameraID, key.Stream, owner)
}
