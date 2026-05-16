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
type TrackEntry struct {
	Key        StreamKey
	Codec      string
	Track      *KeyframeTrack
	AudioCodec string
	AudioTrack *KeyframeTrack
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

// Register creates a video track entry for the given key/codec. The audio
// track for the same key is attached separately via RegisterAudio so video
// and audio are bundled in one TrackEntry.
func (r *TrackRegistry) Register(key StreamKey, codec string) (*TrackEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.tracks[key]; ok && existing.Track != nil {
		return existing, nil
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

	trackID := fmt.Sprintf("%s_%s_v", key.CameraID, key.Stream)
	streamID := key.CameraID
	track := NewKeyframeTrack(cap, codec, trackID, streamID)

	entry, ok := r.tracks[key]
	if !ok {
		entry = &TrackEntry{Key: key}
		r.tracks[key] = entry
	}
	entry.Codec = codec
	entry.Track = track
	log.Printf("tracks: registered %s/%s video codec=%s", key.CameraID, key.Stream, codec)
	return entry, nil
}

// RegisterAudio attaches an audio track to the entry at the given key,
// creating the entry if needed. codec must be one supported by the
// MediaEngine (currently only "pcmu").
func (r *TrackRegistry) RegisterAudio(key StreamKey, codec string) (*TrackEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.tracks[key]; ok && existing.AudioTrack != nil {
		return existing, nil
	}

	if codec != "pcmu" {
		return nil, fmt.Errorf("unsupported audio codec %q", codec)
	}
	cap := webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypePCMU,
		ClockRate: 8000,
		Channels:  1,
	}
	trackID := fmt.Sprintf("%s_%s_a", key.CameraID, key.Stream)
	streamID := key.CameraID
	track := NewKeyframeTrack(cap, "pcmu", trackID, streamID)

	entry, ok := r.tracks[key]
	if !ok {
		entry = &TrackEntry{Key: key}
		r.tracks[key] = entry
	}
	entry.AudioCodec = codec
	entry.AudioTrack = track
	log.Printf("tracks: registered %s/%s audio codec=%s", key.CameraID, key.Stream, codec)
	return entry, nil
}

func (r *TrackRegistry) Get(key StreamKey) *TrackEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.tracks[key]
}

func (r *TrackRegistry) Unregister(key StreamKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.tracks[key]; !ok {
		return
	}
	delete(r.tracks, key)
	log.Printf("tracks: unregistered %s/%s", key.CameraID, key.Stream)
}
