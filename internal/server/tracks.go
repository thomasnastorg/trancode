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

// TrackEntry holds the WebRTC fan-out track for a single ingest stream, plus
// codec parameters (kept for diagnostics and to expose to API consumers).
type TrackEntry struct {
	Key   StreamKey
	Codec string
	Track *KeyframeTrack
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

// Register creates a TrackLocalStaticRTP for the given key and codec.
// codec must be "h264" (no other browser-playable codec is supported).
func (r *TrackRegistry) Register(key StreamKey, codec string) (*TrackEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.tracks[key]; ok {
		return existing, nil
	}

	var cap webrtc.RTPCodecCapability
	switch codec {
	case "h264":
		cap = webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f",
		}
	case "vp8":
		cap = webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		}
	default:
		return nil, fmt.Errorf("unsupported codec %q for WebRTC track", codec)
	}

	trackID := fmt.Sprintf("%s_%s", key.CameraID, key.Stream)
	streamID := key.CameraID
	track := NewKeyframeTrack(cap, codec, trackID, streamID)

	entry := &TrackEntry{Key: key, Codec: codec, Track: track}
	r.tracks[key] = entry
	log.Printf("tracks: registered %s/%s codec=%s", key.CameraID, key.Stream, codec)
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
