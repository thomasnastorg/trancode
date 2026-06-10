package server

import (
	"strings"
	"testing"

	"github.com/pion/webrtc/v4"
)

// newTestServer builds a Server with the same MediaEngine wiring as
// newPeerConnection without binding any sockets, so test PCs share the
// production codec set.
func newTestServer() *Server {
	return &Server{tracks: NewTrackRegistry()}
}

// negotiate runs handleWebRTCOffer's exact pre-answer flow: build a PC with
// our MediaEngine, attach the given track entry, then apply the offer and
// drive CreateAnswer + SetLocalDescription. Returns the first error or nil.
func negotiate(t *testing.T, s *Server, entry *TrackEntry, offer string) error {
	t.Helper()
	pc, err := s.newPeerConnection()
	if err != nil {
		t.Fatalf("newPeerConnection: %v", err)
	}
	defer pc.Close()
	if _, err := pc.AddTrack(entry.Track); err != nil {
		return err
	}
	if entry.AudioTrack != nil {
		if _, err := pc.AddTrack(entry.AudioTrack); err != nil {
			return err
		}
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer, SDP: offer,
	}); err != nil {
		return err
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return err
	}
	return pc.SetLocalDescription(answer)
}

// iOSWebRTCOffer is a synthesised offer that mirrors what current iOS Safari /
// Google WebRTC SDKs advertise in production (captured 2026-05-15): H264 in
// the two modern profiles only — no plain Baseline (42001f) — plus VP8, VP9,
// AV1, and an Opus+PCMU audio block. The H264 lines are the regression
// surface for this fix: before it, Pion's strict profile-level-id match
// against our hard-coded 42001f returned ErrUnsupportedCodec at
// SetLocalDescription ("codec is not supported by remote").
const iOSWebRTCOffer = `v=0
o=- 4596489990601351948 2 IN IP4 127.0.0.1
s=-
t=0 0
a=group:BUNDLE 0 1
a=msid-semantic: WMS
m=audio 9 UDP/TLS/RTP/SAVPF 111 0 8
c=IN IP4 0.0.0.0
a=rtcp:9 IN IP4 0.0.0.0
a=ice-ufrag:abcdefgh
a=ice-pwd:0123456789abcdef0123456789ab
a=fingerprint:sha-256 12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0
a=setup:actpass
a=mid:0
a=recvonly
a=rtcp-mux
a=rtpmap:111 opus/48000/2
a=fmtp:111 minptime=10;useinbandfec=1
a=rtpmap:0 PCMU/8000
a=rtpmap:8 PCMA/8000
m=video 9 UDP/TLS/RTP/SAVPF 96 98 100 127 35
c=IN IP4 0.0.0.0
a=rtcp:9 IN IP4 0.0.0.0
a=ice-ufrag:abcdefgh
a=ice-pwd:0123456789abcdef0123456789ab
a=fingerprint:sha-256 12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0:12:34:56:78:9A:BC:DE:F0
a=setup:actpass
a=mid:1
a=recvonly
a=rtcp-mux
a=rtpmap:96 H264/90000
a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640c1f
a=rtpmap:98 H264/90000
a=fmtp:98 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f
a=rtpmap:100 VP8/90000
a=rtpmap:127 VP9/90000
a=fmtp:127 profile-id=0
a=rtpmap:35 AV1/90000
`

// TestNegotiateIOSOffer is the regression test for the bug observed
// 2026-05-15: iOS clients (and current Chrome) advertise H264 only with
// modern profile-level-ids (42e01f, 640c1f) — never plain Baseline 42001f.
// Pion v4 matches profile-level-id byte-for-byte, so the local track's
// SDPFmtpLine and the MediaEngine must both register at least one profile
// that overlaps the offer, otherwise SetLocalDescription fails with
// "codec is not supported by remote".
func TestNegotiateIOSOffer(t *testing.T) {
	s := newTestServer()
	key := StreamKey{CameraID: "cam-test", Stream: "sub"}
	if _, err := s.tracks.Register(key, "h264", 1); err != nil {
		t.Fatalf("register video: %v", err)
	}
	if _, err := s.tracks.RegisterAudio(key, "pcmu", 1); err != nil {
		t.Fatalf("register audio: %v", err)
	}
	entry, ok := s.tracks.Snapshot(key)
	if !ok {
		t.Fatal("Snapshot: entry not active after Register")
	}

	if err := negotiate(t, s, &entry, iOSWebRTCOffer); err != nil {
		t.Fatalf("negotiation failed: %v", err)
	}
}

// TestNegotiateLegacyBaselineOffer keeps coverage on the older profile so we
// don't regress 42001f-only clients while wiring up the modern profiles.
func TestNegotiateLegacyBaselineOffer(t *testing.T) {
	legacyOffer := strings.ReplaceAll(iOSWebRTCOffer,
		"profile-level-id=42e01f",
		"profile-level-id=42001f")
	legacyOffer = strings.ReplaceAll(legacyOffer,
		"profile-level-id=640c1f",
		"profile-level-id=42001f")

	s := newTestServer()
	key := StreamKey{CameraID: "cam-test", Stream: "sub"}
	if _, err := s.tracks.Register(key, "h264", 1); err != nil {
		t.Fatalf("register video: %v", err)
	}
	if _, err := s.tracks.RegisterAudio(key, "pcmu", 1); err != nil {
		t.Fatalf("register audio: %v", err)
	}
	entry, ok := s.tracks.Snapshot(key)
	if !ok {
		t.Fatal("Snapshot: entry not active after Register")
	}

	if err := negotiate(t, s, &entry, legacyOffer); err != nil {
		t.Fatalf("legacy negotiation failed: %v", err)
	}
}

// TestNegotiateVP8Offer keeps coverage on the VP8 track wiring (legacy codec
// path; the production transcoded path outputs H.264 since 65048bf).
func TestNegotiateVP8Offer(t *testing.T) {
	s := newTestServer()
	key := StreamKey{CameraID: "cam-vp8", Stream: "main"}
	if _, err := s.tracks.Register(key, "vp8", 1); err != nil {
		t.Fatalf("register video: %v", err)
	}
	if _, err := s.tracks.RegisterAudio(key, "pcmu", 1); err != nil {
		t.Fatalf("register audio: %v", err)
	}
	entry, ok := s.tracks.Snapshot(key)
	if !ok {
		t.Fatal("Snapshot: entry not active after Register")
	}

	if err := negotiate(t, s, &entry, iOSWebRTCOffer); err != nil {
		t.Fatalf("vp8 negotiation failed: %v", err)
	}
}
