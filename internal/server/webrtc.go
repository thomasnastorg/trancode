package server

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/pion/webrtc/v4"
)

type sdpEnvelope struct {
	SDP string `json:"sdp"`
}

// handleWebRTCOffer accepts an SDP offer from a browser viewer and returns an
// SDP answer, after attaching the requested camera/stream track to the new
// PeerConnection. ICE gathering is non-trickle: we wait for it to finish before
// responding so the client doesn't have to handle trickle candidates.
//
// URL: POST /api/webrtc/{camera_id}/{stream}
// Body: {"sdp": "v=0\r\n..."}
// Response: {"sdp": "v=0\r\n..."}
func (s *Server) handleWebRTCOffer(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/api/webrtc/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "path must be /api/webrtc/{camera_id}/{stream}", http.StatusBadRequest)
		return
	}
	cameraID, stream := parts[0], parts[1]

	key := StreamKey{CameraID: cameraID, Stream: stream}
	// Snapshot under the registry lock: entry fields are mutated by
	// Register/RegisterAudio on the ingest goroutine — reading the live
	// pointer here was a data race.
	entry, ok := s.tracks.Snapshot(key)
	if !ok {
		http.Error(w, "stream not active", http.StatusNotFound)
		return
	}
	if entry.Track == nil {
		// Audio registered before video (relay message ordering) or an
		// audio-only device: there is nothing to watch yet. Without this
		// guard, AddTrack on the nil video track panicked in pion.
		http.Error(w, "video track not ready", http.StatusServiceUnavailable)
		return
	}

	var req sdpEnvelope
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.SDP == "" {
		http.Error(w, "missing sdp", http.StatusBadRequest)
		return
	}

	logOfferCodecs(cameraID, stream, req.SDP, entry.Codec, entry.AudioCodec)

	pc, err := s.newPeerConnection()
	if err != nil {
		log.Printf("webrtc: NewPeerConnection: %v", err)
		http.Error(w, "NewPeerConnection: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if _, err := pc.AddTrack(entry.Track); err != nil {
		pc.Close()
		log.Printf("webrtc: %s/%s AddTrack video (codec=%s): %v", cameraID, stream, entry.Codec, err)
		http.Error(w, "AddTrack video: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if entry.AudioTrack != nil {
		if _, err := pc.AddTrack(entry.AudioTrack); err != nil {
			pc.Close()
			log.Printf("webrtc: %s/%s AddTrack audio (codec=%s): %v", cameraID, stream, entry.AudioCodec, err)
			http.Error(w, "AddTrack audio: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	// Per-session RTP delivery probe. Goal: when a subscriber complains of
	// "black screen", read the logs and decide whether the server actually
	// emitted media (→ client / decoder fault) or stayed silent (→ upstream
	// RTSP / relay pipeline fault). Counter snapshots come from
	// KeyframeTrack.PacketsSent (sum of all bindings — single-user assumption
	// during diagnostics; multiple concurrent subscribers would skew the
	// per-session delta upwards but never to false-positive 0).
	sessionID := fmt.Sprintf("%016x", rand.Uint64()) // nolint:gosec
	peerAddr := r.RemoteAddr
	sessionStart := time.Now()
	connectedCh := make(chan time.Time, 1)
	closeReasonCh := make(chan string, 1)
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("webrtc: %s/%s peer state=%s session=%s", cameraID, stream, state, sessionID)
		switch state {
		case webrtc.PeerConnectionStateConnected:
			select {
			case connectedCh <- time.Now():
			default:
			}
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			select {
			case closeReasonCh <- state.String():
			default:
			}
			pc.Close()
		}
	})
	go func() {
		// Wait for either connected (then sample 2 s later) or an early close
		// or a global 15 s deadline if neither happens.
		var (
			reason            string
			ttConnectMS       int64 = -1
			videoBefore       uint64
			writeCallsBefore  uint64
			bindingsAtConnect int
			sampleAt          time.Time
			abortBeforeConn   bool
		)
		select {
		case t := <-connectedCh:
			ttConnectMS = t.Sub(sessionStart).Milliseconds()
			videoBefore = entry.Track.PacketsSent()
			writeCallsBefore = entry.Track.WriteRTPCalls()
			bindingsAtConnect = entry.Track.BindingsCount()
			sampleAt = t.Add(2 * time.Second)
		case reason = <-closeReasonCh:
			abortBeforeConn = true
		case <-time.After(15 * time.Second):
			reason = "never_connected_15s"
			abortBeforeConn = true
			// ICE never completed (filtered UDP, client gone right after the
			// offer). Without an explicit Close the PC lingers in
			// connecting/new — SRTP state, track binding and a UDP-mux slot
			// leak per abandoned session — since OnConnectionStateChange only
			// closes on Failed/Closed and pion's ICE timers can be slow to
			// reach Failed.
			pc.Close()
		}
		if abortBeforeConn {
			log.Printf("webrtc: subscribe_session_rtp_sent session=%s device=%s/%s peer=%s video_packets_sent=0 tt_connect_ms=-1 sample_ms=0 close_reason=%s",
				sessionID, cameraID, stream, peerAddr, reason)
			return
		}
		select {
		case reason = <-closeReasonCh:
		case <-time.After(time.Until(sampleAt)):
			reason = "still_open_2s_after_connect"
		}
		sent := entry.Track.PacketsSent() - videoBefore
		upstream := entry.Track.WriteRTPCalls() - writeCallsBefore
		sampleMS := time.Since(sessionStart).Milliseconds() - ttConnectMS
		log.Printf("webrtc: subscribe_session_rtp_sent session=%s device=%s/%s peer=%s video_packets_sent=%d upstream_writertp_calls=%d bindings_at_connect=%d tt_connect_ms=%d sample_ms=%d close_reason=%s",
			sessionID, cameraID, stream, peerAddr, sent, upstream, bindingsAtConnect, ttConnectMS, sampleMS, reason)
	}()

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  req.SDP,
	}); err != nil {
		pc.Close()
		log.Printf("webrtc: SetRemoteDescription: %v", err)
		http.Error(w, "invalid offer: "+err.Error(), http.StatusBadRequest)
		return
	}

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		pc.Close()
		log.Printf("webrtc: %s/%s CreateAnswer: %v (registered tracks: video=%s audio=%s)",
			cameraID, stream, err, entry.Codec, entry.AudioCodec)
		http.Error(w, "CreateAnswer: "+err.Error(), http.StatusInternalServerError)
		return
	}

	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		pc.Close()
		log.Printf("webrtc: %s/%s SetLocalDescription: %v (registered tracks: video=%s audio=%s)",
			cameraID, stream, err, entry.Codec, entry.AudioCodec)
		http.Error(w, "SetLocalDescription: "+err.Error(), http.StatusInternalServerError)
		return
	}
	<-gatherComplete

	resp := sdpEnvelope{SDP: pc.LocalDescription().SDP}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		log.Printf("webrtc: write response: %v", err)
	}

	log.Printf("webrtc: peer subscribed to %s/%s", cameraID, stream)
	log.Printf("webrtc: subscribe_session_started session=%s device=%s/%s peer=%s",
		sessionID, cameraID, stream, peerAddr)
}

// newPeerConnection builds a PeerConnection wired with a MediaEngine that
// advertises the H.264 profiles modern clients negotiate against. Pion does
// strict profile-level-id matching (rtpcodec.go fuzzy search) — if we don't
// register the exact profile-level-id the client offered, Bind() raises
// ErrUnsupportedCodec ("codec is not supported by remote") at
// SetLocalDescription. iOS Safari/Google WebRTC and current Chrome typically
// offer 42e01f (Constrained Baseline 3.1) and 640c1f (High 4.1); 42001f
// remains for older clients.
func (s *Server) newPeerConnection() (*webrtc.PeerConnection, error) {
	me := &webrtc.MediaEngine{}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f",
		},
		PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		},
		PayloadType: 98,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640c1f",
		},
		PayloadType: 102,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	// Level 4.1 variants. Recent iOS / Safari (and the WebKit native viewer used
	// by the front_domo app) offer ONLY 42e029 / 640c29 in their SDP. Pion does
	// strict profile-level-id matching, so without these the only match left is
	// the level-3.1 entries — which works on paper (level-asymmetry-allowed=1)
	// but some clients close the PC almost immediately after `connected`
	// because the answer's advertised level doesn't echo the offered one.
	// Registering the exact-level variants makes the answer SDP byte-identical
	// to the offer's fmtp, so the client accepts cleanly. The actual encoded
	// bitstream stays at level 3.1 (libx264 -level 3.1) — that's a strict
	// subset of level 4.1, so decoders are happy either way.
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e029",
		},
		PayloadType: 108,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640c29",
		},
		PayloadType: 110,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=420029",
		},
		PayloadType: 112,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		},
		PayloadType: 97,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	// G.711 µ-law for intercom audio (matches what Hikvision visiophones emit
	// natively in their RTSP audio track — no transcoding needed).
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypePCMU,
			ClockRate: 8000,
			Channels:  1,
		},
		PayloadType: 0, // PCMU is the well-known fixed payload type 0
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, err
	}

	se := webrtc.SettingEngine{}
	if len(s.webRTCPublicIPs) > 0 {
		se.SetNAT1To1IPs(s.webRTCPublicIPs, webrtc.ICECandidateTypeHost)
	}
	if s.webRTCUDPMux != nil {
		se.SetICEUDPMux(s.webRTCUDPMux)
	}

	api := webrtc.NewAPI(webrtc.WithMediaEngine(me), webrtc.WithSettingEngine(se))
	return api.NewPeerConnection(webrtc.Configuration{})
}

// logOfferCodecs prints one log line per m= section summarising the codecs the
// client advertised in its offer SDP, plus the codecs registered server-side
// for the requested camera/stream. Helps distinguish "client never offered our
// codec" (e.g. profile-level-id mismatch on H264) from a real Pion bug.
func logOfferCodecs(cameraID, stream, sdp, ourVideo, ourAudio string) {
	type sec struct {
		kind    string
		entries []string
	}
	var sections []sec
	var cur *sec
	rtpmap := map[string]string{}
	fmtps := map[string]string{}
	flushCur := func() {
		if cur == nil {
			return
		}
		for pt, name := range rtpmap {
			e := pt + " " + name
			if f, ok := fmtps[pt]; ok {
				e += " (" + f + ")"
			}
			cur.entries = append(cur.entries, e)
		}
		sections = append(sections, *cur)
		cur = nil
		rtpmap = map[string]string{}
		fmtps = map[string]string{}
	}
	for _, line := range strings.Split(sdp, "\n") {
		line = strings.TrimRight(line, "\r")
		switch {
		case strings.HasPrefix(line, "m="):
			flushCur()
			parts := strings.SplitN(strings.TrimPrefix(line, "m="), " ", 2)
			cur = &sec{kind: parts[0]}
		case strings.HasPrefix(line, "a=rtpmap:"):
			f := strings.SplitN(strings.TrimPrefix(line, "a=rtpmap:"), " ", 2)
			if len(f) == 2 {
				rtpmap[f[0]] = f[1]
			}
		case strings.HasPrefix(line, "a=fmtp:"):
			f := strings.SplitN(strings.TrimPrefix(line, "a=fmtp:"), " ", 2)
			if len(f) == 2 {
				fmtps[f[0]] = f[1]
			}
		}
	}
	flushCur()
	for _, s := range sections {
		log.Printf("webrtc: %s/%s offer m=%s: %s", cameraID, stream, s.kind, strings.Join(s.entries, " | "))
	}
	log.Printf("webrtc: %s/%s our tracks: video=%s audio=%s", cameraID, stream, ourVideo, ourAudio)
}
