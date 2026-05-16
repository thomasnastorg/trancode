package server

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"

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
	entry := s.tracks.Get(key)
	if entry == nil {
		http.Error(w, "stream not active", http.StatusNotFound)
		return
	}

	var req sdpEnvelope
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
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

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("webrtc: %s/%s peer state=%s", cameraID, stream, state)
		if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed {
			pc.Close()
		}
	})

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
