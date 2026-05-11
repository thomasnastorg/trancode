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

	pc, err := s.newPeerConnection()
	if err != nil {
		log.Printf("webrtc: NewPeerConnection: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	if _, err := pc.AddTrack(entry.Track); err != nil {
		pc.Close()
		log.Printf("webrtc: AddTrack video: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if entry.AudioTrack != nil {
		if _, err := pc.AddTrack(entry.AudioTrack); err != nil {
			pc.Close()
			log.Printf("webrtc: AddTrack audio: %v", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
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
		log.Printf("webrtc: CreateAnswer: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		pc.Close()
		log.Printf("webrtc: SetLocalDescription: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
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
// advertises H.264 baseline only, matching what we produce server-side.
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
