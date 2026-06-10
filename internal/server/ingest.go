package server

import (
	"bufio"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itproject-dev/trancode/internal/transcoder"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

// WS liveness budget for the relay→server ingest connection. The 21/05
// 23:01:26 incident proved a frozen/disconnected relay can leave the TCP
// connection half-open for hours (default Linux TCP keepalive is 2 h).
// Without a read deadline, ReadMessage blocks forever, the per-conn
// streams map is never torn down, and clients keep reaching `connected`
// but receive zero RTP. We send a ping every ingestPingInterval and
// require any frame (pong included) within ingestPongWait — otherwise
// the WS is closed and the relay reconnects via its existing backoff.
const (
	ingestPongWait     = 30 * time.Second
	ingestPingInterval = 10 * time.Second
	ingestWriteWait    = 5 * time.Second
)

// ingestPacketsRecv counts every binary frame handleIngestData receives
// from the relay WS. ingestPacketsDroppedUnknownIdx counts those whose
// stream index isn't in the per-connection streams map (= silently lost
// before reaching any track). Sampled log lines fire every 500 packets so
// we can spot "indexes never registered" without log spam.
var (
	ingestPacketsRecv              atomic.Uint64
	ingestPacketsDroppedUnknownIdx atomic.Uint64
)

// ingestConnSeq hands each ingest WS connection a unique owner ID. The track
// registry uses it to make Unregister conditional on ownership: when a relay
// reconnects while its previous TCP session is still half-open, the old
// connection's deferred teardown must not deactivate entries the new
// connection has re-claimed (21/05 incident pattern).
var ingestConnSeq atomic.Uint64

// safeIDRe whitelists camera IDs and stream names coming from external input
// (relay control messages, HTTP API). They end up in file paths (archival)
// and track IDs, so path separators and dot-runs must never get through.
var safeIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

var startCode = []byte{0x00, 0x00, 0x00, 0x01}

type streamState struct {
	cameraID   string
	stream     string
	codec      string
	depackH264 *codecs.H264Packet
	depackH265 *codecs.H265Packet
	file       *bufio.Writer
	fd         *os.File
	key        StreamKey
	tc         *transcoder.Transcoder
	// tcRestartAt throttles transcoder auto-restarts after a spontaneous
	// ffmpeg death (at most one attempt per 5 s).
	tcRestartAt time.Time
	// videoTrack is the fan-out track this stream feeds, captured at
	// registration so the per-packet hot path doesn't hit the registry.
	videoTrack *KeyframeTrack
	// audioTrack is set for audio streamStates; video streamStates leave it nil.
	audioTrack *KeyframeTrack
}

func writeNALU(w io.Writer, nalu []byte) error {
	if _, err := w.Write(startCode); err != nil {
		return err
	}
	_, err := w.Write(nalu)
	return err
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ingest: upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	// Initial deadline covers the hello exchange too: a peer that opens
	// the WS without sending a hello within ingestPongWait is dropped.
	conn.SetReadDeadline(time.Now().Add(ingestPongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(ingestPongWait))
		return nil
	})

	msgType, msg, err := conn.ReadMessage()
	if err != nil || msgType != websocket.TextMessage {
		log.Printf("ingest: expected hello text message, got type=%d err=%v", msgType, err)
		return
	}
	var hello struct {
		Type   string `json:"type"`
		SiteID string `json:"site_id"`
	}
	if err := json.Unmarshal(msg, &hello); err != nil || hello.Type != "hello" {
		log.Printf("ingest: invalid hello message: %v", err)
		return
	}
	owner := ingestConnSeq.Add(1)
	log.Printf("relay connected: %s (conn=%d)", hello.SiteID, owner)

	ack, _ := json.Marshal(map[string]string{"type": "hello_ack"})
	if err := conn.WriteMessage(websocket.TextMessage, ack); err != nil {
		log.Printf("ingest: failed to send hello_ack: %v", err)
		return
	}

	streams := make(map[uint8]*streamState)
	defer func() {
		// Delete as we go so closeStream's keyStillFed check sees only the
		// entries not yet torn down (two indices can feed the same key after
		// a lost stream_stop — exactly one of them must unregister it).
		for idx, st := range streams {
			delete(streams, idx)
			s.closeStream(st, streams, owner)
		}
	}()

	// Ping ticker: drives liveness detection. WriteControl is the only
	// gorilla/websocket call safe to invoke concurrently with the reader
	// loop, so we use it exclusively here. A write failure surfaces on
	// the next ReadMessage as a closed conn — no need to propagate.
	pingStop := make(chan struct{})
	defer close(pingStop)
	go func() {
		t := time.NewTicker(ingestPingInterval)
		defer t.Stop()
		for {
			select {
			case <-pingStop:
				return
			case <-t.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(ingestWriteWait)); err != nil {
					return
				}
			}
		}
	}()

	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			log.Printf("ingest: read error (site=%s): %v", hello.SiteID, err)
			return
		}
		conn.SetReadDeadline(time.Now().Add(ingestPongWait))

		if msgType == websocket.TextMessage {
			s.handleIngestControl(msg, streams, owner)
			continue
		}

		if msgType == websocket.BinaryMessage && len(msg) > 1 {
			s.handleIngestData(msg, streams)
		}
	}
}

func (s *Server) handleIngestControl(msg []byte, streams map[uint8]*streamState, owner uint64) {
	var base struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(msg, &base); err != nil {
		log.Printf("ingest: invalid control message: %v", err)
		return
	}

	switch base.Type {
	case "stream_start":
		var ss struct {
			Index    uint8  `json:"index"`
			CameraID string `json:"camera_id"`
			Stream   string `json:"stream"`
			Kind     string `json:"kind"`
			Codec    string `json:"codec"`
			SPS      string `json:"sps"`
			PPS      string `json:"pps"`
			VPS      string `json:"vps"`
		}
		if err := json.Unmarshal(msg, &ss); err != nil {
			log.Printf("ingest: invalid stream_start: %v", err)
			return
		}
		if !safeIDRe.MatchString(ss.CameraID) || !safeIDRe.MatchString(ss.Stream) {
			log.Printf("ingest: rejected stream_start with unsafe camera_id=%q stream=%q", ss.CameraID, ss.Stream)
			return
		}

		if old, exists := streams[ss.Index]; exists {
			delete(streams, ss.Index)
			s.closeStream(old, streams, owner)
		}

		if ss.Kind == "audio" {
			key := StreamKey{CameraID: ss.CameraID, Stream: ss.Stream}
			track, err := s.tracks.RegisterAudio(key, ss.Codec, owner)
			if err != nil {
				log.Printf("ingest: audio register failed for %s/%s: %v", ss.CameraID, ss.Stream, err)
				return
			}
			streams[ss.Index] = &streamState{
				cameraID:   ss.CameraID,
				stream:     ss.Stream,
				codec:      ss.Codec,
				key:        key,
				audioTrack: track,
			}
			log.Printf("audio stream started: %s/%s (index=%d, codec=%s)", ss.CameraID, ss.Stream, ss.Index, ss.Codec)
			return
		}

		st := &streamState{
			cameraID: ss.CameraID,
			stream:   ss.Stream,
			codec:    ss.Codec,
			key:      StreamKey{CameraID: ss.CameraID, Stream: ss.Stream},
		}

		if ss.Codec == "h264" {
			st.depackH264 = &codecs.H264Packet{}
		} else {
			st.depackH265 = &codecs.H265Packet{}
		}

		spsBytes, err := base64.StdEncoding.DecodeString(ss.SPS)
		if err != nil {
			log.Printf("ingest: %s/%s corrupt SPS in stream_start: %v", ss.CameraID, ss.Stream, err)
		}
		ppsBytes, err := base64.StdEncoding.DecodeString(ss.PPS)
		if err != nil {
			log.Printf("ingest: %s/%s corrupt PPS in stream_start: %v", ss.CameraID, ss.Stream, err)
		}
		var vpsBytes []byte
		if ss.VPS != "" {
			vpsBytes, err = base64.StdEncoding.DecodeString(ss.VPS)
			if err != nil {
				log.Printf("ingest: %s/%s corrupt VPS in stream_start: %v", ss.CameraID, ss.Stream, err)
			}
		}

		// Archival to disk is opt-in (--output-dir=""): when enabled, open
		// the raw bitstream file and seed it with VPS/SPS/PPS so the
		// resulting .h264/.h265 is decodable without external context.
		if s.outputDir != "" {
			ext := "h264"
			if ss.Codec == "h265" || ss.Codec == "hevc" {
				ext = "h265"
			}
			filename := filepath.Join(s.outputDir, fmt.Sprintf("%s_%s.%s", ss.CameraID, ss.Stream, ext))
			fd, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
			if err != nil {
				log.Printf("ingest: failed to open file %s: %v", filename, err)
			} else {
				bw := bufio.NewWriterSize(fd, 256*1024)
				st.file = bw
				st.fd = fd
				if ss.Codec == "h265" && len(vpsBytes) > 0 {
					writeNALU(bw, vpsBytes)
				}
				if len(spsBytes) > 0 {
					writeNALU(bw, spsBytes)
				}
				if len(ppsBytes) > 0 {
					writeNALU(bw, ppsBytes)
				}
			}
		}

		isH265 := ss.Codec == "h265" || ss.Codec == "hevc"

		// Register the WebRTC track. Both passthrough (camera-emitted H264)
		// and transcoded (libx264 from HEVC) use H.264 Constrained Baseline 3.1.
		// For the passthrough path, cameras already emit Baseline-compatible
		// bitstreams that decode under Constrained Baseline. For the transcoded
		// path, libx264 with `-profile:v baseline` produces a bit-exact match
		// of the SDP profile-level-id=42e01f (cf. transcoder.go).
		// H.264 is also the only path that has hardware encoder support if a
		// GPU is added later (NVENC / QSV / VAAPI all support H.264 baseline).
		trackCodec := "h264"
		track, err := s.tracks.Register(st.key, trackCodec, owner)
		if err != nil {
			log.Printf("ingest: track register failed for %s/%s: %v", ss.CameraID, ss.Stream, err)
			st.fd.Close()
			return
		}
		st.videoTrack = track

		if isH265 {
			tc, err := s.newTranscoder(st)
			if err != nil {
				log.Printf("ingest: failed to start transcoder for %s/%s: %v — H.265 stream won't be browser-playable", ss.CameraID, ss.Stream, err)
				s.tracks.Unregister(st.key, owner)
				st.fd.Close()
				return
			}
			st.tc = tc
		}

		streams[ss.Index] = st
		served := "h264-passthrough"
		if isH265 {
			served = "h264-transcoded"
		}
		log.Printf("stream started: %s/%s (index=%d, src=%s, %s)", ss.CameraID, ss.Stream, ss.Index, ss.Codec, served)

	case "stream_stop":
		var ss struct {
			Index    uint8  `json:"index"`
			CameraID string `json:"camera_id"`
		}
		if err := json.Unmarshal(msg, &ss); err != nil {
			return
		}
		if st, exists := streams[ss.Index]; exists {
			delete(streams, ss.Index)
			s.closeStream(st, streams, owner)
			log.Printf("stream stopped: %s (index=%d)", ss.CameraID, ss.Index)
		}
	}
}

// newTranscoder spawns the HEVC→H.264 ffmpeg pipeline feeding st's video
// track. Factored out so the data path can restart a spontaneously-dead
// ffmpeg (see maybeRestartTranscoder).
func (s *Server) newTranscoder(st *streamState) (*transcoder.Transcoder, error) {
	track := st.videoTrack
	label := fmt.Sprintf("%s/%s", st.cameraID, st.stream)
	return transcoder.New(transcoder.Config{
		Label:       label,
		Height:      s.transcodeHeight,
		BitrateKbps: s.transcodeBitrate,
		FPS:         s.transcodeFPS,
		OnPacket: func(pkt *rtp.Packet) {
			if err := track.WriteRTP(pkt); err != nil && err != io.ErrClosedPipe {
				log.Printf("track write %s: %v", label, err)
			}
		},
	})
}

// maybeRestartTranscoder replaces a dead or frozen transcoder (ffmpeg
// crashed, was OOM-killed, or stopped draining stdin) so viewers recover
// without waiting for a full stream restart. Throttled to one attempt per
// 5 s; runs on the single WS reader goroutine so st mutations are race-free.
func (s *Server) maybeRestartTranscoder(st *streamState, writeErr error) {
	if !errors.Is(writeErr, os.ErrDeadlineExceeded) {
		// A frozen-alive ffmpeg surfaces as a stdin write timeout and must
		// be killed; any other write error only warrants a restart if the
		// process is actually gone (reaped → Done closed).
		select {
		case <-st.tc.Done():
		default:
			// Transient write error on a live process; leave it alone.
			return
		}
	}
	if time.Since(st.tcRestartAt) < 5*time.Second {
		return
	}
	st.tcRestartAt = time.Now()
	st.tc.Close()
	// The replacement ffmpeg restarts seq/timestamp at 0 and the old one may
	// have died mid-AU, leaving fragments of the previous bitstream in the
	// track's AU buffer. Re-bootstrap the track exactly like a stream
	// restart, otherwise new subscribers cache a corrupt keyframe and
	// existing ones see a wild sequence jump.
	st.videoTrack.ResetForNewSource()
	tc, err := s.newTranscoder(st)
	if err != nil {
		log.Printf("ingest: transcoder restart failed for %s/%s: %v", st.cameraID, st.stream, err)
		return
	}
	st.tc = tc
	log.Printf("ingest: transcoder restarted for %s/%s after spontaneous ffmpeg exit", st.cameraID, st.stream)
}

func (s *Server) handleIngestData(msg []byte, streams map[uint8]*streamState) {
	index := msg[0]
	rtpData := msg[1:]

	total := ingestPacketsRecv.Add(1)
	st, exists := streams[index]
	if !exists {
		dropped := ingestPacketsDroppedUnknownIdx.Add(1)
		if dropped%500 == 1 {
			known := make([]uint8, 0, len(streams))
			for k := range streams {
				known = append(known, k)
			}
			log.Printf("ingest: dropped packet index=%d (unknown) dropped_total=%d known_indices=%v", index, dropped, known)
		}
		return
	}
	if total%500 == 1 {
		log.Printf("ingest: routed packet index=%d %s/%s tc_set=%v audio=%v total=%d",
			index, st.cameraID, st.stream, st.tc != nil, st.audioTrack != nil, total)
	}

	var pkt rtp.Packet
	if err := pkt.Unmarshal(rtpData); err != nil {
		return
	}

	// Audio path: forward the RTP straight to the audio track. No depack,
	// no archival yet.
	if st.audioTrack != nil {
		if err := st.audioTrack.WriteRTP(&pkt); err != nil && err != io.ErrClosedPipe {
			log.Printf("audio track write %s/%s: %v", st.cameraID, st.stream, err)
		}
		return
	}

	// H.264 passthrough: write the original RTP to the WebRTC track directly.
	// H.265: the transcoder produces H.264 RTP via its OnPacket callback,
	// so we feed it Annex-B and let it write to the track itself. The track
	// is captured at registration — no registry lookup on the hot path.
	if st.tc == nil && st.videoTrack != nil {
		if err := st.videoTrack.WriteRTP(&pkt); err != nil && err != io.ErrClosedPipe {
			log.Printf("track write %s/%s: %v", st.cameraID, st.stream, err)
		}
	}

	// Depacketization to Annex-B only feeds archival and the transcoder —
	// skip the work entirely when neither consumer exists (passthrough
	// without archival, i.e. the common case).
	if st.file == nil && st.tc == nil {
		return
	}

	var nalu []byte
	if st.depackH264 != nil {
		nalu, _ = st.depackH264.Unmarshal(pkt.Payload)
	} else if st.depackH265 != nil {
		nalu, _ = st.depackH265.Unmarshal(pkt.Payload)
	}

	if len(nalu) > 0 {
		// pion's H264/H265 depacketizers return Annex-B (start code prefixed),
		// so write the bytes directly — do not add another start code.
		if st.file != nil {
			st.file.Write(nalu)
		}
		if st.tc != nil {
			if err := st.tc.WriteAnnexB(nalu); err != nil {
				log.Printf("ingest: transcoder write failed for %s/%s: %v", st.cameraID, st.stream, err)
				s.maybeRestartTranscoder(st, err)
			}
		}
	}
}

// keyStillFed reports whether another video streamState in this connection
// still feeds the same StreamKey. Happens after a lost stream_stop: the same
// camera/stream gets re-announced under a new index while the stale entry
// lingers at the old one — tearing the stale entry down must not deactivate
// the live track.
func keyStillFed(streams map[uint8]*streamState, key StreamKey) bool {
	for _, st := range streams {
		if st.key == key && st.audioTrack == nil {
			return true
		}
	}
	return false
}

// closeStream tears down st. The caller must have already removed st from
// streams (keyStillFed inspects the remaining entries only).
func (s *Server) closeStream(st *streamState, streams map[uint8]*streamState, owner uint64) {
	if st.audioTrack != nil {
		// Audio streams share the StreamKey with their video sibling — only
		// unregister at the key level when the video side goes away.
		return
	}
	if keyStillFed(streams, st.key) {
		log.Printf("ingest: %s/%s still fed by another index — track left active", st.cameraID, st.stream)
	} else {
		s.tracks.Unregister(st.key, owner)
	}
	if st.tc != nil {
		st.tc.Close()
		st.tc = nil
	}
	if st.file != nil {
		st.file.Flush()
	}
	if st.fd != nil {
		st.fd.Close()
	}
}

func (s *Server) checkAuth(r *http.Request) bool {
	if s.token == "" {
		return true
	}
	candidate := r.URL.Query().Get("token")
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		candidate = strings.TrimPrefix(auth, "Bearer ")
	}
	// Constant-time compare: == leaks the match length/prefix through timing.
	return subtle.ConstantTimeCompare([]byte(candidate), []byte(s.token)) == 1
}
