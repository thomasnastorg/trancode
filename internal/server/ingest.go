package server

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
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
	ingestPacketsRecv             atomic.Uint64
	ingestPacketsDroppedUnknownIdx atomic.Uint64
)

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
	log.Printf("relay connected: %s", hello.SiteID)

	ack, _ := json.Marshal(map[string]string{"type": "hello_ack"})
	if err := conn.WriteMessage(websocket.TextMessage, ack); err != nil {
		log.Printf("ingest: failed to send hello_ack: %v", err)
		return
	}

	streams := make(map[uint8]*streamState)
	defer func() {
		for _, st := range streams {
			s.closeStream(st)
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
			s.handleIngestControl(msg, streams)
			continue
		}

		if msgType == websocket.BinaryMessage && len(msg) > 1 {
			s.handleIngestData(msg, streams)
		}
	}
}

func (s *Server) handleIngestControl(msg []byte, streams map[uint8]*streamState) {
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

		if old, exists := streams[ss.Index]; exists {
			s.closeStream(old)
		}

		if ss.Kind == "audio" {
			key := StreamKey{CameraID: ss.CameraID, Stream: ss.Stream}
			entry, err := s.tracks.RegisterAudio(key, ss.Codec)
			if err != nil {
				log.Printf("ingest: audio register failed for %s/%s: %v", ss.CameraID, ss.Stream, err)
				return
			}
			streams[ss.Index] = &streamState{
				cameraID:   ss.CameraID,
				stream:     ss.Stream,
				codec:      ss.Codec,
				key:        key,
				audioTrack: entry.AudioTrack,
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

		spsBytes, _ := base64.StdEncoding.DecodeString(ss.SPS)
		ppsBytes, _ := base64.StdEncoding.DecodeString(ss.PPS)
		var vpsBytes []byte
		if ss.VPS != "" {
			vpsBytes, _ = base64.StdEncoding.DecodeString(ss.VPS)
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
		entry, err := s.tracks.Register(st.key, trackCodec)
		if err != nil {
			log.Printf("ingest: track register failed for %s/%s: %v", ss.CameraID, ss.Stream, err)
			st.fd.Close()
			return
		}
		track := entry.Track

		if isH265 {
			tc, err := transcoder.New(transcoder.Config{
				Label:       fmt.Sprintf("%s/%s", ss.CameraID, ss.Stream),
				Height:      s.transcodeHeight,
				BitrateKbps: s.transcodeBitrate,
				FPS:         s.transcodeFPS,
				OnPacket: func(pkt *rtp.Packet) {
					if err := track.WriteRTP(pkt); err != nil && err != io.ErrClosedPipe {
						log.Printf("track write %s/%s: %v", st.cameraID, st.stream, err)
					}
				},
			})
			if err != nil {
				log.Printf("ingest: failed to start transcoder for %s/%s: %v — H.265 stream won't be browser-playable", ss.CameraID, ss.Stream, err)
				s.tracks.Unregister(st.key)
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
			s.closeStream(st)
			delete(streams, ss.Index)
			log.Printf("stream stopped: %s (index=%d)", ss.CameraID, ss.Index)
		}
	}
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
	// so we feed it Annex-B and let it write to the track itself.
	if st.tc == nil {
		entry := s.tracks.Get(st.key)
		if entry != nil {
			if err := entry.Track.WriteRTP(&pkt); err != nil && err != io.ErrClosedPipe {
				log.Printf("track write %s/%s: %v", st.cameraID, st.stream, err)
			}
		}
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
			}
		}
	}
}

func (s *Server) closeStream(st *streamState) {
	if st.audioTrack != nil {
		// Audio streams share the StreamKey with their video sibling — only
		// unregister at the key level when the video side goes away.
		return
	}
	s.tracks.Unregister(st.key)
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
	auth := r.Header.Get("Authorization")
	if auth == "Bearer "+s.token {
		return true
	}
	return r.URL.Query().Get("token") == s.token
}
