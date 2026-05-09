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

	"github.com/gorilla/websocket"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
}

var startCode = []byte{0x00, 0x00, 0x00, 0x01}

type streamState struct {
	cameraID string
	stream   string
	codec    string
	depackH264 *codecs.H264Packet
	depackH265 *codecs.H265Packet
	file     *bufio.Writer
	fd       *os.File
	key      StreamKey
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

	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			log.Printf("ingest: read error: %v", err)
			return
		}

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

		ext := "h264"
		if ss.Codec == "h265" || ss.Codec == "hevc" {
			ext = "h265"
		}
		filename := filepath.Join(s.outputDir, fmt.Sprintf("%s_%s.%s", ss.CameraID, ss.Stream, ext))
		fd, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
		if err != nil {
			log.Printf("ingest: failed to open file %s: %v", filename, err)
			return
		}
		bw := bufio.NewWriterSize(fd, 256*1024)

		st := &streamState{
			cameraID: ss.CameraID,
			stream:   ss.Stream,
			codec:    ss.Codec,
			file:     bw,
			fd:       fd,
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

		if ss.Codec == "h265" && len(vpsBytes) > 0 {
			writeNALU(bw, vpsBytes)
		}
		if len(spsBytes) > 0 {
			writeNALU(bw, spsBytes)
		}
		if len(ppsBytes) > 0 {
			writeNALU(bw, ppsBytes)
		}

		s.registry.Register(&StreamInfo{
			Key:   st.key,
			Codec: ss.Codec,
			SPS:   spsBytes,
			PPS:   ppsBytes,
			VPS:   vpsBytes,
		})

		streams[ss.Index] = st
		log.Printf("stream started: %s/%s (index=%d, %s auto-detected)", ss.CameraID, ss.Stream, ss.Index, ss.Codec)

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

	st, exists := streams[index]
	if !exists {
		return
	}

	s.registry.Publish(st.key, rtpData)

	var pkt rtp.Packet
	if err := pkt.Unmarshal(rtpData); err != nil {
		return
	}

	var nalu []byte
	if st.depackH264 != nil {
		nalu, _ = st.depackH264.Unmarshal(pkt.Payload)
	} else if st.depackH265 != nil {
		nalu, _ = st.depackH265.Unmarshal(pkt.Payload)
	}

	if len(nalu) > 0 {
		writeNALU(st.file, nalu)
	}
}

func (s *Server) closeStream(st *streamState) {
	s.registry.Unregister(st.key)
	st.file.Flush()
	st.fd.Close()
}

func (s *Server) checkAuth(r *http.Request) bool {
	if s.token == "" {
		return true
	}
	auth := r.Header.Get("Authorization")
	return auth == "Bearer "+s.token
}
