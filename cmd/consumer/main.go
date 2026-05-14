package main

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"

	"github.com/gorilla/websocket"
	"github.com/itproject-dev/trancode/internal/proto"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

var startCode = []byte{0x00, 0x00, 0x00, 0x01}

func writeNALU(w io.Writer, nalu []byte) error {
	if _, err := w.Write(startCode); err != nil {
		return err
	}
	_, err := w.Write(nalu)
	return err
}

func main() {
	serverURL := flag.String("server", "wss://localhost:8443", "server WebSocket URL")
	camera := flag.String("camera", "", "camera ID")
	stream := flag.String("stream", "sub", "stream type (main or sub)")
	token := flag.String("token", "", "auth bearer token")
	tlsSkipVerify := flag.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	flag.Parse()

	if *camera == "" {
		log.Fatal("--camera is required")
	}

	log.SetOutput(os.Stderr)

	dialer := websocket.Dialer{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: *tlsSkipVerify},
	}
	headers := http.Header{}
	if *token != "" {
		headers.Set("Authorization", "Bearer "+*token)
	}

	wsURL := fmt.Sprintf("%s/ws/watch/%s/%s", *serverURL, *camera, *stream)
	conn, _, err := dialer.Dial(wsURL, headers)
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	_, initMsg, err := conn.ReadMessage()
	if err != nil {
		log.Fatalf("read stream_info: %v", err)
	}

	var info proto.StreamInfoMsg
	if err := json.Unmarshal(initMsg, &info); err != nil {
		log.Fatalf("parse stream_info: %v", err)
	}
	log.Printf("stream: %s/%s codec=%s", info.CameraID, info.Stream, info.Codec)

	out := os.Stdout

	if info.VPS != "" {
		vps, _ := base64.StdEncoding.DecodeString(info.VPS)
		if len(vps) > 0 {
			writeNALU(out, vps)
		}
	}
	if info.SPS != "" {
		sps, _ := base64.StdEncoding.DecodeString(info.SPS)
		if len(sps) > 0 {
			writeNALU(out, sps)
		}
	}
	if info.PPS != "" {
		pps, _ := base64.StdEncoding.DecodeString(info.PPS)
		if len(pps) > 0 {
			writeNALU(out, pps)
		}
	}

	var depackH264 *codecs.H264Packet
	var depackH265 *codecs.H265Packet
	if info.Codec == "h264" {
		depackH264 = &codecs.H264Packet{}
	} else {
		depackH265 = &codecs.H265Packet{}
	}

	pktCount := 0
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Fatalf("read: %v", err)
		}

		var pkt rtp.Packet
		if err := pkt.Unmarshal(msg); err != nil {
			continue
		}

		var nalu []byte
		if depackH264 != nil {
			nalu, _ = depackH264.Unmarshal(pkt.Payload)
		} else {
			nalu, _ = depackH265.Unmarshal(pkt.Payload)
		}

		if len(nalu) > 0 {
			// pion depacketizers already emit Annex-B (start code prefixed)
			if _, err := out.Write(nalu); err != nil {
				log.Fatalf("write: %v", err)
			}
		}

		pktCount++
		if pktCount%1000 == 0 {
			log.Printf("consumer: %d packets received", pktCount)
		}
	}
}
