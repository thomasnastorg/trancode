package relay

import (
	"fmt"
	"log"
	"sync/atomic"

	gortsplib "github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/pion/rtp"
)

type rtpMsg struct {
	index uint8
	data  []byte
}

type CodecParams struct {
	Codec string
	SPS   []byte
	PPS   []byte
	VPS   []byte
}

type StreamReader struct {
	cameraID string
	stream   string
	rtspURL  string
	index    uint8
	outCh    chan<- rtpMsg
	drops    atomic.Int64
	client   *gortsplib.Client
}

func NewStreamReader(cameraID, stream, rtspURL string, index uint8, outCh chan<- rtpMsg) *StreamReader {
	return &StreamReader{
		cameraID: cameraID,
		stream:   stream,
		rtspURL:  rtspURL,
		index:    index,
		outCh:    outCh,
	}
}

func (sr *StreamReader) Start() (*CodecParams, error) {
	u, err := base.ParseURL(sr.rtspURL)
	if err != nil {
		return nil, fmt.Errorf("parse RTSP URL: %w", err)
	}

	proto := gortsplib.ProtocolTCP
	sr.client = &gortsplib.Client{
		Scheme:   u.Scheme,
		Host:     u.Host,
		Protocol: &proto,
	}

	if err := sr.client.Start(); err != nil {
		return nil, fmt.Errorf("RTSP connect: %w", err)
	}

	desc, _, err := sr.client.Describe(u)
	if err != nil {
		sr.client.Close()
		return nil, fmt.Errorf("RTSP describe: %w", err)
	}

	cp, videoMedia, videoFormat, err := sr.detectCodec(desc)
	if err != nil {
		sr.client.Close()
		return nil, err
	}

	if _, err := sr.client.Setup(desc.BaseURL, videoMedia, 0, 0); err != nil {
		sr.client.Close()
		return nil, fmt.Errorf("RTSP setup: %w", err)
	}

	sr.client.OnPacketRTP(videoMedia, videoFormat, func(pkt *rtp.Packet) {
		buf, err := pkt.Marshal()
		if err != nil {
			return
		}
		msg := rtpMsg{index: sr.index, data: buf}
		select {
		case sr.outCh <- msg:
		default:
			n := sr.drops.Add(1)
			if n%1000 == 1 {
				log.Printf("stream %s/%s (idx=%d): dropped %d packets (WS backpressure)",
					sr.cameraID, sr.stream, sr.index, n)
			}
		}
	})

	if _, err := sr.client.Play(nil); err != nil {
		sr.client.Close()
		return nil, fmt.Errorf("RTSP play: %w", err)
	}

	log.Printf("RTSP started: %s/%s (idx=%d, %s)", sr.cameraID, sr.stream, sr.index, cp.Codec)
	return cp, nil
}

func (sr *StreamReader) Wait() error {
	return sr.client.Wait()
}

func (sr *StreamReader) Stop() {
	if sr.client != nil {
		sr.client.Close()
	}
}

func (sr *StreamReader) detectCodec(desc *description.Session) (*CodecParams, *description.Media, format.Format, error) {
	for _, media := range desc.Medias {
		var h264 format.H264
		if media.FindFormat(&h264) {
			return &CodecParams{
				Codec: "h264",
				SPS:   h264.SPS,
				PPS:   h264.PPS,
			}, media, &h264, nil
		}

		var h265 format.H265
		if media.FindFormat(&h265) {
			return &CodecParams{
				Codec: "h265",
				SPS:   h265.SPS,
				PPS:   h265.PPS,
				VPS:   h265.VPS,
			}, media, &h265, nil
		}
	}
	return nil, nil, nil, fmt.Errorf("no H.264 or H.265 track found for %s/%s", sr.cameraID, sr.stream)
}
