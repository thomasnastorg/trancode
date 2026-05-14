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
	Codec      string // "h264", "h265", "pcmu"
	SPS        []byte
	PPS        []byte
	VPS        []byte
	SampleRate int // audio only
	Channels   int // audio only
}

type StreamReader struct {
	cameraID  string
	stream    string
	rtspURL   string
	videoIdx  uint8
	audioIdx  uint8
	hasAudio  bool
	outCh     chan<- rtpMsg
	drops     atomic.Int64
	client    *gortsplib.Client
}

func NewStreamReader(cameraID, stream, rtspURL string, videoIdx, audioIdx uint8, outCh chan<- rtpMsg) *StreamReader {
	return &StreamReader{
		cameraID: cameraID,
		stream:   stream,
		rtspURL:  rtspURL,
		videoIdx: videoIdx,
		audioIdx: audioIdx,
		outCh:    outCh,
	}
}

// Start sets up the RTSP session and subscribes to the first video track.
// It also subscribes to the first audio track when one is present (currently
// only G.711 µ-law / PCMU is forwarded — that's what Hikvision visiophones
// natively emit and WebRTC supports it without transcoding). Returns the
// video codec params and the audio codec params (or nil if no audio track).
func (sr *StreamReader) Start() (*CodecParams, *CodecParams, error) {
	u, err := base.ParseURL(sr.rtspURL)
	if err != nil {
		return nil, nil, fmt.Errorf("parse RTSP URL: %w", err)
	}

	proto := gortsplib.ProtocolTCP
	sr.client = &gortsplib.Client{
		Scheme:   u.Scheme,
		Host:     u.Host,
		Protocol: &proto,
	}

	if err := sr.client.Start(); err != nil {
		return nil, nil, fmt.Errorf("RTSP connect: %w", err)
	}

	desc, _, err := sr.client.Describe(u)
	if err != nil {
		sr.client.Close()
		return nil, nil, fmt.Errorf("RTSP describe: %w", err)
	}

	videoCP, videoMedia, videoFormat, err := sr.detectVideoCodec(desc)
	if err != nil {
		sr.client.Close()
		return nil, nil, err
	}

	if _, err := sr.client.Setup(desc.BaseURL, videoMedia, 0, 0); err != nil {
		sr.client.Close()
		return nil, nil, fmt.Errorf("RTSP setup video: %w", err)
	}

	sr.client.OnPacketRTP(videoMedia, videoFormat, sr.forward(sr.videoIdx))

	// Audio is best-effort: if the camera doesn't expose it, that's fine,
	// we still play video.
	audioCP, audioMedia, audioFormat := sr.detectAudioCodec(desc)
	if audioCP != nil && audioMedia != nil {
		if _, err := sr.client.Setup(desc.BaseURL, audioMedia, 0, 0); err != nil {
			log.Printf("RTSP audio setup failed for %s/%s: %v — continuing video-only",
				sr.cameraID, sr.stream, err)
			audioCP = nil
		} else {
			sr.client.OnPacketRTP(audioMedia, audioFormat, sr.forward(sr.audioIdx))
			sr.hasAudio = true
		}
	}

	if _, err := sr.client.Play(nil); err != nil {
		sr.client.Close()
		return nil, nil, fmt.Errorf("RTSP play: %w", err)
	}

	if audioCP != nil {
		log.Printf("RTSP started: %s/%s video idx=%d (%s) + audio idx=%d (%s %dHz)",
			sr.cameraID, sr.stream, sr.videoIdx, videoCP.Codec, sr.audioIdx, audioCP.Codec, audioCP.SampleRate)
	} else {
		log.Printf("RTSP started: %s/%s video idx=%d (%s, no audio)",
			sr.cameraID, sr.stream, sr.videoIdx, videoCP.Codec)
	}
	return videoCP, audioCP, nil
}

func (sr *StreamReader) forward(idx uint8) func(*rtp.Packet) {
	return func(pkt *rtp.Packet) {
		buf, err := pkt.Marshal()
		if err != nil {
			return
		}
		msg := rtpMsg{index: idx, data: buf}
		select {
		case sr.outCh <- msg:
		default:
			n := sr.drops.Add(1)
			if n%1000 == 1 {
				log.Printf("stream %s/%s (idx=%d): dropped %d packets (WS backpressure)",
					sr.cameraID, sr.stream, idx, n)
			}
		}
	}
}

func (sr *StreamReader) Wait() error {
	return sr.client.Wait()
}

func (sr *StreamReader) Stop() {
	if sr.client != nil {
		sr.client.Close()
	}
}

func (sr *StreamReader) detectVideoCodec(desc *description.Session) (*CodecParams, *description.Media, format.Format, error) {
	for _, media := range desc.Medias {
		var h264 *format.H264
		if media.FindFormat(&h264) {
			return &CodecParams{
				Codec: "h264",
				SPS:   h264.SPS,
				PPS:   h264.PPS,
			}, media, h264, nil
		}

		var h265 *format.H265
		if media.FindFormat(&h265) {
			return &CodecParams{
				Codec: "h265",
				SPS:   h265.SPS,
				PPS:   h265.PPS,
				VPS:   h265.VPS,
			}, media, h265, nil
		}
	}
	return nil, nil, nil, fmt.Errorf("no H.264 or H.265 track found for %s/%s", sr.cameraID, sr.stream)
}

// detectAudioCodec returns the first PCMU (G.711 µ-law) audio track in the
// session, since that's what we can forward directly to WebRTC without
// transcoding. Other codecs (AAC, etc.) are ignored for now.
func (sr *StreamReader) detectAudioCodec(desc *description.Session) (*CodecParams, *description.Media, format.Format) {
	for _, media := range desc.Medias {
		var g711 *format.G711
		if media.FindFormat(&g711) {
			if !g711.MULaw {
				continue // A-law not yet supported
			}
			ch := g711.ChannelCount
			if ch == 0 {
				ch = 1
			}
			return &CodecParams{
				Codec:      "pcmu",
				SampleRate: g711.SampleRate,
				Channels:   ch,
			}, media, g711
		}
	}
	return nil, nil, nil
}
