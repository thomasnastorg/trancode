package relay

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	gortsplib "github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/pion/rtp"
)

// Watchdog tuning. The 27/05 08:14:45 incident (cam Foucherolles) had an RTSP
// session die silently — gortsplib didn't surface an error, the WS stayed up,
// no packet was ever dropped, but the camera stopped emitting. The reader sat
// zombi in r.streams for 3 days. These constants bound that blind spot to
// watchdogStaleAfter, after which we force a tear-down and rely on the
// reconcile loop to re-add the stream with a fresh RTSP session.
const (
	watchdogTick       = 5 * time.Second
	watchdogStaleAfter = 20 * time.Second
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
	cameraID string
	stream   string
	rtspURL  string
	videoIdx uint8
	audioIdx uint8
	hasAudio bool
	outCh    chan<- rtpMsg
	drops    atomic.Int64
	received atomic.Int64
	client   *gortsplib.Client

	// onDead is invoked at most once when the reader is judged dead (either
	// because gortsplib's Wait() returned, or the watchdog observed no packets
	// for watchdogStaleAfter). Set by Relay via SetOnDead before Start.
	onDead    func()
	deadOnce  sync.Once
	dead      atomic.Bool
	cancelCtx context.CancelFunc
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

// SetOnDead registers the callback fired when the reader is judged dead.
// Must be called before Start. The callback runs in a background goroutine
// and must not block; the Relay's handleReaderDead drains it to a channel.
func (sr *StreamReader) SetOnDead(cb func()) {
	sr.onDead = cb
}

// fireDead is the single entry point that the Wait()-monitor and watchdog
// goroutines both funnel through. sync.Once ensures onDead runs at most once
// regardless of which signal wins the race. The dead flag is set BEFORE
// onDead so a caller that races with insertion into Relay.streams (death
// between Start() returning and the map insert) can detect the missed signal
// via Dead() — without it the consumed Once leaves a permanent zombie.
func (sr *StreamReader) fireDead(reason string) {
	sr.deadOnce.Do(func() {
		sr.dead.Store(true)
		log.Printf("relay: stream %s/%s judged dead: %s", sr.cameraID, sr.stream, reason)
		if sr.onDead != nil {
			go sr.onDead()
		}
	})
}

// Dead reports whether fireDead has run. Used by Relay.addStream to close the
// dead-before-insert window.
func (sr *StreamReader) Dead() bool { return sr.dead.Load() }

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

	ctx, cancel := context.WithCancel(context.Background())
	sr.cancelCtx = cancel

	// Health-monitoring goroutines. Wait() returns when gortsplib detects
	// session loss (TCP RST, RTSP error, …). The watchdog covers the silent
	// case where the TCP stays open but the camera stops emitting.
	go sr.waitMonitor(ctx)
	go sr.watchdog(ctx, watchdogTick, watchdogStaleAfter)

	if audioCP != nil {
		log.Printf("RTSP started: %s/%s video idx=%d (%s) + audio idx=%d (%s %dHz)",
			sr.cameraID, sr.stream, sr.videoIdx, videoCP.Codec, sr.audioIdx, audioCP.Codec, audioCP.SampleRate)
	} else {
		log.Printf("RTSP started: %s/%s video idx=%d (%s, no audio)",
			sr.cameraID, sr.stream, sr.videoIdx, videoCP.Codec)
	}
	return videoCP, audioCP, nil
}

func (sr *StreamReader) waitMonitor(ctx context.Context) {
	err := sr.client.Wait()
	if ctx.Err() != nil {
		// Stop() initiated the close; not a death.
		return
	}
	sr.fireDead(fmt.Sprintf("gortsplib Wait returned: %v", err))
}

func (sr *StreamReader) watchdog(ctx context.Context, tick, stale time.Duration) {
	t := time.NewTicker(tick)
	defer t.Stop()
	lastSeen := time.Now()
	lastCount := sr.received.Load()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			cur := sr.received.Load()
			if cur != lastCount {
				lastCount = cur
				lastSeen = now
				continue
			}
			if now.Sub(lastSeen) >= stale {
				sr.fireDead(fmt.Sprintf("no RTP packets for %s", now.Sub(lastSeen).Round(time.Millisecond)))
				return
			}
		}
	}
}

func (sr *StreamReader) forward(idx uint8) func(*rtp.Packet) {
	return func(pkt *rtp.Packet) {
		sr.received.Add(1)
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
	if sr.cancelCtx != nil {
		sr.cancelCtx()
	}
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
