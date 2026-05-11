// Package transcoder converts a live H.265 (HEVC) Annex-B NAL stream into
// VP8 RTP packets via an ffmpeg subprocess.
//
// We use VP8 (not H.264) for the transcoded path because H.264 forces us to
// match the SPS bytes exactly to the SDP-negotiated profile-level-id, and
// hardware decoders (notably Chrome/Vivaldi's VideoToolbox on macOS) silently
// refuse to decode any stream whose actual SPS doesn't match the advertised
// profile. VP8 has no such profile/level negotiation: every WebRTC stack
// supports the same VP8, no SPS/PPS, no FU-A.
//
// Input: HEVC Annex-B NAL units written via WriteAnnexB.
// Output: VP8 RTP packets (RFC 7741) delivered to the OnPacket callback.
package transcoder

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os/exec"
	"sync"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

const (
	rtpPayloadType = 96
	rtpClockRate   = 90000
	rtpMTU         = 1200
)

// Transcoder wraps an ffmpeg HEVC->VP8 subprocess.
type Transcoder struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	label    string
	onPacket func(pkt *rtp.Packet)

	payloader codecs.VP8Payloader
	ssrc      uint32
	seq       uint16

	writeMu sync.Mutex
	closed  bool
	doneCh  chan struct{}
}

// Config configures the transcoder.
type Config struct {
	Label    string
	OnPacket func(pkt *rtp.Packet)
	// Height is the output height in pixels. Width is auto-derived to keep
	// the source aspect ratio. Default 540.
	Height int
	// BitrateKbps is the target encode bitrate. Default 1500.
	BitrateKbps int
	// FPS is the output frame rate. Default 20.
	FPS int
}

// New spawns an ffmpeg subprocess and starts goroutines that read its output.
func New(cfg Config) (*Transcoder, error) {
	if cfg.OnPacket == nil {
		return nil, errors.New("OnPacket is required")
	}
	if cfg.Height <= 0 {
		cfg.Height = 540
	}
	if cfg.BitrateKbps <= 0 {
		cfg.BitrateKbps = 1500
	}
	if cfg.FPS <= 0 {
		cfg.FPS = 20
	}

	bitrate := fmt.Sprintf("%dk", cfg.BitrateKbps)
	maxrate := fmt.Sprintf("%dk", cfg.BitrateKbps*4/3)
	bufsize := fmt.Sprintf("%dk", cfg.BitrateKbps*2)
	scale := fmt.Sprintf("scale=-2:%d,fps=%d", cfg.Height, cfg.FPS)
	// 1 IDR every 3 seconds — the periodic keyframe encode is the dominant
	// source of frame-to-frame latency variance (it takes ~5-10x longer than
	// a P-frame), so spacing them out reduces the visible "tick" the user
	// notices in the rendered video. New subscribers still get an instant
	// IDR via the KeyframeTrack cache, so there's no startup penalty.
	gop := fmt.Sprintf("%d", cfg.FPS*3)

	fpsStr := fmt.Sprintf("%d", cfg.FPS)
	cmd := exec.Command("ffmpeg",
		"-hide_banner",
		"-loglevel", "warning",
		"-fflags", "nobuffer",
		"-flags", "low_delay",
		// Tell ffmpeg the input is a fixed-rate stream — this avoids it
		// inferring PTS from wall-clock arrival times (which propagates
		// network jitter from the Pi link directly into the encoder's PTS
		// and breaks downstream frame pacing).
		"-r", fpsStr,
		"-f", "hevc",
		"-i", "pipe:0",
		"-vf", scale,
		// vsync cfr forces strict constant frame rate on output, dropping
		// or duplicating as needed instead of inheriting input jitter.
		"-vsync", "cfr",
		"-r", fpsStr,
		"-c:v", "libvpx",
		"-b:v", bitrate,
		"-maxrate", maxrate,
		"-bufsize", bufsize,
		"-deadline", "realtime",
		"-cpu-used", "8",
		"-error-resilient", "1",
		"-auto-alt-ref", "0",
		"-lag-in-frames", "0",
		"-threads", "4",
		"-g", gop,
		"-keyint_min", gop,
		"-an",
		"-f", "ivf",
		"pipe:1",
	)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("ffmpeg stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("ffmpeg stdout: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("ffmpeg stderr: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("ffmpeg start: %w", err)
	}

	t := &Transcoder{
		cmd:      cmd,
		stdin:    stdin,
		stdout:   stdout,
		label:    cfg.Label,
		onPacket: cfg.OnPacket,
		ssrc:     rand.Uint32(), // nolint:gosec
		doneCh:   make(chan struct{}),
	}

	go t.drainStderr(stderr)
	go t.readLoop()

	log.Printf("transcoder[%s]: started ffmpeg (HEVC->VP8) pid=%d", t.label, cmd.Process.Pid)
	return t, nil
}

// WriteAnnexB feeds Annex-B HEVC data (start codes + NAL units) to ffmpeg.
func (t *Transcoder) WriteAnnexB(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if t.closed {
		return io.ErrClosedPipe
	}
	_, err := t.stdin.Write(data)
	return err
}

// Close terminates the ffmpeg subprocess.
func (t *Transcoder) Close() {
	t.writeMu.Lock()
	if t.closed {
		t.writeMu.Unlock()
		return
	}
	t.closed = true
	t.writeMu.Unlock()

	_ = t.stdin.Close()
	done := make(chan struct{})
	go func() { t.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		_ = t.cmd.Process.Kill()
		<-done
	}
	close(t.doneCh)
	log.Printf("transcoder[%s]: stopped", t.label)
}

func (t *Transcoder) Done() <-chan struct{} { return t.doneCh }

func (t *Transcoder) drainStderr(r io.Reader) {
	buf := make([]byte, 4096)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			log.Printf("transcoder[%s] ffmpeg: %s", t.label, string(buf[:n]))
		}
		if err != nil {
			return
		}
	}
}

// readLoop parses ffmpeg's IVF output, extracts VP8 frames, payloads them
// into RTP, and hands the packets off to the caller.
//
// IVF format:
//   - file header: 32 bytes (signature "DKIF", VP80 fourcc, dimensions, timebase)
//   - per-frame header: 4 bytes frame size (LE), 8 bytes PTS (LE)
//   - then `size` bytes of raw VP8 frame data
//
// We use the IVF PTS (in timebase units) to set RTP timestamps so that the
// frame timing the encoder intended is what the receiver sees — using wall
// clock at read time leaks bursty I/O into the timestamps and triggers freezes
// in the browser's jitter buffer.
func (t *Transcoder) readLoop() {
	header := make([]byte, 32)
	if _, err := io.ReadFull(t.stdout, header); err != nil {
		log.Printf("transcoder[%s]: read IVF header: %v", t.label, err)
		return
	}
	if string(header[:4]) != "DKIF" {
		log.Printf("transcoder[%s]: unexpected IVF signature %q", t.label, header[:4])
		return
	}
	// Timebase = numerator/denominator (seconds per PTS tick).
	timebaseDen := binary.LittleEndian.Uint32(header[16:20])
	timebaseNum := binary.LittleEndian.Uint32(header[20:24])
	if timebaseDen == 0 {
		timebaseDen = 1000
	}
	log.Printf("transcoder[%s]: IVF stream %dx%d, timebase=%d/%d",
		t.label,
		binary.LittleEndian.Uint16(header[12:14]),
		binary.LittleEndian.Uint16(header[14:16]),
		timebaseNum, timebaseDen)

	// Pace output so each frame is emitted at its scheduled wall-clock time.
	// ffmpeg produces frames in bursts (keyframes are heavier; encoder
	// scheduling jitter) — without pacing, the browser jitter buffer sees
	// irregular arrival and registers freezes. We only sleep when we're
	// early; if ffmpeg falls behind we just send as fast as we can to catch
	// up.
	var firstWall time.Time
	var firstPTS uint64
	frameHeader := make([]byte, 12)
	for {
		if _, err := io.ReadFull(t.stdout, frameHeader); err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("transcoder[%s]: read frame header: %v", t.label, err)
			}
			return
		}
		size := binary.LittleEndian.Uint32(frameHeader[0:4])
		if size == 0 || size > 8*1024*1024 {
			log.Printf("transcoder[%s]: bogus frame size %d", t.label, size)
			return
		}
		pts := binary.LittleEndian.Uint64(frameHeader[4:12])
		frame := make([]byte, size)
		if _, err := io.ReadFull(t.stdout, frame); err != nil {
			log.Printf("transcoder[%s]: read frame body: %v", t.label, err)
			return
		}

		if firstWall.IsZero() {
			firstWall = time.Now()
			firstPTS = pts
		}
		ptsSinceStart := pts - firstPTS
		expected := firstWall.Add(time.Duration(ptsSinceStart) * time.Duration(timebaseNum) * time.Second / time.Duration(timebaseDen))
		if d := time.Until(expected); d > 0 {
			time.Sleep(d)
		}

		// Convert PTS in timebase units to a 90kHz RTP timestamp.
		ts := uint32(pts * uint64(timebaseNum) * rtpClockRate / uint64(timebaseDen))
		t.payloadFrame(frame, ts)
	}
}

func (t *Transcoder) payloadFrame(frame []byte, ts uint32) {
	chunks := t.payloader.Payload(rtpMTU, frame)
	var pkt rtp.Packet
	pkt.Version = 2
	pkt.PayloadType = rtpPayloadType
	pkt.Timestamp = ts
	pkt.SSRC = t.ssrc
	for i, payload := range chunks {
		pkt.SequenceNumber = t.seq
		pkt.Marker = i == len(chunks)-1
		pkt.Payload = payload
		t.seq++
		t.onPacket(&pkt)
	}
}
