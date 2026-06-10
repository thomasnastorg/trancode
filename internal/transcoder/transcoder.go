// Package transcoder converts a live H.265 (HEVC) Annex-B NAL stream into
// H.264 RTP packets via an ffmpeg subprocess.
//
// We use H.264 Constrained Baseline 3.1 (profile-level-id=42e01f) because :
//   - It's universally supported by browser WebRTC stacks (hardware decode on
//     Safari/iOS, Chrome, Firefox, Edge).
//   - We control libx264's output, so the SPS bytes are predictable and
//     bit-exact match the SDP `profile-level-id=42e01f` advertised in tracks.go.
//   - Hardware encoders (NVENC / QSV / VAAPI) all support H.264 baseline,
//     so this code path is GPU-ready without further changes.
//
// The historical comment said H.264 was avoided because cameras emit SPS bytes
// that don't match SDP — but that was for the PASSTHROUGH path (raw camera
// bitstream). Here we re-encode, so we own the SPS. libx264 with
// `-profile:v baseline -level 3.1` produces constraint_set0/1/2 = 1 →
// profile-level-id = 42e01f exactly. No mismatch.
//
// Input: HEVC Annex-B NAL units written via WriteAnnexB.
// Output: H.264 RTP packets (RFC 6184, single-NAL + FU-A) delivered to
// the OnPacket callback.
package transcoder

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

const (
	rtpPayloadType = 102 // dynamic; must match the PT registered for H264 in tracks.go
	rtpClockRate   = 90000
	rtpMTU         = 1200
)

// stdinWriteTimeout bounds each write to ffmpeg's stdin. A live-but-frozen
// ffmpeg that stops draining stdin would otherwise block the writer forever
// while it holds writeMu — wedging the whole ingest connection with no
// signal (Done only fires when stdout closes).
const stdinWriteTimeout = 5 * time.Second

// Transcoder wraps an ffmpeg HEVC->H.264 subprocess.
type Transcoder struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	// stdinFile is stdin downcast to *os.File when possible, to set write
	// deadlines (supported on pipes since Go 1.10).
	stdinFile *os.File
	stdout    io.ReadCloser

	label    string
	onPacket func(pkt *rtp.Packet)

	payloader codecs.H264Payloader
	ssrc      uint32
	seq       uint16

	fps int

	writeMu sync.Mutex
	closed  bool

	// readDone is closed by readLoop when ffmpeg's stdout reaches EOF (clean
	// stop or spontaneous death). The reaper goroutine then calls cmd.Wait()
	// — never before, per the os/exec contract on StdoutPipe — and closes
	// doneCh. doneCh therefore fires for BOTH Close() and an ffmpeg crash,
	// and the process is always reaped (no zombie).
	readDone chan struct{}
	doneCh   chan struct{}
}

// Config configures the transcoder.
type Config struct {
	Label string
	// OnPacket receives each output RTP packet. The same *rtp.Packet is
	// reused across calls (SequenceNumber/Payload/Marker mutate between
	// invocations): the callback must marshal or deep-copy synchronously and
	// never retain the pointer.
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
	// 1s of VBV buffer (= bitrate). Was 2× before, but that introduced up to
	// 2s of rate-control latency on libx264 — visibly broken for surveillance.
	bufsize := bitrate
	scale := fmt.Sprintf("scale=-2:%d,fps=%d", cfg.Height, cfg.FPS)
	// 1 IDR every 1 second — short GOP wins over latency-variance avoidance in
	// presence of WS backpressure on the input side. At GOP=1s, the freeze caps
	// at 1s instead of 3s — visible perceived stutter drops drastically.
	gop := fmt.Sprintf("%d", cfg.FPS*1)

	fpsStr := fmt.Sprintf("%d", cfg.FPS)
	cmd := exec.Command("ffmpeg",
		"-hide_banner",
		"-loglevel", "warning",
		"-fflags", "nobuffer",
		"-flags", "low_delay",
		// Tell ffmpeg the input is a fixed-rate stream — avoids it inferring
		// PTS from wall-clock arrival times (which propagates network jitter
		// from the Pi link directly into the encoder's PTS).
		"-r", fpsStr,
		"-f", "hevc",
		"-i", "pipe:0",
		"-vf", scale,
		// CFR forces strict constant frame rate on output, dropping or
		// duplicating as needed instead of inheriting input jitter.
		"-vsync", "cfr",
		"-r", fpsStr,
		// libx264 ultrafast + zerolatency + baseline 3.1.
		// repeat-headers=1 → SPS/PPS in every keyframe, so a peer that joins
		// mid-stream gets a parseable bitstream as soon as the next IDR.
		// scenecut=0 → no scene-cut-driven IDR insertion; IDR cadence is
		// strictly driven by -g (keeps latency variance bounded).
		"-c:v", "libx264",
		"-profile:v", "baseline",
		"-level", "3.1",
		"-tune", "zerolatency",
		"-preset", "ultrafast",
		// Minimal-latency rate control :
		//   - no nal-hrd=cbr (forces CBR with HRD compliance → adds bufsize latency)
		//   - bufsize == bitrate so VBV holds at most 1 second of buffer (was 2s)
		//   - scenecut=0 so IDR cadence is strictly -g (predictable latency variance)
		//   - repeat-headers=1 so peers joining mid-stream get SPS/PPS instantly
		"-x264-params", "repeat-headers=1:scenecut=0:rc-lookahead=0:sync-lookahead=0:sliced-threads=0",
		"-b:v", bitrate,
		"-maxrate", maxrate,
		"-bufsize", bufsize,
		// 2 threads per ffmpeg. With N concurrent transcoders running, N×4
		// saturated an 8-vCPU VM (over-subscription → scheduler contention).
		// libx264 ultrafast scales well to 2 threads without much overhead.
		"-threads", "2",
		"-g", gop,
		"-keyint_min", gop,
		"-an",
		"-f", "h264", // raw H.264 Annex-B output (start codes + NAL units)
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

	stdinFile, _ := stdin.(*os.File)
	t := &Transcoder{
		cmd:       cmd,
		stdin:     stdin,
		stdinFile: stdinFile,
		stdout:    stdout,
		label:     cfg.Label,
		onPacket:  cfg.OnPacket,
		ssrc:      rand.Uint32(), // nolint:gosec
		fps:       cfg.FPS,
		readDone:  make(chan struct{}),
		doneCh:    make(chan struct{}),
	}

	go t.drainStderr(stderr)
	go t.readLoop()
	go t.reap()

	log.Printf("transcoder[%s]: started ffmpeg (HEVC->H.264 baseline 3.1) pid=%d", t.label, cmd.Process.Pid)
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
	if t.stdinFile != nil {
		_ = t.stdinFile.SetWriteDeadline(time.Now().Add(stdinWriteTimeout))
	}
	_, err := t.stdin.Write(data)
	return err
}

// Close terminates the ffmpeg subprocess. Idempotent, and safe to call after
// a spontaneous ffmpeg death (the reaper has already collected the process).
func (t *Transcoder) Close() {
	t.writeMu.Lock()
	if t.closed {
		t.writeMu.Unlock()
		return
	}
	t.closed = true
	t.writeMu.Unlock()

	// Closing stdin asks ffmpeg to flush and exit; the reaper then closes
	// doneCh. If ffmpeg ignores the EOF (stuck decode), kill it.
	_ = t.stdin.Close()
	select {
	case <-t.doneCh:
	case <-time.After(2 * time.Second):
		_ = t.cmd.Process.Kill()
		<-t.doneCh
	}
	log.Printf("transcoder[%s]: stopped", t.label)
}

// Done is closed once the ffmpeg process has exited and been reaped — whether
// via Close() or a spontaneous death (crash, OOM-kill, corrupt input). Callers
// owning a Transcoder should watch this to detect a dead pipeline.
func (t *Transcoder) Done() <-chan struct{} { return t.doneCh }

// reap waits for readLoop to drain stdout (os/exec forbids Wait before all
// pipe reads are done), collects the process, and signals doneCh. This is the
// ONLY place cmd.Wait runs, so a spontaneously-dying ffmpeg never lingers as
// a zombie waiting for someone to call Close.
func (t *Transcoder) reap() {
	<-t.readDone
	err := t.cmd.Wait()

	t.writeMu.Lock()
	wasClosed := t.closed
	t.closed = true
	t.writeMu.Unlock()

	if !wasClosed {
		log.Printf("transcoder[%s]: ffmpeg exited on its own: %v — pipeline dead, waiting for Close", t.label, err)
	}
	close(t.doneCh)
}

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

// readLoop parses ffmpeg's H.264 Annex-B output and packetizes each Access
// Unit as RTP via Pion's H264Payloader.
//
// Latency strategy : emit each slice as soon as it arrives, with any preceding
// non-VCL NALs (SPS/PPS/SEI) attached. NO wall-clock pacing — libx264 with
// `-vsync cfr -r FPS` already paces output at the encoder. Any extra delay
// here is pure latency for no benefit.
//
// libx264 ultrafast + zerolatency emits one slice per frame, so each VCL NAL
// = one complete frame. The RTP timestamp is derived from a frame counter at
// the 90 kHz WebRTC clock rate.
func (t *Transcoder) readLoop() {
	defer close(t.readDone)
	scanner := bufio.NewScanner(t.stdout)
	// Allow large NAL units (IDR slices at 1080p can exceed default 64KB).
	scanner.Buffer(make([]byte, 1<<20), 8<<20)
	scanner.Split(splitAnnexB)

	const idrType = 5
	const nonIDRType = 1

	// Non-VCL NALs (SPS=7, PPS=8, SEI=6, AUD=9) arriving BEFORE the next slice
	// accumulate here, then get attached to that slice when we emit.
	var nonVCL []byte
	var frameCount uint64
	tsInc := uint32(rtpClockRate / uint32(t.fps))

	for scanner.Scan() {
		nalu := scanner.Bytes()
		if len(nalu) == 0 {
			continue
		}
		nalType := nalu[0] & 0x1F
		isVCL := nalType == idrType || nalType == nonIDRType

		if !isVCL {
			// Buffer non-VCL NAL to attach to the next slice.
			nonVCL = append(nonVCL, 0x00, 0x00, 0x00, 0x01)
			nonVCL = append(nonVCL, nalu...)
			continue
		}

		// VCL slice → emit immediately with any buffered non-VCL prefix.
		au := make([]byte, 0, len(nonVCL)+len(nalu)+4)
		au = append(au, nonVCL...)
		au = append(au, 0x00, 0x00, 0x00, 0x01)
		au = append(au, nalu...)
		nonVCL = nonVCL[:0]

		ts := uint32(frameCount) * tsInc
		t.payloadFrame(au, ts)
		frameCount++
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		log.Printf("transcoder[%s]: read NALU: %v", t.label, err)
	} else {
		// EOF is normal on Close but the only stdout-side signal of a
		// spontaneous ffmpeg death — always log it so a dying transcoder
		// never disappears silently (the reaper logs the exit status next).
		log.Printf("transcoder[%s]: ffmpeg stdout closed", t.label)
	}
}

func (t *Transcoder) payloadFrame(au []byte, ts uint32) {
	// H264Payloader.Payload() takes an Annex-B-framed buffer and slices it
	// into RTP-sized chunks (single-NAL when small enough, FU-A otherwise).
	chunks := t.payloader.Payload(rtpMTU, au)
	if len(chunks) == 0 {
		return
	}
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

// splitAnnexB is a bufio.SplitFunc that yields one NAL unit per call (without
// its leading start code). Supports both 3-byte (0x00 0x00 0x01) and 4-byte
// (0x00 0x00 0x00 0x01) start codes — libx264 emits 4-byte but we accept both
// for robustness.
func splitAnnexB(data []byte, atEOF bool) (advance int, token []byte, err error) {
	// Skip leading start code, if present.
	i := 0
	if scLen := startCodeLen(data, 0); scLen > 0 {
		i = scLen
	} else if !atEOF {
		// Not enough bytes to identify a start code yet — wait for more.
		if len(data) < 4 {
			return 0, nil, nil
		}
		// No start code at offset 0 — should not happen for well-formed
		// Annex-B input. Scan forward looking for one to recover.
		for j := 0; j+3 < len(data); j++ {
			if startCodeLen(data, j) > 0 {
				return j, nil, nil
			}
		}
		// No start code anywhere; skip everything and wait for more.
		return len(data), nil, nil
	}

	// From i, look for the next start code → end of this NAL.
	for j := i; j+3 < len(data); j++ {
		if scLen := startCodeLen(data, j); scLen > 0 {
			// NAL is data[i:j]. Advance past the NAL (consume up to j),
			// leaving the next start code for the next Scan() call.
			return j, data[i:j], nil
		}
	}

	if atEOF {
		// Final NAL : everything from i to end.
		if len(data) > i {
			return len(data), data[i:], nil
		}
		return len(data), nil, nil
	}

	// Need more data to find the next start code.
	return 0, nil, nil
}

// startCodeLen returns 3 or 4 if a start code starts at data[off], else 0.
func startCodeLen(data []byte, off int) int {
	if off+3 <= len(data) && data[off] == 0 && data[off+1] == 0 && data[off+2] == 1 {
		return 3
	}
	if off+4 <= len(data) && data[off] == 0 && data[off+1] == 0 && data[off+2] == 0 && data[off+3] == 1 {
		return 4
	}
	return 0
}
