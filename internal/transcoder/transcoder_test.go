package transcoder

import (
	"bufio"
	"bytes"
	"os/exec"
	"testing"
	"time"

	"github.com/pion/rtp"
)

// scanNALUs runs splitAnnexB over the input and returns the NAL units found.
func scanNALUs(t *testing.T, data []byte) [][]byte {
	t.Helper()
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Split(splitAnnexB)
	var out [][]byte
	for scanner.Scan() {
		if len(scanner.Bytes()) > 0 {
			out = append(out, append([]byte(nil), scanner.Bytes()...))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}
	return out
}

func TestSplitAnnexBStartCodes(t *testing.T) {
	// Mix of 4-byte and 3-byte start codes, as libx264 emits.
	input := []byte{
		0x00, 0x00, 0x00, 0x01, 0x67, 0xAA, // SPS via 4-byte SC
		0x00, 0x00, 0x01, 0x68, 0xBB, // PPS via 3-byte SC
		0x00, 0x00, 0x00, 0x01, 0x65, 0xCC, 0xDD, // IDR via 4-byte SC
	}
	nalus := scanNALUs(t, input)
	if len(nalus) != 3 {
		t.Fatalf("expected 3 NALUs, got %d", len(nalus))
	}
	wantFirst := []byte{0x67, 0xAA}
	if !bytes.Equal(nalus[0], wantFirst) {
		t.Fatalf("first NALU = %x, want %x", nalus[0], wantFirst)
	}
	wantLast := []byte{0x65, 0xCC, 0xDD}
	if !bytes.Equal(nalus[2], wantLast) {
		t.Fatalf("last NALU = %x, want %x", nalus[2], wantLast)
	}
}

func TestSplitAnnexBGarbagePrefix(t *testing.T) {
	// Bytes before the first start code must be skipped, not yielded.
	input := []byte{
		0xDE, 0xAD, 0xBE, 0xEF,
		0x00, 0x00, 0x00, 0x01, 0x41, 0x99,
	}
	nalus := scanNALUs(t, input)
	if len(nalus) != 1 {
		t.Fatalf("expected 1 NALU, got %d", len(nalus))
	}
	if !bytes.Equal(nalus[0], []byte{0x41, 0x99}) {
		t.Fatalf("NALU = %x", nalus[0])
	}
}

// TestDoneSignaledOnSpontaneousExit guards the "silent ffmpeg death" bug:
// when ffmpeg exits on its own (here: immediately, on empty input), Done()
// must fire without anyone calling Close(), and the process must be reaped.
func TestDoneSignaledOnSpontaneousExit(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	tc, err := New(Config{
		Label:    "test-spontaneous",
		OnPacket: func(*rtp.Packet) {},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// Closing stdin from the outside simulates ffmpeg deciding to exit;
	// crucially we do NOT call tc.Close() — Done must fire anyway.
	_ = tc.stdin.Close()
	select {
	case <-tc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Done() not signaled after ffmpeg exited")
	}
	// Close after spontaneous death must be a safe no-op.
	tc.Close()
}

func TestCloseTerminatesFFmpeg(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	tc, err := New(Config{
		Label:    "test-close",
		OnPacket: func(*rtp.Packet) {},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	done := make(chan struct{})
	go func() { tc.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not return within 5s")
	}
	select {
	case <-tc.Done():
	default:
		t.Fatal("Done() not closed after Close()")
	}
}
