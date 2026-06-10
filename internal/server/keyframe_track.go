package server

import (
	"log"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// KeyframeTrack is a TrackLocal that buffers the last keyframe Access Unit
// and replays it to every new subscriber before forwarding live RTP. Without
// this, a subscriber that connects between two keyframes sees P-slices first,
// which puts most browser decoders into a non-recoverable error state ("black
// screen" until the connection is restarted).
//
// AU boundaries are detected via the RTP marker bit. An AU is classified as a
// keyframe when any of its packets contains an IDR NAL (type 5), either as a
// single NAL, inside a STAP-A aggregation, or as the start of an FU-A
// fragmentation.
//
// Per-subscriber sequence numbers are remapped so that replayed packets and
// subsequent live packets form a contiguous sequence (jitter buffer + NACK
// stay happy).
type KeyframeTrack struct {
	codec    webrtc.RTPCodecCapability
	codecID  string // "h264" or "vp8"
	id       string
	streamID string

	mu           sync.Mutex
	bindings     []*kfBinding
	currentAU    []*rtp.Packet
	currentIsKey bool
	keyframeAU   []*rtp.Packet

	// auOverflows counts AUs dropped because they exceeded maxAUPackets
	// without ever carrying an RTP marker bit (broken encoder / relay bug).
	// Without the cap, currentAU grows without bound — the input is external.
	auOverflows uint64

	// unboundSent accumulates packetsSent from bindings that have since
	// unbound, keeping PacketsSent monotonic: summing only live bindings made
	// the counter regress on unbind, and the per-session delta in
	// handleWebRTCOffer underflowed to ~1.8e19 in the diag logs.
	unboundSent uint64

	// writeRTPCalls counts every call to WriteRTP (i.e. every packet the
	// upstream ingest fed to this track). Compare against PacketsSent (which
	// counts successful pion writer hops) to localise where media is dropped.
	writeRTPCalls atomic.Uint64
}

// maxAUPackets bounds the in-progress AU buffer (~1.2 MB at the 1200-byte
// RTP MTU) — far above any legitimate IDR at our bitrates.
const maxAUPackets = 1024

type kfBinding struct {
	id          string
	ssrc        webrtc.SSRC
	payloadType webrtc.PayloadType
	writer      webrtc.TrackLocalWriter

	// needsBootstrap is true until the first live packet arrives. At that
	// point we replay the latest cached keyframe AU then start gating live
	// packets until the next AU boundary. Replaying during Bind() doesn't
	// work because DTLS isn't ready yet → writes are silently dropped.
	needsBootstrap bool

	// waitForAUStart is set after a replay. We then discard live packets
	// until the current AU ends (RTP marker bit) so that subscribers never
	// receive a partial FU-A from an AU whose start they missed.
	waitForAUStart bool

	startSeq      uint16
	nextReplaySeq uint16
	seqOffset     uint16
	seqOffsetSet  bool

	// lastSentSeq is the sequence number of the last packet written to this
	// binding (replay or live). ResetForNewSource anchors the next replay
	// right after it so the subscriber sees a contiguous sequence across a
	// source restart.
	lastSentSeq uint16

	// packetsSent counts RTP packets successfully written to this binding's
	// writer (replay + live, both video and audio depending on track kind).
	// Used by handleWebRTCOffer to disambiguate "client closed without media"
	// from "server never produced media" during the first ~2 s of a session.
	packetsSent atomic.Uint64
}

func NewKeyframeTrack(codec webrtc.RTPCodecCapability, codecID, id, streamID string) *KeyframeTrack {
	return &KeyframeTrack{
		codec:    codec,
		codecID:  codecID,
		id:       id,
		streamID: streamID,
	}
}

// --- TrackLocal interface ---

func (k *KeyframeTrack) ID() string       { return k.id }
func (k *KeyframeTrack) StreamID() string { return k.streamID }
func (k *KeyframeTrack) RID() string      { return "" }
func (k *KeyframeTrack) Codec() webrtc.RTPCodecCapability {
	return k.codec
}
func (k *KeyframeTrack) Kind() webrtc.RTPCodecType {
	if strings.HasPrefix(k.codec.MimeType, "audio/") {
		return webrtc.RTPCodecTypeAudio
	}
	return webrtc.RTPCodecTypeVideo
}

func (k *KeyframeTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	target := webrtc.RTPCodecParameters{RTPCodecCapability: k.codec}
	codec, ok := matchCodec(target, ctx.CodecParameters())
	if !ok {
		return webrtc.RTPCodecParameters{}, webrtc.ErrUnsupportedCodec
	}

	startSeq := uint16(rand.Uint32()) // nolint:gosec
	b := &kfBinding{
		id:             ctx.ID(),
		ssrc:           ctx.SSRC(),
		payloadType:    codec.PayloadType,
		writer:         ctx.WriteStream(),
		startSeq:       startSeq,
		nextReplaySeq:  startSeq,
		lastSentSeq:    startSeq - 1,
		needsBootstrap: true,
	}

	k.mu.Lock()
	k.bindings = append(k.bindings, b)
	k.mu.Unlock()

	return codec, nil
}

func (k *KeyframeTrack) Unbind(ctx webrtc.TrackLocalContext) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	for i, b := range k.bindings {
		if b.id == ctx.ID() {
			k.unboundSent += b.packetsSent.Load()
			k.bindings = append(k.bindings[:i], k.bindings[i+1:]...)
			return nil
		}
	}
	return webrtc.ErrUnbindFailed
}

// WriteRTP forwards an RTP packet to all bound subscribers and updates the
// internal AU / keyframe buffer. Bindings that haven't been bootstrapped yet
// receive a replay of the latest cached keyframe AU first, then this live
// packet.
//
// The mutex is held for the whole call, binding writes included: per-binding
// state (needsBootstrap, waitForAUStart, seqOffset, nextReplaySeq) used to be
// mutated after unlock, which raced when two ingest connections briefly fed
// the same track (relay reconnect with the old TCP session still half-open).
// The writers underneath are non-blocking UDP/SRTP hops, so the added hold
// time is negligible.
func (k *KeyframeTrack) WriteRTP(pkt *rtp.Packet) error {
	k.writeRTPCalls.Add(1)
	stored := &rtp.Packet{Header: pkt.Header, Payload: append([]byte(nil), pkt.Payload...)}

	k.mu.Lock()
	defer k.mu.Unlock()

	if k.Kind() == webrtc.RTPCodecTypeAudio {
		// Stateless codecs (PCMU): every packet decodes independently, there
		// is no keyframe to cache or replay. Skip the AU bookkeeping and
		// anchor new bindings on their first packet — gating on the RTP
		// marker bit would leave audio mute until the next talkspurt
		// (RFC 3551 marker semantics) after every (re)subscription.
		for _, b := range k.bindings {
			b.needsBootstrap = false
			b.waitForAUStart = false
			_ = b.writeLive(pkt)
		}
		return nil
	}

	if len(k.currentAU) >= maxAUPackets {
		// AU never terminated (no marker bit seen): drop it instead of
		// growing without bound on a malformed source.
		k.auOverflows++
		if k.auOverflows%100 == 1 {
			log.Printf("keyframetrack %s: dropped oversized AU (>%d packets, marker bit missing?) overflows=%d",
				k.id, maxAUPackets, k.auOverflows)
		}
		k.currentAU = nil
		k.currentIsKey = false
	}
	k.currentAU = append(k.currentAU, stored)
	if k.isKeyframePayload(pkt.Payload) {
		k.currentIsKey = true
	}
	if pkt.Marker {
		if k.currentIsKey && len(k.currentAU) > 0 {
			k.keyframeAU = k.currentAU
		}
		k.currentAU = nil
		k.currentIsKey = false
	}

	for _, b := range k.bindings {
		if b.needsBootstrap {
			if len(k.keyframeAU) == 0 {
				// Stay silent until a keyframe is cached — sending live
				// P-frames before any IDR drops the decoder into an
				// unrecoverable state (black screen / infinite loading).
				continue
			}
			b.needsBootstrap = false
			// Rewrite replay timestamps to one full frame period (~3600 at
			// 90kHz/25fps) before the live TS — close enough not to look
			// like a stale frame, far enough not to be a duplicate.
			replayTS := pkt.Timestamp - 3600
			for _, r := range k.keyframeAU {
				_ = b.writeReplay(r, replayTS)
			}
			// Gate live packets until the in-progress AU ends, so the
			// subscriber doesn't get a partial FU-A whose start it missed.
			b.waitForAUStart = !pkt.Marker
			continue
		}

		if b.waitForAUStart {
			if pkt.Marker {
				b.waitForAUStart = false
			}
			continue
		}

		_ = b.writeLive(pkt)
	}
	return nil
}

// ResetForNewSource prepares the track for a fresh upstream session (stream
// restart after camera reboot / relay reconnect) while keeping every bound
// subscriber attached. The cached keyframe belongs to the previous bitstream
// and the new session's RTP sequence numbers are unrelated, so each binding
// goes back to bootstrap mode and re-anchors its sequence mapping right after
// the last packet it sent.
func (k *KeyframeTrack) ResetForNewSource() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.currentAU = nil
	k.currentIsKey = false
	k.keyframeAU = nil
	for _, b := range k.bindings {
		b.needsBootstrap = true
		b.waitForAUStart = false
		b.seqOffsetSet = false
		b.nextReplaySeq = b.lastSentSeq + 1
	}
}

// --- binding writes ---

func (b *kfBinding) writeReplay(pkt *rtp.Packet, ts uint32) error {
	h := pkt.Header
	h.SSRC = uint32(b.ssrc)
	h.PayloadType = uint8(b.payloadType)
	h.SequenceNumber = b.nextReplaySeq
	h.Timestamp = ts
	b.nextReplaySeq++
	b.lastSentSeq = h.SequenceNumber
	_, err := b.writer.WriteRTP(&h, pkt.Payload)
	if err == nil {
		b.packetsSent.Add(1)
	}
	return err
}

func (b *kfBinding) writeLive(pkt *rtp.Packet) error {
	if !b.seqOffsetSet {
		// First live packet — anchor the seq mapping. After all the replayed
		// packets have been sent (b.nextReplaySeq is now one past the last
		// replay seq), this live packet must continue at b.nextReplaySeq.
		b.seqOffset = b.nextReplaySeq - pkt.SequenceNumber
		b.seqOffsetSet = true
	}
	h := pkt.Header
	h.SSRC = uint32(b.ssrc)
	h.PayloadType = uint8(b.payloadType)
	h.SequenceNumber = pkt.SequenceNumber + b.seqOffset
	b.lastSentSeq = h.SequenceNumber
	_, err := b.writer.WriteRTP(&h, pkt.Payload)
	if err == nil {
		b.packetsSent.Add(1)
	}
	return err
}

// PacketsSent returns the cumulative number of RTP packets successfully
// written across every subscriber this track has ever had (monotonic:
// unbound subscribers' counts are folded into unboundSent so a departing
// viewer can't make the total regress mid-diagnostic). Snapshot the value
// before adding a new subscriber and again ~2 s later to detect "0 RTP
// delivered" regressions per session.
func (k *KeyframeTrack) PacketsSent() uint64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	total := k.unboundSent
	for _, b := range k.bindings {
		total += b.packetsSent.Load()
	}
	return total
}

// WriteRTPCalls returns the cumulative number of WriteRTP invocations the
// upstream ingest has made on this track. Used jointly with PacketsSent: a
// fast-growing WriteRTPCalls with PacketsSent stuck at 0 means pion's writer
// is silently rejecting packets (subscriber not bound yet, SRTP not ready,
// etc.). Both at 0 means the upstream isn't feeding this track at all.
func (k *KeyframeTrack) WriteRTPCalls() uint64 {
	return k.writeRTPCalls.Load()
}

// BindingsCount returns how many subscribers are currently bound.
func (k *KeyframeTrack) BindingsCount() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.bindings)
}

// --- helpers ---

func matchCodec(target webrtc.RTPCodecParameters, supported []webrtc.RTPCodecParameters) (webrtc.RTPCodecParameters, bool) {
	for _, c := range supported {
		if strings.EqualFold(c.MimeType, target.MimeType) {
			return c, true
		}
	}
	return webrtc.RTPCodecParameters{}, false
}

func (k *KeyframeTrack) isKeyframePayload(payload []byte) bool {
	switch k.codecID {
	case "vp8":
		return vp8IsKeyframe(payload)
	case "pcmu", "opus":
		// Audio codecs are stateless on a per-packet basis: every packet is
		// independently decodable, so treat every packet as a "keyframe"
		// from the bootstrap/replay POV.
		return true
	default:
		return h264ContainsIDR(payload)
	}
}

// vp8IsKeyframe inspects a VP8 RTP payload (RFC 7741) and reports whether
// the first VP8 bitstream byte (after the payload descriptor) carries a
// keyframe (P bit == 0). Returns false for continuation packets.
func vp8IsKeyframe(payload []byte) bool {
	if len(payload) < 1 {
		return false
	}
	// VP8 payload descriptor first byte: X|R|N|S|R|PID(3 bits).
	first := payload[0]
	if first&0x10 == 0 || first&0x07 != 0 {
		// Not the start of the first VP8 partition.
		return false
	}
	offset := 1
	if first&0x80 != 0 { // X (extension) bit
		if len(payload) <= offset {
			return false
		}
		ext := payload[offset]
		offset++
		if ext&0x80 != 0 { // I (picture id present)
			if len(payload) <= offset {
				return false
			}
			if payload[offset]&0x80 != 0 {
				offset += 2 // 15-bit picture ID
			} else {
				offset++
			}
		}
		if ext&0x40 != 0 { // L (TL0PICIDX present)
			offset++
		}
		if ext&0x30 != 0 { // T or K (TID/KEYIDX present)
			offset++
		}
	}
	if offset >= len(payload) {
		return false
	}
	// First byte of VP8 bitstream: P (inverse keyframe) is bit 0.
	return payload[offset]&0x01 == 0
}

// h264ContainsIDR reports whether an H.264 RTP payload carries (any part of) an
// IDR NAL unit. Handles single NAL, STAP-A (NAL 24), and FU-A (NAL 28).
func h264ContainsIDR(payload []byte) bool {
	if len(payload) < 1 {
		return false
	}
	nalType := payload[0] & 0x1f
	switch {
	case nalType == 5:
		return true
	case nalType == 24:
		// STAP-A: header byte followed by [size:2][nal:size]*
		offset := 1
		for offset+2 <= len(payload) {
			size := int(payload[offset])<<8 | int(payload[offset+1])
			offset += 2
			if size == 0 || offset+size > len(payload) {
				return false
			}
			if payload[offset]&0x1f == 5 {
				return true
			}
			offset += size
		}
	case nalType == 28:
		if len(payload) < 2 {
			return false
		}
		// FU-A: indicator | FU header | payload. The fragmented NAL type lives
		// in the FU header's low 5 bits, and the S bit (0x80) marks the first
		// fragment — we want to detect the keyframe at its start.
		fuHeader := payload[1]
		if fuHeader&0x80 == 0 {
			return false // middle/end fragment, already counted at start
		}
		return fuHeader&0x1f == 5
	}
	return false
}
