package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itproject-dev/trancode/internal/proto"
)

type Config struct {
	ServerURL string
	// SiteID accepts:
	//   ""  or  "*"            → relay every camera the server exposes
	//   "site1"                → relay only cameras whose site_id is site1
	//   "site1,site2,site3"    → relay any camera whose site_id is in the set
	SiteID string
	Token  string
	// ServerCAFile is the path to a PEM file containing the trusted server
	// certificate (self-signed) or its issuing CA. When set, the relay only
	// trusts that cert and InsecureSkipVerify is forced to false.
	ServerCAFile string
	// TLSSkipVerify disables certificate verification entirely. Only honored
	// when ServerCAFile is empty.
	TLSSkipVerify bool
	// ReconcileInterval controls how often the relay re-fetches the camera
	// list from the server API and starts/stops StreamReaders to match.
	// Default 10 s.
	ReconcileInterval time.Duration
}

// tlsConfig builds the tls.Config used by the relay for both the WS dial and
// the camera-list HTTP client.
func (c Config) tlsConfig() (*tls.Config, error) {
	if c.ServerCAFile != "" {
		pem, err := os.ReadFile(c.ServerCAFile)
		if err != nil {
			return nil, fmt.Errorf("read server CA %s: %w", c.ServerCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("server CA %s: no usable PEM block found", c.ServerCAFile)
		}
		return &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, nil
	}
	if c.TLSSkipVerify {
		log.Printf("relay: WARNING — InsecureSkipVerify enabled, TLS MITM is possible")
		return &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}, nil
	}
	return &tls.Config{MinVersion: tls.VersionTLS12}, nil
}

type streamKey struct {
	cameraID string
	stream   string
}

type activeStream struct {
	key         streamKey
	rtspURL     string
	reader      *StreamReader
	videoIdx    uint8
	videoParams *CodecParams
	audioIdx    uint8
	audioParams *CodecParams // nil if no audio
}

// indexAllocator hands out unique uint8 indices for RTP multiplexing and
// recycles them when streams are torn down so the relay can keep running
// across many camera adds/removes without ever exceeding the 256 limit.
type indexAllocator struct {
	next int // int, not uint8: 256 means "all 0..255 handed out"
	free []uint8
}

func (a *indexAllocator) take() (uint8, bool) {
	if n := len(a.free); n > 0 {
		i := a.free[n-1]
		a.free = a.free[:n-1]
		return i, true
	}
	if a.next > 255 {
		return 0, false
	}
	i := uint8(a.next)
	a.next++
	return i, true
}

func (a *indexAllocator) release(i uint8) {
	a.free = append(a.free, i)
}

// indexReleaseDelay is how long removeStream waits before recycling a torn
// down stream's indices. rtpCh buffers ~1 s of media: releasing (and worse,
// re-taking) an index while old packets are still queued lets bitstream from
// the previous RTSP session reach the server tagged with an index now owned
// by a NEW stream — corrupt video / black screen. 5 s safely outlasts any
// realistic channel drain. var (not const) so tests can shorten the wait.
var indexReleaseDelay = 5 * time.Second

type Relay struct {
	cfg    Config
	tlsCfg *tls.Config
	rtpCh  chan rtpMsg
	ctrlCh chan []byte // pre-marshaled JSON messages to push on the live WS

	mu      sync.Mutex
	streams map[streamKey]*activeStream
	indices indexAllocator
	// adding guards against the same key being started twice while a slow
	// RTSP connect is in flight (addStream runs in its own goroutine so one
	// unreachable camera can't stall the whole reconcile pass).
	adding map[streamKey]bool
}

func New(cfg Config) *Relay {
	if cfg.ReconcileInterval == 0 {
		cfg.ReconcileInterval = 10 * time.Second
	}
	return &Relay{
		cfg: cfg,
		// 8192 ≈ 1 s of media for 6 cameras × main+sub streams at 25 fps × ~30
		// packets/frame. Was 1024 (~120 ms) — too tight: a single WS write
		// stall longer than that dropped millions of packets in one burst
		// (cf. 2026-05-16 16:03 incident, 2 M dropped on idx=10 alone), and
		// the resulting HEVC POC gaps caused black screens on subscribers.
		rtpCh:   make(chan rtpMsg, 8192),
		ctrlCh:  make(chan []byte, 64),
		streams: make(map[streamKey]*activeStream),
		adding:  make(map[streamKey]bool),
	}
}

func (r *Relay) Run(ctx context.Context) error {
	tlsCfg, err := r.cfg.tlsConfig()
	if err != nil {
		return err
	}
	r.tlsCfg = tlsCfg

	// First pass before the WS dial. The adds themselves run in goroutines
	// (slow RTSP handshakes), so some streams may announce via ctrlCh only
	// after the WS is up — the snapshot re-announce in connectAndStream and
	// the ctrlCh queue cover both orderings.
	r.reconcile()

	go r.reconcileLoop(ctx)
	go func() {
		<-ctx.Done()
		r.mu.Lock()
		for _, s := range r.streams {
			s.reader.Stop()
		}
		r.mu.Unlock()
	}()

	attempt := 0
	for {
		sessionStart := time.Now()
		err := r.connectAndStream(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A session that held for a while proves the link works: reset the
		// backoff so the next micro-cut reconnects in ~2 s. Without this,
		// attempt only ever grows over the process lifetime and every
		// reconnect eventually waits the full 30 s cap.
		if time.Since(sessionStart) > time.Minute {
			attempt = 0
		}
		attempt++
		delay := time.Duration(math.Min(float64(time.Second)*math.Pow(2, float64(attempt)), float64(30*time.Second)))
		log.Printf("relay: WS disconnected (%v), reconnecting in %v (attempt %d)", err, delay, attempt)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// reconcileLoop polls the server API at a fixed interval and adds/removes
// StreamReaders to match the latest camera list.
func (r *Relay) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.ReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.reconcile()
		}
	}
}

func (r *Relay) reconcile() {
	cameras, err := r.fetchCameras()
	if err != nil {
		log.Printf("relay: reconcile fetch failed: %v", err)
		return
	}

	desired := make(map[streamKey]string)
	for _, cam := range cameras {
		if cam.MainURL != "" {
			desired[streamKey{cam.ID, "main"}] = cam.MainURL
		}
		if cam.SubURL != "" {
			desired[streamKey{cam.ID, "sub"}] = cam.SubURL
		}
	}

	r.mu.Lock()
	type addReq struct {
		key streamKey
		url string
	}
	var toAdd []addReq
	for k, url := range desired {
		if _, exists := r.streams[k]; !exists && !r.adding[k] {
			toAdd = append(toAdd, addReq{k, url})
			r.adding[k] = true
		}
	}
	var toRemove []streamKey
	for k, as := range r.streams {
		url, want := desired[k]
		if !want {
			toRemove = append(toRemove, k)
			continue
		}
		// URL changed (typical: password rotation, IP change). The current
		// reader still has the old credentials and will keep failing RTSP
		// forever. Tear it down and re-add with the new URL.
		if url != as.rtspURL && !r.adding[k] {
			log.Printf("relay: %s/%s URL changed, restarting stream", k.cameraID, k.stream)
			toRemove = append(toRemove, k)
			toAdd = append(toAdd, addReq{k, url})
			r.adding[k] = true
		}
	}
	r.mu.Unlock()

	for _, k := range toRemove {
		r.removeStream(k)
	}
	// Each add runs in its own goroutine: addStream blocks on the full RTSP
	// connect/DESCRIBE/SETUP/PLAY handshake (~10 s timeout per unreachable
	// camera), and a serial loop let one dead camera delay every other
	// stream's (re)creation past the reconcile interval.
	for _, a := range toAdd {
		go func(k streamKey, url string) {
			defer func() {
				r.mu.Lock()
				delete(r.adding, k)
				r.mu.Unlock()
			}()
			r.addStream(k, url)
		}(a.key, a.url)
	}
}

func (r *Relay) addStream(k streamKey, rtspURL string) {
	r.mu.Lock()
	videoIdx, ok := r.indices.take()
	if !ok {
		r.mu.Unlock()
		log.Printf("relay: out of stream indices, can't add %s/%s", k.cameraID, k.stream)
		return
	}
	audioIdx, ok := r.indices.take()
	if !ok {
		r.indices.release(videoIdx)
		r.mu.Unlock()
		log.Printf("relay: out of stream indices, can't add %s/%s", k.cameraID, k.stream)
		return
	}
	r.mu.Unlock()

	sr := NewStreamReader(k.cameraID, k.stream, rtspURL, videoIdx, audioIdx, r.rtpCh)
	// Wire the death callback BEFORE Start: the watchdog and Wait()-monitor
	// goroutines are spawned inside Start, so onDead must already be in place
	// to avoid a missed first signal if the session dies immediately. The
	// callback carries the reader's identity so a death signal can never tear
	// down a NEWER reader that replaced this one in the meantime.
	sr.SetOnDead(func() { r.handleReaderDead(k, sr) })
	vCP, aCP, err := sr.Start()
	if err != nil {
		log.Printf("relay: failed to start %s/%s: %v", k.cameraID, k.stream, err)
		r.mu.Lock()
		r.indices.release(videoIdx)
		r.indices.release(audioIdx)
		r.mu.Unlock()
		return
	}

	as := &activeStream{
		key: k, rtspURL: rtspURL, reader: sr,
		videoIdx: videoIdx, videoParams: vCP,
		audioIdx: audioIdx, audioParams: aCP,
	}
	r.mu.Lock()
	r.streams[k] = as
	r.mu.Unlock()

	// Close the dead-before-insert window: if the session died between
	// Start() returning and the map insert above, fireDead already ran (Once
	// consumed) and its handleReaderDead found nothing to remove — without
	// this check the entry would sit as a permanent zombie that no signal
	// ever clears (the exact Foucherolles failure mode, recreated).
	if sr.Dead() {
		r.removeStreamIf(k, sr)
		return
	}

	// Push stream_start messages onto the active WS via ctrlCh. If the WS
	// is currently disconnected, they queue up to ~64 deep; on reconnect
	// the snapshot loop in connectAndStream re-announces everything from
	// r.streams anyway, so a dropped ctrlCh message isn't fatal.
	r.enqueueStartMessages(as)
}

// handleReaderDead is invoked by a StreamReader's watchdog or Wait()-monitor
// goroutine when it detects the RTSP session is dead. Removing from r.streams
// lets the next reconcile (≤ ReconcileInterval later) re-add the stream with
// a fresh RTSP session. This is the recovery path that was missing before:
// pre-watchdog, a silent RTSP death left a zombi entry in r.streams that
// nothing ever cleared (cf. cam Foucherolles incident, 2026-05-27 → 2026-05-30).
func (r *Relay) handleReaderDead(k streamKey, sr *StreamReader) {
	log.Printf("relay: tearing down dead reader %s/%s — reconcile will re-add", k.cameraID, k.stream)
	r.removeStreamIf(k, sr)
}

// removeStream tears down whatever reader currently owns k. Reconcile-driven
// (camera deleted, URL changed): the caller has decided the key itself must
// go, regardless of which reader instance holds it.
func (r *Relay) removeStream(k streamKey) {
	r.mu.Lock()
	as, ok := r.streams[k]
	if !ok {
		r.mu.Unlock()
		return
	}
	r.finishRemoveLocked(k, as)
}

// removeStreamIf tears down k only if it is still owned by reader sr.
// Death-signal driven: between the signal and the lock, a reconcile may have
// already replaced the entry with a fresh healthy reader — removing blindly
// would kill it for nothing (spurious stream_stop + video cut). Always stops
// sr itself so a dead-before-insert reader's gortsplib client is released.
func (r *Relay) removeStreamIf(k streamKey, sr *StreamReader) {
	r.mu.Lock()
	as, ok := r.streams[k]
	if !ok || as.reader != sr {
		r.mu.Unlock()
		sr.Stop()
		return
	}
	r.finishRemoveLocked(k, as)
}

// finishRemoveLocked completes a removal. Caller holds r.mu; released here.
// Indices are NOT recycled immediately: rtpCh can still hold ~1 s of packets
// from the torn-down session, and recycling the index right away (URL-change
// does remove+add back-to-back) would tag those stale HEVC packets with an
// index the server now maps to a brand-new stream — corrupt bitstream on the
// subscriber side. The delayed release lets the channel drain first; the
// server drops the in-flight packets as unknown-index in the meantime.
func (r *Relay) finishRemoveLocked(k streamKey, as *activeStream) {
	delete(r.streams, k)
	r.mu.Unlock()

	time.AfterFunc(indexReleaseDelay, func() {
		r.mu.Lock()
		r.indices.release(as.videoIdx)
		r.indices.release(as.audioIdx)
		r.mu.Unlock()
	})

	as.reader.Stop()
	log.Printf("relay: stopped %s/%s", k.cameraID, k.stream)

	r.enqueue(proto.StreamStopMsg{
		Type:     "stream_stop",
		Index:    as.videoIdx,
		CameraID: k.cameraID,
	})
	if as.audioParams != nil {
		r.enqueue(proto.StreamStopMsg{
			Type:     "stream_stop",
			Index:    as.audioIdx,
			CameraID: k.cameraID,
		})
	}
}

func (r *Relay) enqueueStartMessages(s *activeStream) {
	vMsg := proto.StreamStartMsg{
		Type:     "stream_start",
		Index:    s.videoIdx,
		CameraID: s.key.cameraID,
		Stream:   s.key.stream,
		Kind:     "video",
		Codec:    s.videoParams.Codec,
	}
	if len(s.videoParams.SPS) > 0 {
		vMsg.SPS = base64.StdEncoding.EncodeToString(s.videoParams.SPS)
	}
	if len(s.videoParams.PPS) > 0 {
		vMsg.PPS = base64.StdEncoding.EncodeToString(s.videoParams.PPS)
	}
	if len(s.videoParams.VPS) > 0 {
		vMsg.VPS = base64.StdEncoding.EncodeToString(s.videoParams.VPS)
	}
	r.enqueue(vMsg)

	if s.audioParams != nil {
		r.enqueue(proto.StreamStartMsg{
			Type:       "stream_start",
			Index:      s.audioIdx,
			CameraID:   s.key.cameraID,
			Stream:     s.key.stream,
			Kind:       "audio",
			Codec:      s.audioParams.Codec,
			SampleRate: s.audioParams.SampleRate,
			Channels:   s.audioParams.Channels,
		})
	}
}

func (r *Relay) enqueue(msg interface{}) {
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("relay: marshal control msg: %v", err)
		return
	}
	select {
	case r.ctrlCh <- data:
	default:
		log.Printf("relay: control channel full, dropping message")
	}
}

// WS liveness budget, relay side. Mirrors the server's ingest watchdog: the
// Pi → server path is exactly the kind of link that dies half-open (Wi-Fi
// drop, NAT timeout, server power loss — no RST ever arrives). Without
// deadlines, WriteMessage blocks until the kernel's TCP retransmission
// timeout (~15 min) with the select stuck inside it — ctx.Done() unobserved,
// SIGTERM hangs, and the whole site is black far beyond the backoff window.
const (
	relayPongWait     = 30 * time.Second
	relayPingInterval = 10 * time.Second
	relayWriteWait    = 10 * time.Second
)

func (r *Relay) connectAndStream(ctx context.Context) error {
	dialer := websocket.Dialer{
		TLSClientConfig: r.tlsCfg.Clone(),
	}
	headers := http.Header{}
	if r.cfg.Token != "" {
		headers.Set("Authorization", "Bearer "+r.cfg.Token)
	}

	wsURL := r.cfg.ServerURL + "/ws/ingest"
	conn, _, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil {
		return fmt.Errorf("WS dial: %w", err)
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(relayPongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(relayPongWait))
		return nil
	})

	// Drop whatever media accumulated while the WS was down: those packets
	// are seconds old (useless for live viewing), and worse, they may carry
	// indices of streams removed during the outage — indices the 5 s delayed
	// release may have already recycled to NEW streams. Without this purge,
	// stale bitstream from a torn-down session could be delivered under a
	// fresh stream's index right after the snapshot re-announce below.
drain:
	for {
		select {
		case <-r.rtpCh:
		default:
			break drain
		}
	}

	conn.SetWriteDeadline(time.Now().Add(relayWriteWait))
	hello, _ := json.Marshal(proto.HelloMsg{Type: "hello", SiteID: r.cfg.SiteID})
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}

	_, ackMsg, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("read hello_ack: %w", err)
	}
	var ack struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(ackMsg, &ack); err != nil || ack.Type != "hello_ack" {
		return fmt.Errorf("unexpected ack: %s", string(ackMsg))
	}
	log.Printf("relay: connected to server, site=%s", r.cfg.SiteID)

	// Re-announce every currently active stream — covers both the initial
	// connect and any reconnects after a transient WS drop.
	r.mu.Lock()
	snapshot := make([]*activeStream, 0, len(r.streams))
	for _, s := range r.streams {
		snapshot = append(snapshot, s)
	}
	r.mu.Unlock()
	for _, s := range snapshot {
		r.enqueueStartMessages(s)
	}

	// readPump drains the WS so gorilla's default PingHandler runs and
	// auto-responds with a pong (via WriteControl, safe alongside our
	// writes here). Without this loop, server pings are never decoded,
	// the server hits its read deadline, and the link tears down every
	// 30 s even when the relay is healthy. Also surfaces a server-side
	// close so we don't spin writes into a dead socket.
	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				readErr <- err
				return
			}
			conn.SetReadDeadline(time.Now().Add(relayPongWait))
		}
	}()

	// Our own pings drive the read deadline: the pong handler above extends
	// it on each reply, so a half-open link is detected within relayPongWait
	// instead of the kernel's TCP retransmission timeout. WriteControl is
	// safe alongside the data writes below (gorilla's documented exception).
	pingTicker := time.NewTicker(relayPingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-readErr:
			return fmt.Errorf("WS read: %w", err)
		case <-pingTicker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(relayWriteWait)); err != nil {
				return fmt.Errorf("WS ping: %w", err)
			}
		case ctrl := <-r.ctrlCh:
			conn.SetWriteDeadline(time.Now().Add(relayWriteWait))
			if err := conn.WriteMessage(websocket.TextMessage, ctrl); err != nil {
				return fmt.Errorf("WS ctrl write: %w", err)
			}
		case msg, ok := <-r.rtpCh:
			if !ok {
				return nil
			}
			buf := make([]byte, 1+len(msg.data))
			buf[0] = msg.index
			copy(buf[1:], msg.data)
			conn.SetWriteDeadline(time.Now().Add(relayWriteWait))
			if err := conn.WriteMessage(websocket.BinaryMessage, buf); err != nil {
				return fmt.Errorf("WS write: %w", err)
			}
		}
	}
}

// allowedSites parses Config.SiteID into the set of accepted site_ids.
// An empty set means "all sites".
func (r *Relay) allowedSites() map[string]struct{} {
	raw := strings.TrimSpace(r.cfg.SiteID)
	if raw == "" || raw == "*" {
		return nil
	}
	out := make(map[string]struct{})
	for _, s := range strings.Split(raw, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out[s] = struct{}{}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (r *Relay) fetchCameras() ([]*proto.Camera, error) {
	httpURL := wsToHTTP(r.cfg.ServerURL)
	allowed := r.allowedSites()

	// When exactly one site is whitelisted, push the filter down to the API
	// (cheaper response payload). For all-sites or multi-site, fetch every
	// camera and filter client-side.
	var url string
	if len(allowed) == 1 {
		var only string
		for s := range allowed {
			only = s
		}
		url = fmt.Sprintf("%s/api/cameras?site_id=%s", httpURL, only)
	} else {
		url = fmt.Sprintf("%s/api/cameras", httpURL)
	}

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: r.tlsCfg.Clone(),
		},
	}

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	if r.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.Token)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API returned %d: %s", resp.StatusCode, string(body))
	}

	var cameras []*proto.Camera
	if err := json.NewDecoder(resp.Body).Decode(&cameras); err != nil {
		return nil, err
	}

	// Apply the multi-site whitelist client-side when the server returned
	// everything (no single-site fast path).
	if len(allowed) > 1 {
		filtered := cameras[:0]
		for _, c := range cameras {
			if _, ok := allowed[c.SiteID]; ok {
				filtered = append(filtered, c)
			}
		}
		cameras = filtered
	}
	return cameras, nil
}

func wsToHTTP(wsURL string) string {
	if len(wsURL) > 3 && wsURL[:4] == "wss:" {
		return "https:" + wsURL[4:]
	}
	if len(wsURL) > 2 && wsURL[:3] == "ws:" {
		return "http:" + wsURL[3:]
	}
	return wsURL
}
