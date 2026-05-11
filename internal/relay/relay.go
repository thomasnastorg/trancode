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
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itproject-dev/trancode/internal/proto"
)

type Config struct {
	ServerURL     string
	SiteID        string
	Token         string
	// ServerCAFile is the path to a PEM file containing the trusted server
	// certificate (self-signed) or its issuing CA. When set, the relay only
	// trusts that cert and InsecureSkipVerify is forced to false.
	ServerCAFile string
	// TLSSkipVerify disables certificate verification entirely. Only honored
	// when ServerCAFile is empty.
	TLSSkipVerify bool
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

type activeStream struct {
	reader      *StreamReader
	videoIdx    uint8
	videoParams *CodecParams
	audioIdx    uint8
	audioParams *CodecParams // nil if no audio
}

type Relay struct {
	cfg     Config
	tlsCfg  *tls.Config
	rtpCh   chan rtpMsg
	readers []*StreamReader
	streams []activeStream
	mu      sync.Mutex
}

func New(cfg Config) *Relay {
	return &Relay{
		cfg:   cfg,
		rtpCh: make(chan rtpMsg, 1024),
	}
}

func (r *Relay) Run(ctx context.Context) error {
	tlsCfg, err := r.cfg.tlsConfig()
	if err != nil {
		return err
	}
	r.tlsCfg = tlsCfg

	cameras, err := r.fetchCameras()
	if err != nil {
		return fmt.Errorf("fetch cameras: %w", err)
	}
	if len(cameras) == 0 {
		return fmt.Errorf("no cameras found for site %s", r.cfg.SiteID)
	}
	log.Printf("relay: fetched %d cameras for site %s", len(cameras), r.cfg.SiteID)

	idx := uint8(0)
	for _, cam := range cameras {
		for _, st := range []struct {
			stream  string
			rtspURL string
		}{
			{"main", cam.MainURL},
			{"sub", cam.SubURL},
		} {
			if st.rtspURL == "" {
				continue
			}
			videoIdx := idx
			audioIdx := idx + 1
			sr := NewStreamReader(cam.ID, st.stream, st.rtspURL, videoIdx, audioIdx, r.rtpCh)
			vCP, aCP, err := sr.Start()
			if err != nil {
				log.Printf("relay: failed to start %s/%s: %v", cam.ID, st.stream, err)
				continue
			}
			r.mu.Lock()
			r.readers = append(r.readers, sr)
			r.streams = append(r.streams, activeStream{
				reader:      sr,
				videoIdx:    videoIdx,
				videoParams: vCP,
				audioIdx:    audioIdx,
				audioParams: aCP,
			})
			r.mu.Unlock()
			idx += 2
		}
	}

	if len(r.streams) == 0 {
		return fmt.Errorf("no streams could be started")
	}

	go func() {
		<-ctx.Done()
		r.mu.Lock()
		for _, sr := range r.readers {
			sr.Stop()
		}
		r.mu.Unlock()
	}()

	attempt := 0
	for {
		err := r.connectAndStream(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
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

	hello, _ := json.Marshal(proto.HelloMsg{Type: "hello", SiteID: r.cfg.SiteID})
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}

	_, ackMsg, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("read hello_ack: %w", err)
	}
	var ack struct{ Type string `json:"type"` }
	if err := json.Unmarshal(ackMsg, &ack); err != nil || ack.Type != "hello_ack" {
		return fmt.Errorf("unexpected ack: %s", string(ackMsg))
	}
	log.Printf("relay: connected to server, site=%s", r.cfg.SiteID)

	r.mu.Lock()
	streams := make([]activeStream, len(r.streams))
	copy(streams, r.streams)
	r.mu.Unlock()

	for _, s := range streams {
		// Announce the video track.
		vMsg := proto.StreamStartMsg{
			Type:     "stream_start",
			Index:    s.videoIdx,
			CameraID: s.reader.cameraID,
			Stream:   s.reader.stream,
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
		data, _ := json.Marshal(vMsg)
		if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
			return fmt.Errorf("send stream_start (video): %w", err)
		}

		// And the audio track, when the camera exposes one.
		if s.audioParams != nil {
			aMsg := proto.StreamStartMsg{
				Type:       "stream_start",
				Index:      s.audioIdx,
				CameraID:   s.reader.cameraID,
				Stream:     s.reader.stream,
				Kind:       "audio",
				Codec:      s.audioParams.Codec,
				SampleRate: s.audioParams.SampleRate,
				Channels:   s.audioParams.Channels,
			}
			data, _ := json.Marshal(aMsg)
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return fmt.Errorf("send stream_start (audio): %w", err)
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-r.rtpCh:
			if !ok {
				return nil
			}
			buf := make([]byte, 1+len(msg.data))
			buf[0] = msg.index
			copy(buf[1:], msg.data)
			if err := conn.WriteMessage(websocket.BinaryMessage, buf); err != nil {
				return fmt.Errorf("WS write: %w", err)
			}
		}
	}
}

func (r *Relay) fetchCameras() ([]*proto.Camera, error) {
	httpURL := wsToHTTP(r.cfg.ServerURL)
	url := fmt.Sprintf("%s/api/cameras?site_id=%s", httpURL, r.cfg.SiteID)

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
