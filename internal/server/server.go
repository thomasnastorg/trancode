package server

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

type Server struct {
	store     *Store
	tracks    *TrackRegistry
	token     string
	outputDir string
	tlsCert   string
	tlsKey    string
	addr      string

	// WebRTC ICE configuration. When the server runs in a container or
	// behind NAT, these must be set so pion advertises the host-routable IP
	// and binds a single, predictable UDP port shared by all PeerConnections
	// (ICE-UDP mux).
	webRTCPublicIPs []string
	webRTCUDPPort   uint16
	webRTCUDPMux    ice.UDPMux

	transcodeHeight  int
	transcodeBitrate int
	transcodeFPS     int

	enableTestPages bool
}

type Config struct {
	Addr      string
	Token     string
	OutputDir string
	TLSCert   string
	TLSKey    string

	// WebRTCPublicIPs, when non-empty, are advertised as 1:1 NAT host
	// candidates so peers can reach the server even when its actual
	// interface addresses are unroutable (Docker bridge, etc.).
	WebRTCPublicIPs []string

	// WebRTCUDPPort is the single UDP port all PeerConnections share for
	// media (ICE-UDP mux). The container's host must forward this port so
	// peers can reach it.
	WebRTCUDPPort uint16

	// Transcoder output settings for H.265 streams. Zero values fall back to
	// the transcoder package defaults (540p, 1500kbps, 20fps).
	TranscodeHeight     int
	TranscodeBitrateKps int
	TranscodeFPS        int

	// StorePath is the JSON file used to persist the camera registry across
	// restarts. Empty disables persistence (cameras live only in memory).
	StorePath string

	// EnableTestPages serves the unauthenticated /test/ pages and /ws/echo
	// debug endpoint. Dev only — never enable in production: the test pages
	// embed admin actions and historically shipped a hard-coded token.
	EnableTestPages bool
}

func New(cfg Config) (*Server, error) {
	store, err := NewStoreFromFile(cfg.StorePath)
	if err != nil {
		return nil, fmt.Errorf("init camera store: %w", err)
	}
	s := &Server{
		store:            store,
		tracks:           NewTrackRegistry(),
		token:            cfg.Token,
		outputDir:        cfg.OutputDir,
		tlsCert:          cfg.TLSCert,
		tlsKey:           cfg.TLSKey,
		addr:             cfg.Addr,
		webRTCPublicIPs:  cfg.WebRTCPublicIPs,
		webRTCUDPPort:    cfg.WebRTCUDPPort,
		transcodeHeight:  cfg.TranscodeHeight,
		transcodeBitrate: cfg.TranscodeBitrateKps,
		transcodeFPS:     cfg.TranscodeFPS,
		enableTestPages:  cfg.EnableTestPages,
	}
	if cfg.WebRTCUDPPort > 0 {
		ln, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: int(cfg.WebRTCUDPPort)})
		if err != nil {
			return nil, fmt.Errorf("listen WebRTC UDP mux on :%d: %w", cfg.WebRTCUDPPort, err)
		}
		s.webRTCUDPMux = webrtc.NewICEUDPMux(nil, ln)
		log.Printf("server: WebRTC UDP mux listening on :%d", cfg.WebRTCUDPPort)
	}
	return s, nil
}

func (s *Server) Start() error {
	if s.outputDir != "" {
		if err := os.MkdirAll(s.outputDir, 0755); err != nil {
			return err
		}
		log.Printf("server: archiving raw streams to %s", s.outputDir)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/api/cameras/", s.authMiddleware(s.routeCameras))
	mux.HandleFunc("/api/cameras", s.authMiddleware(s.routeCameras))
	mux.HandleFunc("/api/webrtc/", s.handleWebRTCOffer)
	mux.HandleFunc("/api/openapi.yaml", s.handleOpenAPISpec)
	mux.HandleFunc("/ws/ingest", s.handleIngest)
	if s.enableTestPages {
		log.Printf("server: WARNING — unauthenticated /test/ pages and /ws/echo enabled (dev only)")
		mux.HandleFunc("/ws/echo", s.handleEcho)
		mux.Handle("/test/", http.StripPrefix("/test/", http.FileServer(http.Dir("test"))))
	}

	log.Printf("server starting on %s", s.addr)

	// Header/idle timeouts bound slowloris-style half-open connections.
	// Read/Write stay 0: signaling requests legitimately hold the connection
	// for several seconds (non-trickle ICE gathering) and WS connections are
	// hijacked out of these timeouts anyway.
	httpSrv := &http.Server{
		Addr:              s.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	if s.tlsCert != "" && s.tlsKey != "" {
		return httpSrv.ListenAndServeTLS(s.tlsCert, s.tlsKey)
	}
	return httpSrv.ListenAndServe()
}

// handleHealth is the liveness probe used by the Docker healthcheck and the
// deploy script. Unauthenticated by design; leaks nothing.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// handleOpenAPISpec serves the OpenAPI specification YAML. Intentionally
// unauthenticated — the schema describes how to authenticate but doesn't
// leak any data on its own.
func (s *Server) handleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeFile(w, r, "api/openapi.yaml")
}

func (s *Server) handleEcho(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("echo: upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if msgType == websocket.TextMessage {
			var ctrl struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(msg, &ctrl) == nil && ctrl.Type == "stop" {
				return
			}
		}
		if err := conn.WriteMessage(msgType, msg); err != nil {
			return
		}
	}
}
