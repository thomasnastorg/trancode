package server

import (
	"encoding/json"
	"log"
	"net/http"
	"os"

	"github.com/gorilla/websocket"
)

type Server struct {
	store     *Store
	registry  *Registry
	token     string
	outputDir string
	tlsCert   string
	tlsKey    string
	addr      string
}

type Config struct {
	Addr      string
	Token     string
	OutputDir string
	TLSCert   string
	TLSKey    string
}

func New(cfg Config) *Server {
	return &Server{
		store:     NewStore(),
		registry:  NewRegistry(),
		token:     cfg.Token,
		outputDir: cfg.OutputDir,
		tlsCert:   cfg.TLSCert,
		tlsKey:    cfg.TLSKey,
		addr:      cfg.Addr,
	}
}

func (s *Server) Start() error {
	if err := os.MkdirAll(s.outputDir, 0755); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/cameras/", s.authMiddleware(s.routeCameras))
	mux.HandleFunc("/api/cameras", s.authMiddleware(s.routeCameras))
	mux.HandleFunc("/ws/ingest", s.handleIngest)
	mux.HandleFunc("/ws/watch/", s.handleWatch)
	mux.HandleFunc("/ws/echo", s.handleEcho)

	log.Printf("server starting on %s", s.addr)

	if s.tlsCert != "" && s.tlsKey != "" {
		return http.ListenAndServeTLS(s.addr, s.tlsCert, s.tlsKey, mux)
	}
	return http.ListenAndServe(s.addr, mux)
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
