package server

import (
	"encoding/base64"
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/itproject-dev/trancode/internal/proto"
)

func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/ws/watch/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "path must be /ws/watch/{camera_id}/{stream}", http.StatusBadRequest)
		return
	}
	cameraID, stream := parts[0], parts[1]

	key := StreamKey{CameraID: cameraID, Stream: stream}
	info := s.registry.GetStreamInfo(key)
	if info == nil {
		http.Error(w, "stream not active", http.StatusNotFound)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("watch: upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	infoMsg := proto.StreamInfoMsg{
		Type:     "stream_info",
		CameraID: cameraID,
		Stream:   stream,
		Codec:    info.Codec,
	}
	if len(info.SPS) > 0 {
		infoMsg.SPS = base64.StdEncoding.EncodeToString(info.SPS)
	}
	if len(info.PPS) > 0 {
		infoMsg.PPS = base64.StdEncoding.EncodeToString(info.PPS)
	}
	if len(info.VPS) > 0 {
		infoMsg.VPS = base64.StdEncoding.EncodeToString(info.VPS)
	}

	infoJSON, _ := json.Marshal(infoMsg)
	if err := conn.WriteMessage(websocket.TextMessage, infoJSON); err != nil {
		log.Printf("watch: failed to send stream_info: %v", err)
		return
	}

	sub := s.registry.Subscribe(key)
	defer s.registry.Unsubscribe(key, sub)

	log.Printf("watch: consumer connected to %s/%s", cameraID, stream)
	defer log.Printf("watch: consumer disconnected from %s/%s", cameraID, stream)

	for {
		select {
		case data, ok := <-sub.Ch:
			if !ok {
				return
			}
			if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
				return
			}
		case <-sub.Done:
			return
		}
	}
}
