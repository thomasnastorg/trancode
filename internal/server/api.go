package server

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/itproject-dev/trancode/internal/proto"
)

func (s *Server) handleListCameras(w http.ResponseWriter, r *http.Request) {
	siteID := r.URL.Query().Get("site_id")
	var cams []*proto.Camera
	if siteID != "" {
		cams = s.store.ListBySite(siteID)
	} else {
		cams = s.store.List()
	}
	if cams == nil {
		cams = []*proto.Camera{}
	}
	writeJSON(w, http.StatusOK, cams)
}

func (s *Server) handleCreateCamera(w http.ResponseWriter, r *http.Request) {
	var cam proto.Camera
	if err := json.NewDecoder(r.Body).Decode(&cam); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if cam.ID == "" || cam.SiteID == "" || cam.MainURL == "" || cam.SubURL == "" {
		http.Error(w, "id, site_id, main_url, and sub_url are required", http.StatusBadRequest)
		return
	}
	if cam.Type == "" {
		cam.Type = proto.CameraTypeCamera
	}
	if cam.Type != proto.CameraTypeCamera && cam.Type != proto.CameraTypeIntercom {
		http.Error(w, "type must be 'camera' or 'intercom'", http.StatusBadRequest)
		return
	}
	if err := s.store.Add(&cam); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusCreated, cam)
}

func (s *Server) handleGetCamera(w http.ResponseWriter, id string) {
	cam, ok := s.store.Get(id)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, cam)
}

func (s *Server) handleDeleteCamera(w http.ResponseWriter, id string) {
	if !s.store.Delete(id) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) routeCameras(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/cameras")
	path = strings.TrimPrefix(path, "/")

	if path == "" {
		switch r.Method {
		case http.MethodGet:
			s.handleListCameras(w, r)
		case http.MethodPost:
			s.handleCreateCamera(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGetCamera(w, path)
	case http.MethodDelete:
		s.handleDeleteCamera(w, path)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
