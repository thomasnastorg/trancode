package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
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

// validateRTSPURL restricts camera URLs to actual RTSP targets. The relay
// (on the Pi) dials whatever lands in the store: without this check an API
// caller could point it at arbitrary internal hosts/ports (SSRF pivot from
// the Pi's network position) or at non-RTSP schemes.
func validateRTSPURL(field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid URL", field)
	}
	if u.Scheme != "rtsp" && u.Scheme != "rtsps" {
		return fmt.Errorf("%s: scheme must be rtsp:// or rtsps://", field)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("%s: missing host", field)
	}
	return nil
}

func (s *Server) handleCreateCamera(w http.ResponseWriter, r *http.Request) {
	var cam proto.Camera
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&cam); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if cam.ID == "" || cam.SiteID == "" || cam.MainURL == "" || cam.SubURL == "" {
		http.Error(w, "id, site_id, main_url, and sub_url are required", http.StatusBadRequest)
		return
	}
	// IDs flow into archive file paths and WebRTC track IDs — keep them to a
	// safe charset (no path separators, no leading dot).
	if !safeIDRe.MatchString(cam.ID) || !safeIDRe.MatchString(cam.SiteID) {
		http.Error(w, "id and site_id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}", http.StatusBadRequest)
		return
	}
	if err := validateRTSPURL("main_url", cam.MainURL); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := validateRTSPURL("sub_url", cam.SubURL); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if cam.Type == "" {
		cam.Type = proto.CameraTypeCamera
	}
	if cam.Type != proto.CameraTypeCamera && cam.Type != proto.CameraTypeIntercom {
		http.Error(w, "type must be 'camera' or 'intercom'", http.StatusBadRequest)
		return
	}
	// Upsert by ID: the backend's syncTrancodeCameras re-POSTs every 5 min,
	// and its self-heal also re-POSTs on a 404. A non-upsert Add would 409
	// forever after any URL change (password rotation, IP change), leaving
	// the relay retrying RTSP with stale credentials with no way to recover
	// short of an explicit DELETE.
	replaced := s.store.Upsert(&cam)
	status := http.StatusCreated
	if replaced {
		status = http.StatusOK
	}
	writeJSON(w, status, cam)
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
