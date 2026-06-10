package server

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/itproject-dev/trancode/internal/proto"
)

// Store keeps the registered cameras. When path is non-empty, mutations are
// persisted to that JSON file so registrations survive a container restart.
// Without persistence the relay would re-poll an empty /api/cameras list after
// every restart and tear down its streams.
type Store struct {
	mu      sync.RWMutex
	cameras map[string]*proto.Camera
	path    string
}

func NewStore() *Store {
	return &Store{cameras: make(map[string]*proto.Camera)}
}

// NewStoreFromFile returns a Store that loads its initial contents from path
// (if it exists) and writes every mutation back to it atomically. An empty or
// missing file is not an error; the store starts empty in that case.
func NewStoreFromFile(path string) (*Store, error) {
	s := &Store{cameras: make(map[string]*proto.Camera), path: path}
	if path == "" {
		return s, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, fmt.Errorf("create store dir: %w", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(data) == 0 {
		return s, nil
	}
	var cams []*proto.Camera
	if err := json.Unmarshal(data, &cams); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	for _, c := range cams {
		if c == nil || c.ID == "" {
			continue
		}
		s.cameras[c.ID] = c
	}
	log.Printf("store: loaded %d cameras from %s", len(s.cameras), path)
	return s, nil
}

// flushLocked writes the current camera map to disk. Caller must hold s.mu.
// Writes go to a temp file in the same dir, then rename, so a crash mid-write
// can't leave a half-written JSON that fails to parse on next boot.
func (s *Store) flushLocked() {
	if s.path == "" {
		return
	}
	cams := make([]*proto.Camera, 0, len(s.cameras))
	for _, c := range s.cameras {
		cams = append(cams, c)
	}
	sort.Slice(cams, func(i, j int) bool { return cams[i].ID < cams[j].ID })
	data, err := json.MarshalIndent(cams, "", "  ")
	if err != nil {
		log.Printf("store: marshal: %v", err)
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".cameras-*.json.tmp")
	if err != nil {
		log.Printf("store: create temp: %v", err)
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		log.Printf("store: write temp: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		log.Printf("store: close temp: %v", err)
		return
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		os.Remove(tmpName)
		log.Printf("store: rename %s: %v", s.path, err)
	}
}

func (s *Store) Add(cam *proto.Camera) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.cameras[cam.ID]; exists {
		return fmt.Errorf("camera %s already exists", cam.ID)
	}
	s.cameras[cam.ID] = cam
	s.flushLocked()
	return nil
}

// Upsert inserts or replaces the camera by ID. Returns true if an existing
// entry was replaced. Used by POST /api/cameras so a backend resync can fix
// stale URLs (e.g. password rotation, IP change) without an explicit DELETE.
// Without this, a non-upsert POST would return 409 forever and the relay
// would keep retrying RTSP with the original (broken) credentials.
func (s *Store) Upsert(cam *proto.Camera) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, existed := s.cameras[cam.ID]
	if existed && *old == *cam {
		// The backend re-POSTs every camera every 5 min; skip the disk
		// rewrite (held under s.mu, blocking all reads) when nothing changed.
		return true
	}
	s.cameras[cam.ID] = cam
	s.flushLocked()
	return existed
}

func (s *Store) Get(id string) (*proto.Camera, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cam, ok := s.cameras[id]
	return cam, ok
}

func (s *Store) List() []*proto.Camera {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*proto.Camera, 0, len(s.cameras))
	for _, cam := range s.cameras {
		result = append(result, cam)
	}
	return result
}

func (s *Store) ListBySite(siteID string) []*proto.Camera {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var result []*proto.Camera
	for _, cam := range s.cameras {
		if cam.SiteID == siteID {
			result = append(result, cam)
		}
	}
	return result
}

func (s *Store) Delete(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.cameras[id]; !exists {
		return false
	}
	delete(s.cameras, id)
	s.flushLocked()
	return true
}
