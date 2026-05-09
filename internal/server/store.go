package server

import (
	"fmt"
	"sync"

	"github.com/itproject-dev/trancode/internal/proto"
)

type Store struct {
	mu      sync.RWMutex
	cameras map[string]*proto.Camera
}

func NewStore() *Store {
	return &Store{cameras: make(map[string]*proto.Camera)}
}

func (s *Store) Add(cam *proto.Camera) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.cameras[cam.ID]; exists {
		return fmt.Errorf("camera %s already exists", cam.ID)
	}
	s.cameras[cam.ID] = cam
	return nil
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
	return true
}
