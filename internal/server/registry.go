package server

import (
	"log"
	"sync"
)

type StreamKey struct {
	CameraID string
	Stream   string
}

type StreamInfo struct {
	Key   StreamKey
	Codec string
	SPS   []byte
	PPS   []byte
	VPS   []byte
}

type Subscriber struct {
	Ch   chan []byte
	Done chan struct{}
}

type Registry struct {
	mu          sync.RWMutex
	streams     map[StreamKey]*StreamInfo
	subscribers map[StreamKey][]*Subscriber
}

func NewRegistry() *Registry {
	return &Registry{
		streams:     make(map[StreamKey]*StreamInfo),
		subscribers: make(map[StreamKey][]*Subscriber),
	}
}

func (r *Registry) Register(info *StreamInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.streams[info.Key] = info
	log.Printf("registry: stream registered %s/%s codec=%s", info.Key.CameraID, info.Key.Stream, info.Codec)
}

func (r *Registry) Unregister(key StreamKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.streams, key)
	for _, sub := range r.subscribers[key] {
		close(sub.Done)
	}
	delete(r.subscribers, key)
	log.Printf("registry: stream unregistered %s/%s", key.CameraID, key.Stream)
}

func (r *Registry) GetStreamInfo(key StreamKey) *StreamInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.streams[key]
}

func (r *Registry) Subscribe(key StreamKey) *Subscriber {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub := &Subscriber{
		Ch:   make(chan []byte, 128),
		Done: make(chan struct{}),
	}
	r.subscribers[key] = append(r.subscribers[key], sub)
	log.Printf("registry: subscriber added for %s/%s (total=%d)", key.CameraID, key.Stream, len(r.subscribers[key]))
	return sub
}

func (r *Registry) Unsubscribe(key StreamKey, sub *Subscriber) {
	r.mu.Lock()
	defer r.mu.Unlock()
	subs := r.subscribers[key]
	for i, s := range subs {
		if s == sub {
			r.subscribers[key] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
	log.Printf("registry: subscriber removed for %s/%s (total=%d)", key.CameraID, key.Stream, len(r.subscribers[key]))
}

func (r *Registry) Publish(key StreamKey, rtpData []byte) {
	r.mu.RLock()
	subs := r.subscribers[key]
	r.mu.RUnlock()

	for _, sub := range subs {
		dataCopy := make([]byte, len(rtpData))
		copy(dataCopy, rtpData)
		select {
		case sub.Ch <- dataCopy:
		default:
		}
	}
}
