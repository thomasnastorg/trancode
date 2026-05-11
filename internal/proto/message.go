package proto

type HelloMsg struct {
	Type   string `json:"type"`
	SiteID string `json:"site_id"`
}

type HelloAckMsg struct {
	Type string `json:"type"`
}

type StreamStartMsg struct {
	Type     string `json:"type"`
	Index    uint8  `json:"index"`
	CameraID string `json:"camera_id"`
	// Stream is the logical stream name from the camera ("main" or "sub").
	// For audio-tied-to-a-video-stream, Kind disambiguates.
	Stream string `json:"stream"`
	// Kind is "video" (default, also used when unset) or "audio".
	Kind  string `json:"kind,omitempty"`
	Codec string `json:"codec"`
	SPS   string `json:"sps,omitempty"`
	PPS   string `json:"pps,omitempty"`
	VPS   string `json:"vps,omitempty"`
	// Audio-only metadata.
	SampleRate int `json:"sample_rate,omitempty"`
	Channels   int `json:"channels,omitempty"`
}

type StreamStopMsg struct {
	Type     string `json:"type"`
	Index    uint8  `json:"index"`
	CameraID string `json:"camera_id"`
}

type StreamInfoMsg struct {
	Type     string `json:"type"`
	CameraID string `json:"camera_id"`
	Stream   string `json:"stream"`
	Codec    string `json:"codec"`
	SPS      string `json:"sps,omitempty"`
	PPS      string `json:"pps,omitempty"`
	VPS      string `json:"vps,omitempty"`
}
