package proto

const (
	CameraTypeCamera   = "camera"
	CameraTypeIntercom = "intercom"
)

type Camera struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	SiteID  string `json:"site_id"`
	Type    string `json:"type,omitempty"`
	MainURL string `json:"main_url"`
	SubURL  string `json:"sub_url"`
}
