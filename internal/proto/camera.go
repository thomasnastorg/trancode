package proto

type Camera struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	SiteID  string `json:"site_id"`
	MainURL string `json:"main_url"`
	SubURL  string `json:"sub_url"`
}
