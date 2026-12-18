// Package wiki reads Wikimedia's live recent-changes stream.
package wiki

import "time"

// Event is the part of a recent-change event this project uses.
// The full schema has many more fields: https://stream.wikimedia.org/?doc
type Event struct {
	Meta       Meta   `json:"meta"`
	Type       string `json:"type"` // edit, new, log or categorize
	Title      string `json:"title"`
	User       string `json:"user"`
	Bot        bool   `json:"bot"`
	ServerName string `json:"server_name"` // e.g. en.wikipedia.org
	Length     Length `json:"length"`      // page size before and after; absent for log events
}

// Length is a page's size in bytes before and after the change. Old is absent
// for a new page, and both are absent for changes like log events.
type Length struct {
	Old *int64 `json:"old"`
	New *int64 `json:"new"`
}

type Meta struct {
	ID     string    `json:"id"`     // unique ID of this event
	DT     time.Time `json:"dt"`     // when the change happened
	Domain string    `json:"domain"` // "canary" for Wikimedia's monitoring events
}

// IsCanary reports whether this is a test event Wikimedia sends to monitor
// the stream, rather than a real change.
func (e Event) IsCanary() bool {
	return e.Meta.Domain == "canary"
}
