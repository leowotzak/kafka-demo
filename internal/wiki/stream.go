package wiki

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

const StreamURL = "https://stream.wikimedia.org/v2/stream/recentchange"

// Stream connects to the recent-changes stream and calls handle for every
// real (non-canary) event, until ctx is cancelled, the connection drops, or
// handle returns an error.
//
// handle gets both the decoded event and its original JSON (raw), so callers
// can forward the full event rather than only the fields Event declares.
func Stream(ctx context.Context, userAgent string, handle func(ev Event, raw []byte) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, StreamURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", userAgent) // Wikimedia rejects requests without one

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status: %s", resp.Status)
	}

	// The response never ends: it's one long Server-Sent Events stream.
	// Each event arrives as lines like:
	//
	//   event: message
	//   id: [...]
	//   data: {"meta": {...}, "title": "...", ...}
	//
	// Wikimedia puts each event's JSON on a single "data:" line, so that's
	// the only line we need.
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024) // some events are bigger than the 64 KB default
	prefix := []byte("data: ")

	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.HasPrefix(line, prefix) {
			continue
		}

		data := line[len(prefix):]
		var ev Event
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("skipping malformed event: %v", err)
			continue
		}
		if ev.IsCanary() {
			continue
		}
		// data points into the scanner's buffer, which the next Scan
		// overwrites. Copy it so handle can keep it as long as it needs.
		if err := handle(ev, bytes.Clone(data)); err != nil {
			return err
		}
	}
	return scanner.Err()
}
