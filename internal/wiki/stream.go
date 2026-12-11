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
// real (non-canary) event, until ctx is cancelled or the connection drops.
func Stream(ctx context.Context, userAgent string, handle func(Event)) error {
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

		var ev Event
		if err := json.Unmarshal(line[len(prefix):], &ev); err != nil {
			log.Printf("skipping malformed event: %v", err)
			continue
		}
		if ev.IsCanary() {
			continue
		}
		handle(ev)
	}
	return scanner.Err()
}
