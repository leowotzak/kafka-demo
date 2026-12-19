package wiki

import (
	"encoding/json"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	wikiv1 "github.com/leowotzak/kafka-demo/gen/wiki/v1"
)

// DecodeEdit parses the value of a wiki.edits.raw record, given its
// content_type header (empty if it has none). An error means the record
// itself is bad, so decoding it again can never succeed.
func DecodeEdit(contentType string, value []byte) (*wikiv1.Edit, error) {
	var edit *wikiv1.Edit
	switch contentType {
	case ContentType:
		edit = &wikiv1.Edit{}
		if err := proto.Unmarshal(value, edit); err != nil {
			return nil, fmt.Errorf("malformed Protobuf: %w", err)
		}
	case "":
		// Written before the switch to Protobuf: Wikimedia's original JSON.
		var ev Event
		if err := json.Unmarshal(value, &ev); err != nil {
			return nil, fmt.Errorf("malformed JSON: %w", err)
		}
		edit = ev.Proto()
	default:
		return nil, fmt.Errorf("unknown content_type %q", contentType)
	}

	// Protobuf has no required fields: a missing field just reads as its zero
	// value, so check the ones consumers can't do without.
	switch {
	case edit.GetWiki() == "":
		return nil, errors.New("missing wiki")
	case edit.GetEventId() == "":
		return nil, errors.New("missing event ID")
	case edit.GetEditedAt() == nil || edit.GetEditedAt().AsTime().IsZero():
		return nil, errors.New("missing edit time")
	}
	return edit, nil
}
