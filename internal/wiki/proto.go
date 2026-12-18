package wiki

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	wikiv1 "github.com/leowotzak/kafka-demo/gen/wiki/v1"
)

// ContentType is the content_type header of records whose value is a
// wiki.v1.Edit. Records written before the switch to Protobuf have no
// content_type header and hold Wikimedia's original JSON.
const ContentType = "application/x-protobuf; message=wiki.v1.Edit"

// Proto converts the event into the Edit message published to Kafka. This is
// the one place that knows how Wikimedia's fields map onto ours.
func (e Event) Proto() *wikiv1.Edit {
	edit := &wikiv1.Edit{
		EventId:  e.Meta.ID,
		Wiki:     e.ServerName,
		Type:     e.Type,
		Title:    e.Title,
		User:     e.User,
		Bot:      e.Bot,
		EditedAt: timestamppb.New(e.Meta.DT),
	}
	if e.Length.New != nil {
		change := *e.Length.New
		if e.Length.Old != nil { // absent for a new page, which starts at 0
			change -= *e.Length.Old
		}
		edit.LengthChange = &change
	}
	return edit
}
