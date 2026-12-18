// Command producer reads live Wikipedia edits and publishes them to Kafka.
package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	"google.golang.org/protobuf/proto"

	"github.com/leowotzak/kafka-demo/internal/wiki"
)

const topic = "wiki.edits.raw"

func main() {
	// Ctrl-C, or SIGTERM from tools like Docker, closes the stream cleanly.
	// Publish is synchronous, so a record being sent is finished first.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Wikimedia asks clients to identify themselves with a name and a way to
	// contact the maintainer. Set WIKI_USER_AGENT to override.
	userAgent := os.Getenv("WIKI_USER_AGENT")
	if userAgent == "" {
		userAgent = "kafka-demo/0.1 (https://github.com/leowotzak/kafka-demo)"
	}

	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092" // the HOST listener from docker-compose.yml
	}

	// Start from Watermill's settings (which make Publish wait for Kafka's
	// reply) and make delivery stricter.
	config := kafka.DefaultSaramaSyncPublisherConfig()
	// acks=all: Kafka confirms a write only once every in-sync replica has it.
	// The default, acks=1, confirms as soon as the partition leader has it.
	config.Producer.RequiredAcks = sarama.WaitForAll
	// Idempotent: Kafka discards a batch it has already written, so a retry
	// after a lost reply can't create a duplicate. Sarama requires acks=all and
	// one request in flight at a time, so a retried batch can't land after a
	// later one.
	config.Producer.Idempotent = true
	config.Net.MaxOpenRequests = 1
	// Compress each batch. Kafka stores it compressed, and consumers decompress.
	config.Producer.Compression = sarama.CompressionZSTD

	publisher, err := kafka.NewPublisher(
		kafka.PublisherConfig{
			Brokers:               strings.Split(brokers, ","),
			OverwriteSaramaConfig: config,
			// Key every record by its wiki (e.g. "en.wikipedia.org"). Kafka sends
			// all records with the same key to the same partition, so each wiki's
			// edits stay in order.
			Marshaler: eventTimeMarshaler{
				kafka.NewWithPartitioningMarshaler(
					func(topic string, msg *message.Message) (string, error) {
						return msg.Metadata.Get("server_name"), nil
					},
				),
			},
		},
		watermill.NewSlogLogger(slog.Default()),
	)
	if err != nil {
		log.Fatalf("create publisher: %v", err)
	}
	defer publisher.Close()

	var published atomic.Int64
	go logProgress(ctx, &published)

	err = wiki.Stream(ctx, userAgent, func(ev wiki.Event, _ []byte) error {
		if ev.ServerName == "" {
			// An empty key still hashes to a partition, so it would quietly
			// pile unrelated events together. Skip it instead.
			log.Printf("skipping event %s: no server_name", ev.Meta.ID)
			return nil
		}

		// The value is our own wiki.v1.Edit message (proto/wiki/v1/edit.proto),
		// not Wikimedia's JSON: consumers depend on a schema we control.
		payload, err := proto.Marshal(ev.Proto())
		if err != nil {
			return err
		}

		// The event's own ID becomes the message ID, so the same edit always
		// has the same ID, even if it's ever published twice.
		msg := message.NewMessage(ev.Meta.ID, payload)
		msg.Metadata.Set("content_type", wiki.ContentType)
		msg.Metadata.Set("server_name", ev.ServerName)
		msg.Metadata.Set("type", ev.Type)
		msg.Metadata.Set("event_time", ev.Meta.DT.Format(time.RFC3339Nano))

		// Publish blocks until Kafka confirms it stored the message.
		if err := publisher.Publish(topic, msg); err != nil {
			return err
		}
		published.Add(1)
		return nil
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
	log.Printf("stopped after publishing %d events", published.Load())
}

// logProgress prints how many events were published every 5 seconds.
func logProgress(ctx context.Context, published *atomic.Int64) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf("published %d events to %s", published.Load(), topic)
		}
	}
}

// eventTimeMarshaler sets each record's Kafka timestamp to when the edit
// happened (the "event_time" metadata), instead of when it was published.
// Retention, seeking by time and per-minute counts then follow edit time.
type eventTimeMarshaler struct {
	kafka.Marshaler
}

func (m eventTimeMarshaler) Marshal(topic string, msg *message.Message) (*sarama.ProducerMessage, error) {
	record, err := m.Marshaler.Marshal(topic, msg)
	if err != nil {
		return nil, err
	}
	if t, err := time.Parse(time.RFC3339Nano, msg.Metadata.Get("event_time")); err == nil {
		record.Timestamp = t
	}
	return record, nil
}
