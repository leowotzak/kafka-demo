// Command consumer reads Wikipedia edits from Kafka as part of a consumer
// group. Run several at once and Kafka splits the partitions between them.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"

	"github.com/leowotzak/kafka-demo/internal/wiki"
)

const topic = "wiki.edits.raw"

func main() {
	group := flag.String("group", "wiki-printer", "consumer group to join")
	delay := flag.Duration("delay", 0, "pretend each edit takes this long to process")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}

	// A group with no committed offsets starts at the oldest record. The
	// default is the newest, which would skip everything already in the topic.
	config := kafka.DefaultSaramaSubscriberConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	subscriber, err := kafka.NewSubscriber(
		kafka.SubscriberConfig{
			Brokers:               strings.Split(brokers, ","),
			Unmarshaler:           kafka.DefaultMarshaler{},
			ConsumerGroup:         *group,
			OverwriteSaramaConfig: config,
		},
		watermill.NewSlogLogger(slog.Default()),
	)
	if err != nil {
		log.Fatalf("create subscriber: %v", err)
	}
	defer subscriber.Close()

	// The channel closes when ctx is cancelled, which ends the loop below.
	messages, err := subscriber.Subscribe(ctx, topic)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	processed := map[int32]int{} // records handled, by partition
	for msg := range messages {
		partition, _ := kafka.MessagePartitionFromCtx(msg.Context())
		offset, _ := kafka.MessagePartitionOffsetFromCtx(msg.Context())

		var ev wiki.Event
		if err := json.Unmarshal(msg.Payload, &ev); err != nil {
			// Retrying can't fix bad JSON, so log it and move on.
			log.Printf("skipping malformed record at partition %d, offset %d: %v", partition, offset, err)
			msg.Ack()
			continue
		}

		time.Sleep(*delay)
		fmt.Printf("p%d @%-6d %-22s %s (%s)\n", partition, offset, ev.ServerName, ev.Title, ev.User)

		// Ack only after the work is done. If we crash before this line, Kafka
		// delivers the record again, so it's handled at least once.
		msg.Ack()
		processed[partition]++
	}
	log.Printf("stopped; records processed by partition: %v", processed)
}
