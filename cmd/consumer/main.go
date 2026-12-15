// Command consumer reads Wikipedia edits from Kafka as part of a consumer
// group. Run several at once and Kafka splits the partitions between them.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"

	"github.com/leowotzak/kafka-demo/internal/wiki"
)

const (
	topic    = "wiki.edits.raw"
	dlqTopic = "wiki.edits.dlq"
)

func main() {
	group := flag.String("group", "wiki-printer", "consumer group to join")
	delay := flag.Duration("delay", 0, "pretend each edit takes this long to process")
	failRate := flag.Float64("fail", 0, "chance (0 to 1) that an attempt to process an edit fails")
	flag.Parse()

	// Ctrl-C, or SIGTERM from tools like Docker, starts a clean shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := watermill.NewSlogLogger(slog.Default())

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
		logger,
	)
	if err != nil {
		log.Fatalf("create subscriber: %v", err)
	}
	defer subscriber.Close()

	// Publishes records that can never be processed to the dead-letter topic,
	// with the same key as the original record.
	dlqPublisher, err := kafka.NewPublisher(
		kafka.PublisherConfig{
			Brokers: strings.Split(brokers, ","),
			Marshaler: kafka.NewWithPartitioningMarshaler(
				func(topic string, msg *message.Message) (string, error) {
					key, _ := kafka.MessageKeyFromCtx(msg.Context())
					return string(key), nil
				},
			),
		},
		logger,
	)
	if err != nil {
		log.Fatalf("create dead-letter publisher: %v", err)
	}
	defer dlqPublisher.Close()

	// Only permanent errors go to the dead-letter topic. Anything else might
	// work later (a database might be down), so it's retried and the partition
	// waits rather than sending every record to the dead-letter topic.
	deadLetter, err := middleware.PoisonQueueWithFilter(dlqPublisher, dlqTopic, isPermanent)
	if err != nil {
		log.Fatalf("create dead-letter middleware: %v", err)
	}

	router, err := message.NewRouter(message.RouterConfig{}, logger)
	if err != nil {
		log.Fatalf("create router: %v", err)
	}

	// The first middleware is the outermost:
	//   deadLetter( Retry( Recoverer( handler ) ) )
	// Recoverer turns a panic into an error, so Retry sees panics too. The
	// dead-letter middleware only sees an error once Retry has finished with it.
	router.AddMiddleware(
		deadLetter,
		middleware.Retry{
			MaxRetries:      3,
			InitialInterval: 100 * time.Millisecond, // then 200ms, then 400ms
			Multiplier:      2,
			MaxInterval:     time.Second,
			// Retrying can't fix a permanent error.
			ShouldRetry: func(params middleware.RetryParams) bool {
				return !isPermanent(params.Err)
			},
			Logger: logger,
		}.Middleware,
		middleware.Recoverer,
	)

	var processed atomic.Int64

	// The router acks the record when the handler returns nil or the record was
	// dead-lettered, and nacks it when any other error is left over.
	router.AddConsumerHandler("print-edits", topic, subscriber, func(msg *message.Message) error {
		if err := simulateWork(msg, *delay, *failRate); err != nil {
			return err
		}
		if err := printEdit(msg); err != nil {
			return err
		}
		processed.Add(1)
		return nil
	})

	// Run blocks until ctx is cancelled, then waits for running handlers.
	if err := router.Run(ctx); err != nil {
		log.Fatalf("run router: %v", err)
	}
	log.Printf("stopped after processing %d records", processed.Load())
}

// printEdit is the consumer's actual work.
func printEdit(msg *message.Message) error {
	partition, _ := kafka.MessagePartitionFromCtx(msg.Context())
	offset, _ := kafka.MessagePartitionOffsetFromCtx(msg.Context())

	var ev wiki.Event
	if err := json.Unmarshal(msg.Payload, &ev); err != nil {
		return permanent(msg, fmt.Errorf("malformed JSON: %w", err))
	}
	if ev.ServerName == "" {
		return permanent(msg, errors.New("missing server_name"))
	}
	fmt.Printf("p%d @%-6d %-22s %s (%s)\n", partition, offset, ev.ServerName, ev.Title, ev.User)
	return nil
}

// simulateWork stands in for slow, unreliable work such as a database write.
// It stops early on shutdown, leaving the record unacked so that it's
// delivered again later.
func simulateWork(msg *message.Message, delay time.Duration, failRate float64) error {
	select {
	case <-msg.Context().Done():
		return msg.Context().Err()
	case <-time.After(delay):
	}
	if rand.Float64() < failRate {
		partition, _ := kafka.MessagePartitionFromCtx(msg.Context())
		offset, _ := kafka.MessagePartitionOffsetFromCtx(msg.Context())
		return fmt.Errorf("simulated failure at p%d @%d", partition, offset)
	}
	return nil
}

// permanentError marks an error that retrying can never fix, such as a
// malformed record. Only these go to the dead-letter topic.
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// permanent marks err as permanent and records where msg came from, so the
// copy in the dead-letter topic can be traced back to the original.
func permanent(msg *message.Message, err error) error {
	partition, _ := kafka.MessagePartitionFromCtx(msg.Context())
	offset, _ := kafka.MessagePartitionOffsetFromCtx(msg.Context())
	msg.Metadata.Set("source_partition", strconv.Itoa(int(partition)))
	msg.Metadata.Set("source_offset", strconv.FormatInt(offset, 10))
	return permanentError{err}
}

func isPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
