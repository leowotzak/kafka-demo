// Command consumer reads Wikipedia edits from Kafka as part of a consumer
// group and stores them in Postgres. Run several at once and Kafka splits the
// partitions between them.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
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
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	wikiv1 "github.com/leowotzak/kafka-demo/gen/wiki/v1"
	"github.com/leowotzak/kafka-demo/internal/postgres"
	"github.com/leowotzak/kafka-demo/internal/wiki"
)

const (
	topic    = "wiki.edits.raw"
	dlqTopic = "wiki.edits.dlq"
)

func main() {
	group := flag.String("group", "wiki-sink", "consumer group to join")
	delay := flag.Duration("delay", 0, "extra time to spend on each edit, to make the consumer fall behind")
	flag.Parse()

	// Ctrl-C, or SIGTERM from tools like Docker, starts a clean shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := watermill.NewSlogLogger(slog.Default())

	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://kafka_demo:kafka_demo@localhost:5433/kafka_demo" // from docker-compose.yml
	}
	db, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		log.Fatalf("connect to Postgres: %v", err)
	}
	defer db.Close()
	// Fail fast at startup if Postgres isn't running. Once running, an outage
	// is retried instead, so partitions wait for it to come back.
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.Ping(pingCtx); err != nil {
		log.Fatalf("connect to Postgres at %s (is it running? docker compose up -d): %v", databaseURL, err)
	}
	if err := postgres.Migrate(ctx, db); err != nil {
		log.Fatalf("migrate database: %v", err)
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

	var stored, alreadyStored atomic.Int64

	// The router acks the record when the handler returns nil or the record was
	// dead-lettered, and nacks it when any other error is left over.
	router.AddConsumerHandler("store-edits", topic, subscriber, func(msg *message.Message) error {
		ev, err := decodeEdit(msg)
		if err != nil {
			return err
		}
		if err := slowDown(msg, *delay); err != nil {
			return err
		}
		inserted, err := storeEdit(msg.Context(), db, ev)
		if err != nil {
			return err // temporary: retried, and the partition waits
		}

		note := ""
		if inserted {
			stored.Add(1)
		} else {
			alreadyStored.Add(1)
			note = "  [already stored, skipped]"
		}
		partition, _ := kafka.MessagePartitionFromCtx(msg.Context())
		offset, _ := kafka.MessagePartitionOffsetFromCtx(msg.Context())
		size := ""
		if ev.LengthChange != nil { // not set in v1 records or for log events
			size = fmt.Sprintf(" %+d bytes", ev.GetLengthChange())
		}
		fmt.Printf("p%d @%-6d %-22s %s (%s)%s%s\n", partition, offset, ev.GetWiki(), ev.GetTitle(), ev.GetUser(), size, note)
		return nil
	})

	// Run blocks until ctx is cancelled, then waits for running handlers.
	if err := router.Run(ctx); err != nil {
		log.Fatalf("run router: %v", err)
	}
	log.Printf("stopped: %d edits stored, %d already stored and skipped", stored.Load(), alreadyStored.Load())
}

// decodeEdit parses a record into an edit. A record that can't be parsed or
// lacks a required field will never work, so that's a permanent error.
func decodeEdit(msg *message.Message) (*wikiv1.Edit, error) {
	var ev *wikiv1.Edit
	switch contentType := msg.Metadata.Get("content_type"); contentType {
	case wiki.ContentType:
		ev = &wikiv1.Edit{}
		if err := proto.Unmarshal(msg.Payload, ev); err != nil {
			return nil, permanent(msg, fmt.Errorf("malformed Protobuf: %w", err))
		}
	case "":
		// Written before the switch to Protobuf: Wikimedia's original JSON.
		var raw wiki.Event
		if err := json.Unmarshal(msg.Payload, &raw); err != nil {
			return nil, permanent(msg, fmt.Errorf("malformed JSON: %w", err))
		}
		ev = raw.Proto()
	default:
		return nil, permanent(msg, fmt.Errorf("unknown content_type %q", contentType))
	}

	// Protobuf has no required fields: a missing field just reads as its zero
	// value, so check the ones this consumer can't do without.
	switch {
	case ev.GetWiki() == "":
		return nil, permanent(msg, errors.New("missing wiki"))
	case ev.GetEventId() == "":
		return nil, permanent(msg, errors.New("missing event ID"))
	case ev.GetEditedAt() == nil || ev.GetEditedAt().AsTime().IsZero():
		return nil, permanent(msg, errors.New("missing edit time"))
	}
	return ev, nil
}

// storeEdit inserts the edit and reports whether a new row was written.
//
// ON CONFLICT DO NOTHING makes it idempotent: Kafka can deliver a record more
// than once (after a crash, or a rebalance before the offset was committed),
// and the second insert of the same event ID simply does nothing.
func storeEdit(ctx context.Context, db *pgxpool.Pool, ev *wikiv1.Edit) (bool, error) {
	result, err := db.Exec(ctx, `
		INSERT INTO edits (event_id, wiki, type, title, user_name, bot, edited_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING`,
		ev.GetEventId(), ev.GetWiki(), ev.GetType(), ev.GetTitle(), ev.GetUser(), ev.GetBot(), ev.GetEditedAt().AsTime(),
	)
	if err != nil {
		return false, fmt.Errorf("store edit %s: %w", ev.GetEventId(), err)
	}
	return result.RowsAffected() == 1, nil
}

// slowDown waits for delay (the -delay flag), so experiments can make the
// consumer fall behind. It stops early on shutdown, leaving the record
// unacked so that it's delivered again later.
func slowDown(msg *message.Message, delay time.Duration) error {
	select {
	case <-msg.Context().Done():
		return msg.Context().Err()
	case <-time.After(delay):
		return nil
	}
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
	// The dead-letter middleware handles the error without logging it, so say
	// so here; otherwise a record would leave the topic silently.
	log.Printf("sending record at p%d @%d to %s: %v", partition, offset, dlqTopic, err)
	return permanentError{err}
}

func isPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
