// Command counter counts edits per wiki per minute and publishes each wiki's
// latest count to a compacted topic: consume → transform → produce.
//
// The counts live in Postgres, not in memory. Watermill commits a record's
// offset as soon as it's acked and doesn't support Kafka transactions, so
// in-memory counts would be lost in a crash, and a redelivered record would
// be counted twice. Instead, each record is counted in one database
// transaction that also records its event ID, so a repeat changes nothing.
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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	wikiv1 "github.com/leowotzak/kafka-demo/gen/wiki/v1"
	"github.com/leowotzak/kafka-demo/internal/postgres"
	"github.com/leowotzak/kafka-demo/internal/wiki"
)

const (
	inputTopic  = "wiki.edits.raw"
	outputTopic = "wiki.edits.by-domain"
)

// Count is the value published to wiki.edits.by-domain, keyed by wiki.
type Count struct {
	Wiki   string    `json:"wiki"`
	Minute time.Time `json:"minute"` // start of the minute, in edit time
	Edits  int       `json:"edits"`
}

func main() {
	group := flag.String("group", "wiki-counter", "consumer group to join")
	flag.Parse()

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
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.Ping(pingCtx); err != nil {
		log.Fatalf("connect to Postgres at %s (is it running? docker compose up -d): %v", databaseURL, err)
	}
	if err := postgres.Migrate(ctx, db); err != nil {
		log.Fatalf("migrate database: %v", err)
	}

	subscriberConfig := kafka.DefaultSaramaSubscriberConfig()
	subscriberConfig.Consumer.Offsets.Initial = sarama.OffsetOldest
	subscriber, err := kafka.NewSubscriber(
		kafka.SubscriberConfig{
			Brokers:               strings.Split(brokers, ","),
			Unmarshaler:           kafka.DefaultMarshaler{},
			ConsumerGroup:         *group,
			OverwriteSaramaConfig: subscriberConfig,
		},
		logger,
	)
	if err != nil {
		log.Fatalf("create subscriber: %v", err)
	}
	defer subscriber.Close()

	// Same durable settings as the producer (Step 8). The key is the wiki, so
	// compaction keeps the latest count per wiki.
	publisherConfig := kafka.DefaultSaramaSyncPublisherConfig()
	publisherConfig.Producer.RequiredAcks = sarama.WaitForAll
	publisherConfig.Producer.Idempotent = true
	publisherConfig.Net.MaxOpenRequests = 1
	publisherConfig.Producer.Compression = sarama.CompressionZSTD
	publisher, err := kafka.NewPublisher(
		kafka.PublisherConfig{
			Brokers: strings.Split(brokers, ","),
			Marshaler: kafka.NewWithPartitioningMarshaler(
				func(topic string, msg *message.Message) (string, error) {
					return msg.Metadata.Get("wiki"), nil
				},
			),
			OverwriteSaramaConfig: publisherConfig,
		},
		logger,
	)
	if err != nil {
		log.Fatalf("create publisher: %v", err)
	}
	defer publisher.Close()

	router, err := message.NewRouter(message.RouterConfig{}, logger)
	if err != nil {
		log.Fatalf("create router: %v", err)
	}
	router.AddMiddleware(
		middleware.Retry{
			MaxRetries:      3,
			InitialInterval: 100 * time.Millisecond,
			Multiplier:      2,
			MaxInterval:     time.Second,
			Logger:          logger,
		}.Middleware,
		middleware.Recoverer,
	)

	var counted, alreadyCounted, skipped atomic.Int64

	router.AddConsumerHandler("count-edits", inputTopic, subscriber, func(msg *message.Message) error {
		ev, err := wiki.DecodeEdit(msg.Metadata.Get("content_type"), msg.Payload)
		if err != nil {
			// The sink consumer already sends bad records to the dead-letter
			// topic; a second copy from this group wouldn't help anyone.
			skipped.Add(1)
			log.Printf("skipping record: %v", err)
			return nil
		}

		latest, isNew, err := countEdit(msg.Context(), db, ev)
		if err != nil {
			return err // temporary: retried, and the partition waits
		}
		if isNew {
			counted.Add(1)
		} else {
			alreadyCounted.Add(1)
		}

		// Published even for a repeat: the earlier run may have crashed
		// after committing the count but before publishing it.
		return publishCount(publisher, latest)
	})

	go logProgress(ctx, &counted, &alreadyCounted)

	if err := router.Run(ctx); err != nil {
		log.Fatalf("run router: %v", err)
	}
	log.Printf("stopped: %d edits counted, %d already counted, %d bad records skipped",
		counted.Load(), alreadyCounted.Load(), skipped.Load())
}

// countEdit adds the edit to its wiki's count for the minute it happened, and
// returns that wiki's latest minute. isNew is false if the edit was counted
// before, in which case nothing changes.
//
// Recording the event ID and updating the count happen in one transaction:
// both or neither. Counted in separate steps, a crash in between would either
// lose the edit or count it twice.
func countEdit(ctx context.Context, db *pgxpool.Pool, ev *wikiv1.Edit) (latest Count, isNew bool, err error) {
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx,
			`INSERT INTO counted_edits (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, ev.GetEventId())
		if err != nil {
			return err
		}
		isNew = result.RowsAffected() == 1
		if isNew {
			// Windows are by edit time: a late record still counts in the
			// minute the edit happened.
			_, err = tx.Exec(ctx, `
				INSERT INTO edit_counts (wiki, minute, edits) VALUES ($1, $2, 1)
				ON CONFLICT (wiki, minute) DO UPDATE SET edits = edit_counts.edits + 1`,
				ev.GetWiki(), ev.GetEditedAt().AsTime().Truncate(time.Minute))
			if err != nil {
				return err
			}
		}
		// Report the wiki's latest minute, not this edit's: a late edit for an
		// older minute mustn't make that older minute the wiki's "latest" value
		// in the compacted topic.
		latest.Wiki = ev.GetWiki()
		return tx.QueryRow(ctx, `
			SELECT minute, edits FROM edit_counts
			WHERE wiki = $1 ORDER BY minute DESC LIMIT 1`,
			ev.GetWiki()).Scan(&latest.Minute, &latest.Edits)
	})
	if err != nil {
		return Count{}, false, fmt.Errorf("count edit %s: %w", ev.GetEventId(), err)
	}
	// pgx returns times in the machine's local zone. Publish UTC, so the value
	// and the message ID don't depend on where the counter runs.
	latest.Minute = latest.Minute.UTC()
	return latest, isNew, nil
}

// publishCount sends a wiki's latest count to the compacted topic.
func publishCount(publisher message.Publisher, c Count) error {
	payload, err := json.Marshal(c)
	if err != nil {
		return err
	}
	// The same count always gets the same ID, so a consumer can recognize a
	// repeat.
	id := fmt.Sprintf("%s/%s/%d", c.Wiki, c.Minute.Format(time.RFC3339), c.Edits)
	msg := message.NewMessage(id, payload)
	msg.Metadata.Set("wiki", c.Wiki)
	return publisher.Publish(outputTopic, msg)
}

func logProgress(ctx context.Context, counted, alreadyCounted *atomic.Int64) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf("%d edits counted, %d already counted", counted.Load(), alreadyCounted.Load())
		}
	}
}
