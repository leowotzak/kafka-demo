# kafka-demo

A real-time pipeline that streams live Wikipedia edits through Kafka, built in Go with [Watermill](https://watermill.io).

## Running locally

`docker-compose.yml` runs a single Kafka 4.1 node, [Kafka UI](https://github.com/kafbat/kafka-ui), Postgres, and a one-off job that creates the topics:

```sh
docker compose up -d       # Kafka on localhost:9092, Kafka UI at http://localhost:8080, Postgres on localhost:5433
docker compose down        # stop and wipe all data (nothing is persisted)
```

- **KRaft mode, no ZooKeeper.** Cluster metadata is itself a replicated log managed by a Raft quorum of controllers. Here one node acts as both broker and controller.
- **Two client listeners.** Kafka advertises `kafka:19092` to other containers and `localhost:9092` to apps on the host, so clients on both sides get a broker address they can actually reach.
- **Single-node replication.** Internal topics such as `__consumer_offsets` use a replication factor of 1, which is fine locally but would lose data in production.

## How it works so far

```
Wikimedia recent-changes stream ──SSE──► cmd/producer ──Watermill──► Kafka topic wiki.edits.raw
(every edit on every wiki)               (Go)                        (6 partitions, keyed by wiki)
                                                                                  │
                                                                                  ▼
                                                                     cmd/consumer × N (one consumer group) ──► Postgres table edits
                                                                                  │ records that can never be processed
                                                                                  ▼
                                                                     Kafka topic wiki.edits.dlq

Kafka topic wiki.edits.raw ──► cmd/counter (its own consumer group) ──► Kafka topic wiki.edits.by-domain
                               (counts kept in Postgres)                (compacted: latest count per wiki)
```

`cmd/producer` reads Wikimedia's [EventStreams](https://stream.wikimedia.org/?doc) feed (Server-Sent Events), skips Wikimedia's canary test events, and publishes each edit to Kafka as a Protobuf message.

With Kafka running (see above), start it with `go run ./cmd/producer`. It logs a published count every 5 seconds; Ctrl-C stops it.

Watch the messages arrive in Kafka UI under **Topics → wiki.edits.raw → Messages**. Keys and headers are readable there; values are Protobuf, so they show as binary.

`cmd/consumer` reads the edits back as part of a consumer group, stores each one in the Postgres table `edits` (created at startup from the migrations in `internal/postgres/migrations`), and prints it. Run `go run ./cmd/consumer` in several terminals and Kafka splits the 6 partitions between them; stop one and its partitions move to the others. Add `-delay 200ms` to slow it down and watch the lag grow in Kafka UI under **Consumers**.

To see an outage, run `docker compose stop postgres` while edits are flowing: the consumer retries and its partitions wait, with nothing lost or dead-lettered. After `docker compose start postgres`, it catches up in order.

```sh
docker exec postgres psql -U kafka_demo -d kafka_demo -c 'select wiki, count(*) from edits group by wiki order by 2 desc limit 5'
```

`cmd/counter` counts edits per wiki per minute and publishes each wiki's latest count to the compacted topic `wiki.edits.by-domain`. Run it with `go run ./cmd/counter` next to the producer, then read the current counts:

```sh
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic wiki.edits.by-domain --from-beginning --property print.key=true
```

## Design decisions

### A hand-written producer, not Kafka Connect
A community SSE source connector could ingest the stream with only configuration. A hand-written producer keeps the producer decisions (key, headers, acknowledgements, batching) explicit in code, which is the point of this project.

### Keyed by wiki, 6 partitions
Each record's key is its wiki's domain (`en.wikipedia.org`, `www.wikidata.org`, ...). Kafka sends every record with the same key to the same partition, so each wiki's edits stay in order, and a consumer can keep per-wiki state without coordinating with other consumers. The topic has 6 partitions, so up to 6 consumers in a group can share the work.

The trade-off is **hot partitions**: traffic is heavily skewed, and one wiki's edits can't be spread across partitions. A burst of bot edits on one wiki can send most of the traffic to a single partition, and adding consumers doesn't help. Keying by page title would spread the load better but lose per-wiki ordering; no key at all spreads it evenly but keeps no order.

### Wikimedia's event ID is the message ID
The Watermill message ID (stored in the `_watermill_message_uuid` header) is the event's `meta.id`, not a random UUID. If the same edit is ever published twice, both copies carry the same ID, though they get different offsets. Kafka delivers at least once, so duplicates are expected; a stable ID is what lets consumers detect them.

### Routing data in headers
`server_name` (the wiki), `type` (edit, new, log, categorize) and `event_time` (when the edit happened) are sent as headers, so consumers can filter or route without decoding the value.

### Our own Protobuf schema, not Wikimedia's JSON
Each record's value is a `wiki.v1.Edit` message defined in `proto/wiki/v1/edit.proto`, with a `content_type` header naming it. Consumers depend on a contract this project controls: only the producer knows Wikimedia's format, so a change there doesn't ripple through every consumer. The cost is that fields left out of the schema are no longer passed on.

The schema only changes in compatible ways: new fields get new numbers, and existing numbers and types never change. Consumers built against an older version skip fields they don't know, and newer consumers see missing fields as unset. `buf breaking` checks a change against the last committed schema. Records written before the switch still hold JSON; the consumer reads both.

Regenerate the Go code in `gen/` after editing the schema with `buf lint && buf generate` ([buf](https://buf.build) and `protoc-gen-go` required).

### Durable, duplicate-free writes
The producer waits for every in-sync replica to have a record (`acks=all`) before treating it as written, and is idempotent: Kafka discards a batch it has already stored, so retrying after a lost reply can't create a duplicate. That covers the producer's own retries; duplicates from other causes are left to the stable message ID. Batches are compressed with zstd, and consumers decompress them automatically.

### Records carry the edit's time
Each record's Kafka timestamp is when the edit happened, not when it was published. Time-based retention, seeking by time and per-minute counts then follow the edits themselves, even if publishing is delayed.

### Synchronous publishing, for now
Watermill's Kafka publisher waits for the broker to confirm each message before the next is read from the stream. A `nil` error means the edit is stored, and a failed publish stops the producer instead of silently dropping events. The cost is one round trip per message, and every batch holds a single record, which also limits how well compression works. That's fine against a local broker, but it would fall behind on a slow network.

### At-least-once consumption
The consumer acknowledges a record only after handling it, so a crash can repeat records but not lose them. Acknowledged offsets are committed once a second, so a crash repeats at most about the last second of work. Anything that stores results therefore has to tolerate duplicates.

### Idempotent writes: each edit stored once
The `edits` table's primary key is the event ID, and the consumer inserts with `ON CONFLICT (event_id) DO NOTHING`. When Kafka delivers a record a second time, after a crash or a rebalance before the offset was committed, the insert does nothing, so each edit ends up stored exactly once. At-least-once delivery plus idempotent writes gives effectively-once results. The consumer writes before acknowledging; the other way round, a crash between the two would lose the edit.

### Counting each edit once, without Kafka transactions
Counting isn't naturally idempotent: a record delivered twice would be counted twice. Watermill doesn't support Kafka transactions, which could commit the output and the input offsets together, so the counter keeps its state in Postgres. One database transaction records the edit's event ID and adds to the count, so a repeat changes nothing and a crash can't lose counts. Transactions would avoid the database, but only for work that stays entirely within Kafka.

Counts are grouped by when the edit happened, so a late record still lands in the right minute. The output topic is keyed by wiki and compacted: Kafka keeps at least the newest record per key, so a new reader gets every wiki's latest count without the full history.

### Retries that keep the order
The consumer runs on Watermill's Router, with middleware that retries a failed record up to 3 times with exponential backoff and turns panics into ordinary errors, so they're retried too. Each partition has only one record in progress at a time: partitions run in parallel, but a record being retried holds back the ones behind it, so order within a partition is kept.

The trade-off is that a record that keeps failing for a temporary reason blocks its partition, including other wikis that share it, until the failure clears.

### Dead-letter only what can never succeed
Records that can never be processed, such as a malformed value or an event with no wiki, skip the retries and go to the `wiki.edits.dlq` topic, so their partition can carry on. Each copy keeps the original key, payload and headers, plus headers with the error and the source partition and offset.

Every other failure is treated as temporary and keeps its partition waiting. If a dependency such as a database goes down, every record fails, but none of them is bad: sending them all to the dead-letter topic would empty the main topic into it. Kafka keeps the records, so waiting is safe; the lag grows during the outage, and the consumer catches up in order afterwards.

## Known gaps (next steps)
- Nothing alerts when a record reaches the dead-letter topic, and there's no tool to replay records from it.
- If the Wikimedia connection drops, the producer exits instead of reconnecting.
