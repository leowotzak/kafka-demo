# kafka-demo

A real-time pipeline that streams live Wikipedia edits through Kafka, built in Go with [Watermill](https://watermill.io).

## Local Kafka

`docker-compose.yml` runs a single Kafka 4.1 node plus [Kafka UI](https://github.com/kafbat/kafka-ui):

```sh
docker compose up -d       # Kafka on localhost:9092, Kafka UI at http://localhost:8080
docker compose down        # stop and wipe all data (nothing is persisted)
```

- **KRaft mode, no ZooKeeper.** Cluster metadata is itself a replicated log managed by a Raft quorum of controllers. Here one node acts as both broker and controller.
- **Two client listeners.** Kafka advertises `kafka:19092` to other containers and `localhost:9092` to apps on the host, so clients on both sides get a broker address they can actually reach.
- **Single-node replication.** Internal topics such as `__consumer_offsets` use a replication factor of 1, which is fine locally but would lose data in production.

## How it works so far

```
Wikimedia recent-changes stream ──SSE──► cmd/producer ──Watermill──► Kafka topic wiki.edits.raw
(every edit on every wiki, ~30–40/s)     (Go)                        (one record per edit)
```

`cmd/producer` reads Wikimedia's [EventStreams](https://stream.wikimedia.org/?doc) feed (Server-Sent Events), skips Wikimedia's canary test events, and publishes each edit to Kafka.

With Kafka running (see above), start it with `go run ./cmd/producer`. It logs a published count every 5 seconds; Ctrl-C stops it.

Watch the messages arrive in Kafka UI under **Topics → wiki.edits.raw → Messages**.

## Design decisions

### A hand-written producer, not Kafka Connect
A community SSE source connector could ingest the stream with only configuration. A hand-written producer keeps the producer decisions (key, headers, acknowledgements, batching) explicit in code, which is the point of this project.

### Wikimedia's event ID is the message ID
The Watermill message ID (stored in the `_watermill_message_uuid` header) is the event's `meta.id`, not a random UUID. If the same edit is ever published twice, both copies carry the same ID, though they get different offsets. Kafka delivers at least once, so duplicates are expected; a stable ID is what lets consumers detect them.

### Routing data in headers
`server_name` (the wiki) and `type` (edit, new, log, categorize) are sent as headers, so consumers can filter or route without parsing the JSON.

### Synchronous publishing, for now
Watermill's Kafka publisher waits for the broker to confirm each message before the next is read from the stream. A `nil` error means the edit is stored, and a failed publish stops the producer instead of silently dropping events. The cost is one round trip per message and no batching. That's fine against a local broker at ~30–40 events/s, but it would fall behind on a slow network.

## Known gaps (next steps)
- The topic is auto-created with Kafka's defaults: **1 partition and no message key**. Next: create it explicitly with more partitions, keyed by wiki domain so each wiki's edits stay in order.
- Record timestamps are publish time, not the edit's time. The producer isn't idempotent and doesn't compress.
- No consumer yet.
- If the Wikimedia connection drops, the producer exits instead of reconnecting.
