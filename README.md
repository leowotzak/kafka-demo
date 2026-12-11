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
