# twitch-event-streaming

Learning project: a real-time Twitch event ingestion pipeline built step by step.
See `todo.md` for the phase plan and `AGENTS.md` for working conventions.

**Current state: Phase 0.** A local single-node Kafka broker (KRaft, no Zookeeper)
and a fake producer that emits synthetic chat events.

## Layout

- `docker-compose.yml` — local Kafka broker + topic init (`twitch.events`, 3 partitions)
- `cmd/producer/` — fake Twitch-chat event producer
- `internal/events/` — shared event envelope (id, timestamp, source, schema_version, payload)
- `.env.example` — documented environment variables (copy to `.env.local`, git-ignored)
- `Makefile` — local workflow commands

## Prerequisites

- Go 1.27+
- Docker with a running daemon and Compose
- `staticcheck` for `make lint` (optional)

## Quickstart

```sh
cp .env.example .env.local     # optional: adjust settings
make up                         # start Kafka and create the topic
make run-producer               # emit fake events every second (Ctrl-C to stop)
```

Verify events landed in the topic:

```sh
docker compose exec broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic twitch.events --from-beginning --max-messages 5
```

Stop the stack (keeps the data volume): `make down`.

## Notes

- The broker advertises `localhost:9092` for host clients and `broker:29092` for
  containers on the compose network (used by the one-shot `kafka-init` service
  that creates the topic and exits).
- Topic partitions: 3, replication factor 1 (single broker). Partitioning/key
  strategy is revisited deliberately in Phase 2.
- Never commit secrets; use `.env.local`.
