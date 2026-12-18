# twitch-event-streaming

Learning project: a real-time Twitch event ingestion pipeline built step by step.
See `todo.md` for the phase plan and `AGENTS.md` for working conventions.

**Current state: Phase 0.** A local single-node Kafka broker (KRaft, no Zookeeper)
and a producer that reads real Twitch chat messages from configured channels and
writes them to Kafka as events.

## Layout

- `docker-compose.yml` — local Kafka broker + topic init (`twitch.events`, 3 partitions)
- `cmd/producer/` — reads Twitch chat (IRC over WebSocket) and produces events
- `internal/twitch/` — Twitch IRC line parser and chat WebSocket client
- `internal/events/` — shared event envelope (id, timestamp, source, schema_version, payload)
- `channels.txt` — Twitch channels to read chat from (one per line, `#` comments)
- `.env.example` — documented environment variables (copy to `.env.local`, git-ignored)
- `Makefile` — local workflow commands

## Prerequisites

- Go 1.27+
- Docker with a running daemon and Compose
- `staticcheck` for `make lint` (optional)

## Quickstart

```sh
cp .env.example .env.local     # optional: adjust settings (channels live in channels.txt)
make up                         # start Kafka and create the topic
make run-producer               # read Twitch chat and produce events (Ctrl-C to stop)
```

Verify events landed in the topic:

```sh
docker compose exec broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic twitch.events --from-beginning --max-messages 5
```

Stop the stack (keeps the data volume): `make down`.

## Notes

- Channels come from the file named by `TWITCH_CHANNELS_FILE` (default
  `channels.txt`), read at producer startup. Edit the file and restart the
  producer to change channels.
- Twitch chat is read anonymously by default (`justinfan...` nick, read-only).
  With `TWITCH_OAUTH_TOKEN` set, the connection authenticates as `TWITCH_USERNAME`.
- The producer reconnects with backoff on disconnect and answers Twitch PINGs.
  Twitch's delivery to us is best-effort: duplicates and gaps after a reconnect are
  possible and are handled downstream (Phase 1/2), not here.
- The broker advertises `localhost:9092` for host clients and `broker:29092` for
  containers on the compose network (used by the one-shot `kafka-init` service
  that creates the topic and exits).
- Topic partitions: 3, replication factor 1 (single broker). Records are keyed by
  channel for now; partitioning strategy is revisited deliberately in Phase 2.
- Never commit secrets; use `.env.local`.
