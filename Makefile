BIN_DIR := bin
ENV_FILE := .env.local

.PHONY: up down logs topic build run-producer test fmt vet lint tidy

## Start the local Kafka broker and create the topic.
up:
	docker compose up -d --wait

## Stop and remove the local stack (keeps the kafka-data volume).
down:
	docker compose down

## Follow broker logs.
logs:
	docker compose logs -f broker

## List topics on the local broker.
topic:
	docker compose exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic twitch.events

build:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/producer ./cmd/producer

## Run the fake producer, loading .env.local if present.
run-producer:
	set -a; [ -f $(ENV_FILE) ] && . ./$(ENV_FILE); set +a; go run ./cmd/producer

test:
	go test ./...

fmt:
	gofmt -w .

vet:
	go vet ./...

lint: vet
	staticcheck ./...

tidy:
	go mod tidy
