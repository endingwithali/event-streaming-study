// Command producer is a fake Twitch-chat event source. It emits synthetic
// events into Kafka so Phase 0+ work does not depend on live Twitch traffic.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/endingwithali/event-streaming-study/internal/events"
)

const sourceName = "fake-producer"

type chatPayload struct {
	Channel string `json:"channel"`
	User    string `json:"user"`
	Message string `json:"message"`
}

func main() {
	if err := run(); err != nil {
		slog.Error("producer failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	brokers := splitCSV(envOr("KAFKA_BROKERS", "localhost:9092"))
	topic := envOr("KAFKA_TOPIC", "twitch.events")
	channel := envOr("TWITCH_CHANNEL", "demo_channel")
	interval, err := time.ParseDuration(envOr("PRODUCE_INTERVAL_MS", "1000") + "ms")
	if err != nil {
		return fmt.Errorf("invalid PRODUCE_INTERVAL_MS: %w", err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
	)
	if err != nil {
		return fmt.Errorf("create kafka client: %w", err)
	}
	defer cl.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := cl.Ping(pingCtx); err != nil {
		return fmt.Errorf("cannot reach kafka at %s: %w", strings.Join(brokers, ","), err)
	}
	logger.Info("connected to kafka", "brokers", brokers, "topic", topic, "channel", channel, "interval", interval.String())

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	sent := 0
	for {
		select {
		case <-ctx.Done():
			logger.Info("shutting down", "events_produced", sent)
			return nil
		case <-ticker.C:
			if err := produceOne(ctx, cl, logger, topic, channel); err != nil {
				if ctx.Err() != nil {
					logger.Info("shutting down", "events_produced", sent)
					return nil
				}
				logger.Error("produce failed", "err", err)
				continue
			}
			sent++
		}
	}
}

func produceOne(ctx context.Context, cl *kgo.Client, logger *slog.Logger, topic, channel string) error {
	env, err := events.New(sourceName, chatPayload{
		Channel: channel,
		User:    fakeUser(),
		Message: fakeMessage(),
	})
	if err != nil {
		return err
	}
	value, err := json.Marshal(env)
	if err != nil {
		return err
	}

	// Key by channel for now: all events for a channel land on one partition.
	// Revisit the partitioning choice deliberately in Phase 2.
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(channel),
		Value: value,
	}

	var produceErr error
	cl.Produce(ctx, rec, func(_ *kgo.Record, err error) {
		produceErr = err
		if err == nil {
			logger.Info("event produced",
				"id", env.ID,
				"partition", rec.Partition,
				"offset", rec.Offset,
				"channel", channel,
			)
		}
	})
	cl.Flush(ctx)
	return produceErr
}

func fakeUser() string {
	return "viewer_" + strconv.Itoa(rand.IntN(500)+1)
}

func fakeMessage() string {
	messages := []string{
		"PogChamp",
		"hello chat",
		"that was insane",
		"KEKW",
		"first time here, love the stream",
		"LUL",
		"gg",
		"what song is this",
	}
	return messages[rand.IntN(len(messages))]
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
