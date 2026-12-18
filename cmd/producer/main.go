// Command producer reads real Twitch chat messages from the configured channels
// over IRC-on-WebSocket and produces Kafka records into the event topic.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/endingwithali/event-streaming-study/internal/events"
	"github.com/endingwithali/event-streaming-study/internal/twitch"
)

const sourceName = "twitch-chat"

// chatEventPayload is the record payload derived from a Twitch chat message.
// It is Kafka-side data, not Twitch wire format (the raw IRC line is kept for
// debugging only).
type chatEventPayload struct {
	Channel       string            `json:"channel"`
	ChatMessageID string            `json:"chat_message_id"`
	UserID        string            `json:"user_id,omitempty"`
	UserLogin     string            `json:"user_login"`
	DisplayName   string            `json:"display_name,omitempty"`
	Color         string            `json:"color,omitempty"`
	Badges        map[string]string `json:"badges,omitempty"`
	EmotesRaw     string            `json:"emotes,omitempty"`
	Text          string            `json:"text"`
	RawIRCLine    string            `json:"raw_irc_line"`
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

	channelsFile := envOr("TWITCH_CHANNELS_FILE", "channels.txt")
	channels, err := twitch.LoadChannels(channelsFile)
	if err != nil {
		return err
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
	logger.Info("connected to kafka", "brokers", brokers, "topic", topic, "channels", channels)

	twitchClient := twitch.NewClient(twitch.Config{
		Channels: channels,
		Token:    envOr("TWITCH_OAUTH_TOKEN", ""),
		Username: envOr("TWITCH_USERNAME", ""),
		Logger:   logger,
	})

	// Chat messages from Twitch flow through this channel to the producer loop.
	chatMessages := make(chan twitch.ChatMessage, 4096)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(chatMessages)
		if err := twitchClient.Run(ctx, chatMessages); err != nil {
			logger.Error("twitch client stopped with error", "err", err)
		}
	}()

	produced := 0
	produceErrors := 0
	perChannel := make(map[string]int)

	stats := time.NewTicker(15 * time.Second)
	defer stats.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("shutting down", "events_produced", produced, "produce_errors", produceErrors)
			wg.Wait()
			return nil
		case cm, ok := <-chatMessages:
			if !ok {
				logger.Info("twitch stream closed", "events_produced", produced, "produce_errors", produceErrors)
				return nil
			}
			if err := produceOne(ctx, cl, topic, cm); err != nil {
				produceErrors++
				if ctx.Err() == nil {
					logger.Error("produce failed", "err", err, "chat_message_id", cm.ChatMessageID)
				}
				continue
			}
			produced++
			perChannel[cm.Channel]++
		case <-stats.C:
			if produced > 0 || produceErrors > 0 {
				logger.Info("producer stats",
					"events_produced_total", produced,
					"produce_errors_total", produceErrors,
					"per_channel", perChannel,
				)
			}
		}
	}
}

func produceOne(ctx context.Context, cl *kgo.Client, topic string, cm twitch.ChatMessage) error {
	env, err := events.New(sourceName, chatEventPayload{
		Channel:       cm.Channel,
		ChatMessageID: cm.ChatMessageID,
		UserID:        cm.UserID,
		UserLogin:     cm.UserLogin,
		DisplayName:   cm.DisplayName,
		Color:         cm.Color,
		Badges:        cm.Badges,
		EmotesRaw:     cm.EmotesRaw,
		Text:          cm.Text,
		RawIRCLine:    cm.RawLine,
	})
	if err != nil {
		return err
	}
	value, err := json.Marshal(env)
	if err != nil {
		return err
	}

	// Key by channel: all chat messages for a channel land on one partition.
	// Revisit the partitioning choice deliberately in Phase 2.
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(cm.Channel),
		Value: value,
	}

	produceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(produceCtx, rec).FirstErr(); err != nil {
		return err
	}
	return nil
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
