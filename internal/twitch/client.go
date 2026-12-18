package twitch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// DefaultChatURL is Twitch's IRC-over-WebSocket endpoint.
const DefaultChatURL = "wss://irc-ws.chat.twitch.tv:443"

// Config configures the Twitch chat client.
type Config struct {
	// URL defaults to DefaultChatURL.
	URL string
	// Channels are the bare channel logins to join.
	Channels []string
	// Token is an optional OAuth access token (without the "oauth:" prefix).
	// Empty means anonymous read-only connection.
	Token string
	// Username is the account login; required when Token is set.
	Username string
	Logger   *slog.Logger

	// Reconnect backoff bounds. Zero values pick defaults (2s..60s).
	BackoffMin time.Duration
	BackoffMax time.Duration
}

// Client maintains a Twitch chat connection and emits received chat messages.
type Client struct {
	cfg Config
}

func NewClient(cfg Config) *Client {
	if cfg.URL == "" {
		cfg.URL = DefaultChatURL
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = 2 * time.Second
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 60 * time.Second
	}
	return &Client{cfg: cfg}
}

var errReconnect = errors.New("twitch requested reconnect")

// Run connects, joins the configured channels and emits chat messages until ctx
// is cancelled, reconnecting with exponential backoff on disconnect. The caller
// owns out (Run does not close it).
func (c *Client) Run(ctx context.Context, out chan<- ChatMessage) error {
	if len(c.cfg.Channels) == 0 {
		return fmt.Errorf("no channels configured")
	}
	if c.cfg.Token != "" && c.cfg.Username == "" {
		return fmt.Errorf("TWITCH_USERNAME is required when TWITCH_OAUTH_TOKEN is set")
	}

	backoff := c.cfg.BackoffMin
	for {
		joined, err := c.session(ctx, out)
		if ctx.Err() != nil {
			return nil
		}
		if joined {
			backoff = c.cfg.BackoffMin
		}
		c.cfg.Logger.Warn("twitch session ended, reconnecting",
			"err", err, "backoff", backoff.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > c.cfg.BackoffMax {
			backoff = c.cfg.BackoffMax
		}
	}
}

// session runs one websocket connection. joined reports whether the connection
// got as far as joining channels (used to reset backoff).
func (c *Client) session(ctx context.Context, out chan<- ChatMessage) (joined bool, err error) {
	conn, _, err := websocket.Dial(ctx, c.cfg.URL, nil)
	if err != nil {
		return false, fmt.Errorf("dial: %w", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "bye")
	conn.SetReadLimit(1 << 20)

	// Read-only access needs twitch.tv/tags for message metadata. Membership
	// (JOIN/PART noise) is not requested.
	if err := writeLine(ctx, conn, "CAP REQ :twitch.tv/tags twitch.tv/commands"); err != nil {
		return false, err
	}
	if c.cfg.Token != "" {
		if err := writeLine(ctx, conn, "PASS oauth:"+c.cfg.Token); err != nil {
			return false, err
		}
		if err := writeLine(ctx, conn, "NICK "+c.cfg.Username); err != nil {
			return false, err
		}
	} else {
		nick := "justinfan" + strconv.Itoa(10000+rand.IntN(80000))
		if err := writeLine(ctx, conn, "NICK "+nick); err != nil {
			return false, err
		}
	}

	for _, ch := range c.cfg.Channels {
		if err := writeLine(ctx, conn, "JOIN #"+ch); err != nil {
			return false, err
		}
	}
	c.cfg.Logger.Info("twitch chat connected", "channels", c.cfg.Channels, "authenticated", c.cfg.Token != "")

	for {
		// Twitch sends PINGs regularly; a long silence means a dead connection.
		readCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		typ, data, err := conn.Read(readCtx)
		cancel()
		if err != nil {
			return true, fmt.Errorf("read: %w", err)
		}
		if typ != websocket.MessageText {
			continue
		}

		for _, line := range strings.Split(string(data), "\r\n") {
			if line == "" {
				continue
			}
			msg, err := ParseIRCLine(line)
			if err != nil {
				c.cfg.Logger.Warn("unparsable irc line", "err", err, "line", line)
				continue
			}

			switch msg.Command {
			case "PING":
				payload := "tmi.twitch.tv"
				if len(msg.Params) > 0 {
					payload = msg.Params[0]
				}
				if err := writeLine(ctx, conn, "PONG :"+payload); err != nil {
					return true, err
				}
			case "PRIVMSG":
				cm, err := ChatMessageFromIRC(msg)
				if err != nil {
					c.cfg.Logger.Warn("bad privmsg", "err", err)
					continue
				}
				select {
				case out <- cm:
				case <-ctx.Done():
					return true, ctx.Err()
				}
			case "NOTICE":
				// e.g. login authentication failed, or rate-limit notices.
				c.cfg.Logger.Warn("twitch notice", "text", strings.Join(msg.Params, " "))
			case "RECONNECT":
				return true, errReconnect
			}
		}
	}
}

func writeLine(ctx context.Context, conn *websocket.Conn, line string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(line+"\r\n")); err != nil {
		return fmt.Errorf("write %q: %w", line, err)
	}
	return nil
}
