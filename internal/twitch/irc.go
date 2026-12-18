// Package twitch reads Twitch chat messages over IRC-on-WebSocket and turns
// them into structured values. Twitch-side types live here; the Kafka-side
// record is built by the producer.
package twitch

import (
	"fmt"
	"strings"
)

// IRCMessage is a parsed IRC line: optional IRCv3 tags, prefix, command and
// params (including the trailing param, if any).
type IRCMessage struct {
	Tags    map[string]string
	Prefix  string
	Command string
	Params  []string
	Raw     string
}

// ParseIRCLine parses a single IRC protocol line (CR/LF already optional).
func ParseIRCLine(line string) (IRCMessage, error) {
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return IRCMessage{}, fmt.Errorf("empty irc line")
	}

	msg := IRCMessage{Raw: line}
	rest := line

	if strings.HasPrefix(rest, "@") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return IRCMessage{}, fmt.Errorf("malformed tags in %q", line)
		}
		msg.Tags = parseTags(rest[1:sp])
		rest = strings.TrimLeft(rest[sp+1:], " ")
	}

	if strings.HasPrefix(rest, ":") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return IRCMessage{}, fmt.Errorf("malformed prefix in %q", line)
		}
		msg.Prefix = rest[1:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
	}

	var trailing string
	if i := strings.Index(rest, " :"); i >= 0 {
		trailing = rest[i+2:]
		rest = rest[:i]
	}

	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return IRCMessage{}, fmt.Errorf("missing command in %q", line)
	}
	msg.Command = strings.ToUpper(fields[0])
	msg.Params = append(msg.Params, fields[1:]...)
	if trailing != "" {
		msg.Params = append(msg.Params, trailing)
	}
	return msg, nil
}

// ChatMessage is a Twitch chat message (IRC PRIVMSG) with the metadata Twitch
// attaches via the twitch.tv/tags capability.
type ChatMessage struct {
	Channel       string
	ChatMessageID string
	UserID        string
	UserLogin     string
	DisplayName   string
	Color         string
	Badges        map[string]string
	EmotesRaw     string
	Text          string
	RawLine       string
}

// ChatMessageFromIRC converts a PRIVMSG IRC message into a ChatMessage.
func ChatMessageFromIRC(msg IRCMessage) (ChatMessage, error) {
	if msg.Command != "PRIVMSG" {
		return ChatMessage{}, fmt.Errorf("not a PRIVMSG: %s", msg.Command)
	}
	if len(msg.Params) < 2 {
		return ChatMessage{}, fmt.Errorf("privmsg missing channel/text: %v", msg.Params)
	}

	login := ""
	if i := strings.IndexByte(msg.Prefix, '!'); i > 0 {
		login = msg.Prefix[:i]
	}

	cm := ChatMessage{
		Channel:       strings.ToLower(strings.TrimPrefix(msg.Params[0], "#")),
		ChatMessageID: msg.Tags["id"],
		UserID:        msg.Tags["user-id"],
		UserLogin:     login,
		DisplayName:   msg.Tags["display-name"],
		Color:         msg.Tags["color"],
		EmotesRaw:     msg.Tags["emotes"],
		Text:          msg.Params[1],
		RawLine:       msg.Raw,
	}
	if login == "" {
		cm.UserLogin = strings.ToLower(cm.DisplayName)
	}
	if cm.DisplayName == "" {
		cm.DisplayName = cm.UserLogin
	}
	if raw := msg.Tags["badges"]; raw != "" {
		cm.Badges = parseBadges(raw)
	}
	return cm, nil
}

// NormalizeChannel accepts a channel name, "@name", or a full twitch.tv URL and
// returns the bare lowercase login.
func NormalizeChannel(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "www.")
	s = strings.TrimPrefix(s, "twitch.tv/")
	s = strings.TrimPrefix(s, "@")
	s = strings.TrimSuffix(s, "/")
	if i := strings.IndexAny(s, "?/"); i >= 0 {
		s = s[:i]
	}
	return strings.ToLower(strings.TrimSpace(s))
}

func parseTags(raw string) map[string]string {
	tags := make(map[string]string)
	for _, kv := range strings.Split(raw, ";") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			continue
		}
		tags[k] = unescapeTagValue(v)
	}
	return tags
}

func parseBadges(raw string) map[string]string {
	badges := make(map[string]string)
	for _, b := range strings.Split(raw, ",") {
		name, version, ok := strings.Cut(b, "/")
		if !ok || name == "" {
			continue
		}
		badges[name] = version
	}
	return badges
}

func unescapeTagValue(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 's':
				b.WriteByte(' ')
			case ':':
				b.WriteByte(';')
			case 'r':
				b.WriteByte('\r')
			case 'n':
				b.WriteByte('\n')
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
