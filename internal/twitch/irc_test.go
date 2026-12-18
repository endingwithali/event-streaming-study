package twitch

import "testing"

func TestParseIRCLinePrivmsg(t *testing.T) {
	line := `@badge-info=subscriber/12;badges=moderator/1,subscriber/12;color=#1E90FF;display-name=Foo\sBar;emotes=25:0-4;id=abc-123;user-id=42 :foo!foo@foo.tmi.twitch.tv PRIVMSG #alveus :Kappa hello\s world`
	msg, err := ParseIRCLine(line)
	if err != nil {
		t.Fatalf("ParseIRCLine: %v", err)
	}
	if msg.Command != "PRIVMSG" {
		t.Fatalf("command = %q, want PRIVMSG", msg.Command)
	}
	if len(msg.Params) != 2 || msg.Params[0] != "#alveus" {
		t.Fatalf("params = %v", msg.Params)
	}
	if msg.Tags["display-name"] != `Foo Bar` {
		t.Errorf("display-name = %q, want %q", msg.Tags["display-name"], "Foo Bar")
	}

	cm, err := ChatMessageFromIRC(msg)
	if err != nil {
		t.Fatalf("ChatMessageFromIRC: %v", err)
	}
	if cm.Channel != "alveus" {
		t.Errorf("channel = %q", cm.Channel)
	}
	if cm.UserLogin != "foo" {
		t.Errorf("login = %q", cm.UserLogin)
	}
	if cm.ChatMessageID != "abc-123" || cm.UserID != "42" {
		t.Errorf("ids = %q %q", cm.ChatMessageID, cm.UserID)
	}
	if cm.Badges["moderator"] != "1" || cm.Badges["subscriber"] != "12" {
		t.Errorf("badges = %v", cm.Badges)
	}
	if cm.Text != `Kappa hello\s world` {
		t.Errorf("text = %q", cm.Text)
	}
}

func TestParseIRCLinePing(t *testing.T) {
	msg, err := ParseIRCLine("PING :tmi.twitch.tv\r\n")
	if err != nil {
		t.Fatalf("ParseIRCLine: %v", err)
	}
	if msg.Command != "PING" || len(msg.Params) != 1 || msg.Params[0] != "tmi.twitch.tv" {
		t.Fatalf("got %+v", msg)
	}
}

func TestNormalizeChannel(t *testing.T) {
	cases := map[string]string{
		"alveus":  "alveus",
		"@alveus": "alveus",
		"https://www.twitch.tv/marinemammalrescue": "marinemammalrescue",
		"https://www.twitch.tv/ferretsoftware":     "ferretsoftware",
		"twitch.tv/Kaicenat":                       "kaicenat",
		"https://www.twitch.tv/kaicenat/":          "kaicenat",
	}
	for in, want := range cases {
		if got := NormalizeChannel(in); got != want {
			t.Errorf("NormalizeChannel(%q) = %q, want %q", in, got, want)
		}
	}
}
