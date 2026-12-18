package twitch

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLoadChannels(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "channels.txt")
	content := `# comment line
alveus
@marinemammalrescue
https://www.twitch.tv/ferretsoftware

kaicenat  # trailing comment
ALVEUS
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := LoadChannels(path)
	if err != nil {
		t.Fatalf("LoadChannels: %v", err)
	}
	want := []string{"alveus", "marinemammalrescue", "ferretsoftware", "kaicenat"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestLoadChannelsMissingFile(t *testing.T) {
	if _, err := LoadChannels(filepath.Join(t.TempDir(), "nope.txt")); err == nil {
		t.Fatal("expected error for missing file")
	}
}
