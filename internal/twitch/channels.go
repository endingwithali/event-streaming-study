package twitch

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// LoadChannels reads a channel list file: one channel per line, either a bare
// login, an @name, or a twitch.tv URL. Blank lines and lines starting with '#'
// are ignored. Duplicates are removed and order is preserved.
func LoadChannels(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open channels file: %w", err)
	}
	defer f.Close()

	var channels []string
	seen := make(map[string]bool)
	sc := bufio.NewScanner(f)
	line := 0
	for sc.Scan() {
		line++
		text := sc.Text()
		if i := strings.IndexByte(text, '#'); i >= 0 {
			text = text[:i]
		}
		for _, field := range strings.Fields(text) {
			ch := NormalizeChannel(field)
			if ch == "" || seen[ch] {
				continue
			}
			seen[ch] = true
			channels = append(channels, ch)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read channels file %s: %w", path, err)
	}
	if len(channels) == 0 {
		return nil, fmt.Errorf("channels file %s has no channels", path)
	}
	return channels, nil
}
