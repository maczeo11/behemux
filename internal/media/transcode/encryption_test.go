package transcode

import (
	"bytes"
	"testing"
)

func TestPlaylistProtection(t *testing.T) {
	const good = `#EXT-X-KEY:METHOD=AES-128,URI="keys/0123456789abcdef0123456789abcdef.bin"`
	for _, bad := range []string{
		"#EXTM3U\nseg_00000.ts", "seg_00000.ts\n" + good,
		good + "\n#EXT-X-KEY:METHOD=NONE",
		good + "\n#EXT-X-MAP:URI=\"https://example.org/map\"",
		good + "\n" + `#EXT-X-KEY:METHOD=AES-128,URI="https://example.org/key"`,
	} {
		if _, err := PlaylistKey([]byte(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	master := bytes.Repeat([]byte{1}, 32)
	first := RenditionSecret(master, "360p/attempt-1")
	second := RenditionSecret(master, "360p/attempt-2")
	if bytes.Equal(ContentKey(first, "a"), ContentKey(second, "a")) || bytes.Equal(ContentKey(first, "a"), ContentKey(first, "b")) {
		t.Fatal("key reuse")
	}
}
