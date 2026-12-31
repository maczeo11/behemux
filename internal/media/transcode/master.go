package transcode

import (
	"bytes"
	"fmt"
	"path"
	"sort"
	"strings"
)

// PlaylistMIME is shared by object uploads and authenticated playback.
const PlaylistMIME = "application/vnd.apple.mpegurl"

// BuildMasterPlaylist renders the master m3u8 for a completed ladder.
//
// It is written ONLY after every rung has fully uploaded. That ordering is what
// makes the job atomic from a player's point of view: until the master exists
// there is nothing to play, and once it exists everything it references is
// already in storage. A master written first is a player showing a broken
// stream for the duration of the encode.
func BuildMasterPlaylist(ladder []Rung, srcW, srcH int) []byte {
	// Highest bandwidth first. Many players fetch the first variant for the
	// initial segment; highest-first favours quality on a good connection and
	// the ABR algorithm corrects within a segment or two either way.
	sorted := make([]Rung, len(ladder))
	copy(sorted, ladder)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].PeakBandwidth() > sorted[j].PeakBandwidth()
	})

	var b bytes.Buffer
	b.WriteString("#EXTM3U\n")
	b.WriteString("#EXT-X-VERSION:3\n")

	for _, r := range sorted {
		w := r.Width(srcW, srcH)
		fmt.Fprintf(&b,
			"#EXT-X-STREAM-INF:BANDWIDTH=%d,AVERAGE-BANDWIDTH=%d,RESOLUTION=%dx%d,CODECS=\"%s,%s\"\n",
			r.PeakBandwidth(), r.AverageBandwidth(), w, r.Height,
			videoCodecString, audioCodecString)
		fmt.Fprintf(&b, "%s/index.m3u8\n", r.Name)
	}
	return b.Bytes()
}

// RenditionPrefix is the deterministic storage prefix for one rung.
//
// Deterministic keys mean a re-run overwrites byte-identical content in place:
// no duplicates, no orphans, no _retry2 suffixes. pipelineVersion in the path
// means bumping it produces a fresh tree, so the old one can be dropped by a
// lifecycle rule once the new one is live - a swap that feels atomic without
// needing to be.
func RenditionPrefix(assetID string, pipelineVersion int, rung string) string {
	return path.Join("renditions", assetID, fmt.Sprintf("v%d", pipelineVersion), rung)
}

// MasterKey is where the master playlist lives.
func MasterKey(assetID string, pipelineVersion int) string {
	return path.Join("renditions", assetID, fmt.Sprintf("v%d", pipelineVersion), "master.m3u8")
}

// Presigner signs a storage key for reading.
type Presigner interface {
	PresignedGet(key string) (string, error)
}

// RewriteVariantPlaylist replaces each segment filename in a variant playlist
// with a presigned URL.
//
// A master playlist references variants by relative path and variants reference
// segments by relative path. With a private bucket the player fetches the
// playlist with a valid signature and then requests seg_00001.ts with none,
// getting a 403. Rewriting is what lets the bucket stay private without a CDN.
//
// The API serves only playlists - a few KB of text. Segments go straight from
// storage to the player, so video bytes still never pass through Go.
func RewriteVariantPlaylist(playlist []byte, assetID string, pipelineVersion int, rung string, p Presigner) ([]byte, error) {
	prefix := RenditionPrefix(assetID, pipelineVersion, rung)
	return RewritePlaylist(playlist, func(line string) (string, error) {
		if strings.HasPrefix(line, "#") {
			if ValidKeyLine(line) {
				return line, nil
			}
			if strings.Contains(strings.ToUpper(line), "URI=") {
				return "", fmt.Errorf("unsupported playlist URI directive")
			}
			return line, nil
		}
		// Never let a playlist reference turn into a signature for another object.
		if strings.ContainsAny(line, "/\\") || strings.Contains(line, "..") {
			return "", fmt.Errorf("unexpected path in playlist: %q", line)
		}
		url, err := p.PresignedGet(path.Join(prefix, line))
		if err != nil {
			return "", fmt.Errorf("presign %q: %w", line, err)
		}
		return url, nil
	})
}

// RewritePlaylist maps nonempty HLS lines, preserving blank lines and
// normalizing CRLF and a missing final newline as bufio.ScanLines does.
func RewritePlaylist(raw []byte, rewrite func(string) (string, error)) ([]byte, error) {
	// The playlist is already in memory. Iterate it without a second scanner buffer.
	var out bytes.Buffer
	out.Grow(len(raw))
	for line := range strings.Lines(string(raw)) {
		const maxLine = 1 << 20
		if len(line) > maxLine || (len(line) == maxLine && !strings.HasSuffix(line, "\n")) {
			return nil, fmt.Errorf("playlist line too long")
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line != "" {
			text, err := rewrite(line)
			if err != nil {
				return nil, err
			}
			out.WriteString(text)
		}
		out.WriteByte('\n')
	}
	return out.Bytes(), nil
}
