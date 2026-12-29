package recorder

import (
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

var numberedSegment = regexp.MustCompile(`^(.*\/)?(seg_[0-9]+_)([0-9]+)(_(?:video|audio)_[A-Za-z0-9_]+\.m4s)$`)

// Only reconstruct the observed CDN's explicit sequence-number naming scheme
// when BOTH neighbors prove the same path, rendition, session and map. Never
// substitute another quality, infer opaque URLs, or cross an encoder boundary.
func recoverSegment(before, after *m3u8.MediaSegment, seq uint64) *m3u8.MediaSegment {
	if after.Discontinuity || before.Map == nil || after.Map == nil || *before.Map != *after.Map ||
		before.ProgramDateTime.IsZero() || after.ProgramDateTime.IsZero() {
		return nil
	}
	a, err := url.Parse(before.URI)
	if err != nil {
		return nil
	}
	b, err := url.Parse(after.URI)
	if err != nil {
		return nil
	}
	x, y := numberedSegment.FindStringSubmatch(a.Path), numberedSegment.FindStringSubmatch(b.Path)
	if x == nil || y == nil || x[1] != y[1] || x[2] != y[2] || x[4] != y[4] ||
		x[3] != strconv.FormatUint(before.SeqId, 10) || y[3] != strconv.FormatUint(after.SeqId, 10) {
		return nil
	}
	a.Path, b.Path = "", ""
	if a.String() != b.String() {
		return nil
	}
	if seq <= before.SeqId || seq >= after.SeqId {
		return nil
	}
	duration := after.ProgramDateTime.Sub(before.ProgramDateTime).Seconds() / float64(after.SeqId-before.SeqId)
	if duration <= 0 || duration > 10 {
		return nil
	}
	a.Path = x[1] + x[2] + strconv.FormatUint(seq, 10) + x[4]
	copy := *before
	copy.SeqId, copy.URI, copy.Duration, copy.Discontinuity = seq, a.String(), duration, false
	copy.ProgramDateTime = before.ProgramDateTime.Add(durationFromSeconds(float64(seq-before.SeqId) * duration))
	return &copy
}

// Only bridge a known hole between explicit, timed fragments of the same
// fMP4 rendition. Never infer continuity from sequence numbers alone.
func canBridge(before, after *segmentJob) bool {
	if before == nil || after == nil || !after.ready || after.err != nil || before.guessed || after.guessed {
		return false
	}
	a, b := before.segment, after.segment
	return a.Map != nil && b.Map != nil && *a.Map == *b.Map && !a.Discontinuity && !b.Discontinuity &&
		!a.ProgramDateTime.IsZero() && !b.ProgramDateTime.IsZero() &&
		b.ProgramDateTime.Sub(a.ProgramDateTime.Add(durationFromSeconds(a.Duration))).Abs() < 100*time.Millisecond
}
