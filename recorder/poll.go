package recorder

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

// Request the next complete segment, never partial fragments. If a CDN
// rejects delivery directives or ignores them, fall back to ordinary reloads.
func (w *trackWorker) pollPlaylists(ctx context.Context, last *m3u8.MediaPlaylist, out chan<- playlistUpdate, poll time.Duration) {
	base := w.url
	blocking := true
	for !last.Closed {
		w.url = base
		block := blocking && last.ServerControl != nil && last.ServerControl.CanBlockReload && last.Count() > 0
		next := last.SeqNo + uint64(last.Count())
		if block {
			u, err := url.Parse(base)
			if err != nil {
				return
			}
			q := u.Query()
			q.Set("_HLS_msn", strconv.FormatUint(next, 10))
			u.RawQuery = q.Encode()
			w.url = u.String()
		} else if waitFor(ctx, poll) != nil {
			return
		}
		// Leave enough time for ordinary polling if a server advertises
		// blocking reload but doesn't actually implement it.
		fetchCtx := ctx
		var cancel context.CancelFunc
		if block {
			fetchCtx, cancel = context.WithTimeout(ctx, max(3*time.Second, time.Duration(last.TargetDuration)*3*time.Second))
		}
		media, err := w.fetchPlaylist(fetchCtx)
		if cancel != nil {
			cancel()
		}
		if ctx.Err() != nil {
			return
		}
		if block && (err != nil || media.SeqNo+uint64(media.Count()) <= next) {
			blocking = false
			if err != nil {
				continue
			}
		}
		if err != nil {
			if fresh := w.refreshedPlaylist(ctx, base, err); fresh != nil {
				if !continuousWindow(last, fresh) {
					err = &requestError{err: errors.New("refreshed playlist has incompatible timeline")}
				} else {
					base = w.url
					media, err = fresh, nil
					blocking = false
				}
			}
		}
		select {
		case out <- playlistUpdate{media, err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
		last = media
	}
}

// A denial is never retried against the same URL. Use only a newer public
// source that selected the same rendition on the same origin.
func (w *trackWorker) refreshedPlaylist(ctx context.Context, base string, cause error) *m3u8.MediaPlaylist {
	var failure *requestError
	if w.owner == nil || !errors.As(cause, &failure) || (!failure.denied && !failure.missing) {
		return nil
	}
	master := w.owner.latest.Load()
	if master == nil || *master == w.master {
		return nil
	}
	w.master = *master
	video, audio, err := fetchAndSelectStreams(ctx, w.app, w.master, w.owner.cfg)
	if err != nil {
		return nil
	}
	candidate := video
	if w.name == "audio" {
		candidate = audio
	}
	old, err := url.Parse(base)
	if err != nil {
		return nil
	}
	fresh, err := url.Parse(candidate)
	if err != nil || candidate == base || old.Scheme != fresh.Scheme || old.Host != fresh.Host || old.Path != fresh.Path {
		return nil
	}
	w.url = candidate
	media, err := w.fetchPlaylist(ctx)
	if err != nil {
		return nil
	}
	return media
}

func continuousWindow(before, after *m3u8.MediaPlaylist) bool {
	var last *m3u8.MediaSegment
	for seg := range before.AllSegments() {
		last = seg
	}
	if last == nil || last.ProgramDateTime.IsZero() {
		return false
	}
	for seg := range after.AllSegments() {
		if seg.SeqId == last.SeqId {
			return seg.ProgramDateTime.Equal(last.ProgramDateTime)
		}
		if seg.SeqId > last.SeqId {
			delta := seg.ProgramDateTime.Sub(last.ProgramDateTime.Add(durationFromSeconds(last.Duration)))
			return seg.SeqId == last.SeqId+1 && delta.Abs() < 100*time.Millisecond && !seg.Discontinuity
		}
	}
	return false
}

func (w *trackWorker) downloadSegment(ctx context.Context, job *segmentJob) ([]byte, error) {
	seg := job.segment
	uri, err := resolveURL(w.url, seg.URI)
	if err != nil {
		return nil, err
	}
	check := func(data []byte) error { return validateMedia(data, false, w.strictMedia) }
	replacement := func(url string) ([]byte, error) {
		return w.downloadChecked(ctx, job, w.name+" segment", func() string { return url }, check)
	}
	body, err := w.downloadChecked(ctx, job, w.name+" segment", func() string {
		if latest := job.latestURL.Load(); latest != nil {
			uri = *latest
		}
		return uri
	}, check)
	if err == nil || seg.ProgramDateTime.IsZero() {
		return body, err
	}
	// A signed link may have expired during the in-flight request.
	// Try an already advertised replacement once before refreshing the master.
	var failure *requestError
	if latest := job.latestURL.Load(); latest != nil && *latest != uri && errors.As(err, &failure) && (failure.denied || failure.missing) {
		return replacement(*latest)
	}
	refresh := w.downloader()
	media := refresh.refreshedPlaylist(ctx, w.url, err)
	if media == nil {
		return nil, err
	}
	candidates, _ := playlistSegments(media, 0)
	for _, alt := range candidates {
		if alt.SeqId != seg.SeqId || !alt.ProgramDateTime.Equal(seg.ProgramDateTime) || alt.Discontinuity || alt.Map == nil || seg.Map == nil || *alt.Map != *seg.Map {
			continue
		}
		next, e := resolveURL(refresh.url, alt.URI)
		if e == nil && next != uri {
			return replacement(next)
		}
	}
	return nil, err
}
