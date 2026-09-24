package recorder

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/grafov/m3u8"
)

const (
	segmentDownloaders = 4
	maxPendingSegments = 256
)

type segmentJob struct {
	segment *m3u8.MediaSegment
	path    string
	started bool
	ready   bool
	err     error
}

type playlistUpdate struct {
	media *m3u8.MediaPlaylist
	err   error
}

// Each downloader owns its response buffer. The shared HTTP client is safe for
// concurrent requests; sequence state and the output writer have one owner.
func (w *trackWorker) downloader() *trackWorker {
	window := w.retryWindow
	if window <= 0 {
		window = minStallWindow
	}
	return &trackWorker{app: w.app, username: w.username, name: w.name,
		url: w.url, referer: w.referer, retryWindow: window, retryInterval: w.retryInterval}
}

// collect keeps discovering URLs during failed/slow downloads. Complete bodies
// are spooled to disk and committed strictly in sequence; an unsuccessful body
// can never advance the output cursor or displace the selected quality.
func (w *trackWorker) collect(parent context.Context, initial *m3u8.MediaPlaylist, start int, events chan<- trackEvent, poll time.Duration) (captureErr error) {
	if w.retryWindow <= 0 {
		w.retryWindow = minStallWindow
	}
	segments, err := playlistSegments(initial, start)
	if err != nil {
		return err
	}
	if len(segments) > 0 {
		if err := w.writeInitMap(parent, segments[0].Map); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(parent)
	spool, err := os.MkdirTemp("", "recd-pending-*")
	if err != nil {
		cancel()
		return fmt.Errorf("create segment spool: %w", err)
	}
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait(); os.RemoveAll(spool) }()
	jobs := make(chan *segmentJob)
	finished := make(chan *segmentJob, segmentDownloaders)
	updates := make(chan playlistUpdate, 8)
	for range segmentDownloaders {
		d := w.downloader()
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job := <-jobs:
					segmentURL, err := resolveURL(d.url, job.segment.URI)
					if err == nil {
						var body []byte
						body, err = d.downloadWithRetry(ctx, d.name+" segment", segmentURL)
						if err == nil {
							err = os.WriteFile(job.path, body, 0600)
							if err != nil {
								_ = os.Remove(job.path)
							}
						}
					}
					// Return a separate value: the coordinator may inspect jobs
					// while a worker owns the download result.
					result := segmentJob{segment: job.segment, path: job.path, err: err}
					select {
					case finished <- &result:
					case <-ctx.Done():
					}
				}
			}
		}()
	}
	d := w.downloader()
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			if waitFor(ctx, poll) != nil {
				return
			}
			media, err := d.fetchPlaylist(ctx)
			select {
			case updates <- playlistUpdate{media, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	pending := make(map[uint64]*segmentJob)
	var next uint64
	var newest *m3u8.MediaSegment
	var gapSince time.Time
	defer func() {
		cancel()
		workers.Wait()
		// The result channel has room for all in-flight workers. Preserve the
		// contiguous bodies that completed just as shutdown was requested.
		for len(finished) > 0 {
			result := <-finished
			if job := pending[result.segment.SeqId]; job != nil {
				job.ready, job.err = true, result.err
			}
		}
		if errors.Is(captureErr, context.Canceled) || errors.Is(captureErr, context.DeadlineExceeded) {
			for _, job := range pending {
				if !job.ready && job.started {
					if _, err := os.Stat(job.path); err == nil {
						job.ready = true
					}
				}
			}
			for job := pending[next]; job != nil && job.ready && job.err == nil; job = pending[next] {
				if job.segment.Discontinuity {
					break
				}
				if job.segment.Map != nil {
					initURL, _ := resolveURL(w.url, job.segment.Map.URI)
					if initURL != w.initURL {
						break
					}
				}
				body, err := os.ReadFile(job.path)
				if err != nil {
					break
				}
				segmentURL, _ := resolveURL(w.url, job.segment.URI)
				if err := w.appendSegment(job.segment, body, segmentURL); err != nil {
					captureErr = err
					break
				}
				delete(pending, next)
				next++
			}
		}
		if len(pending) > 0 {
			w.app.Logger.Warn("recording stopped with unresolved segments", "username", w.username, "track", w.name, "next_sequence", next, "pending", len(pending), "error", captureErr)
		}
	}()
	window := w.downloader().retryWindow
	w.lastProgress = time.Now()
	add := func(segment *m3u8.MediaSegment) error {
		if len(pending) >= maxPendingSegments {
			return fmt.Errorf("%s segment recovery backlog exceeded %d", w.name, maxPendingSegments)
		}
		pending[segment.SeqId] = &segmentJob{segment: segment, path: filepath.Join(spool, strconv.FormatUint(segment.SeqId, 10))}
		return nil
	}
	ingest := func(media *m3u8.MediaPlaylist, start int) error {
		segments, err := playlistSegments(media, start)
		if err != nil {
			return err
		}
		w.targetDuration = media.TargetDuration
		for _, segment := range segments {
			if newest == nil {
				next = segment.SeqId
			}
			if segment.SeqId < next {
				continue
			}
			if _, exists := pending[segment.SeqId]; exists {
				continue
			}
			if newest != nil && segment.SeqId > newest.SeqId+1 {
				missing := segment.SeqId - newest.SeqId - 1
				if missing > maxPendingSegments {
					return &requestError{err: fmt.Errorf("%s unrecoverable sequence gap: %d missing segments", w.name, missing)}
				}
				w.app.Logger.Warn("HLS sequence gap; scheduling recovery", "username", w.username, "track", w.name, "first", newest.SeqId+1, "missing", missing)
				for seq := newest.SeqId + 1; seq < segment.SeqId; seq++ {
					if recovered := recoverSegment(newest, segment, seq); recovered != nil {
						if err := add(recovered); err != nil {
							return err
						}
					}
				}
			}
			if err := add(segment); err != nil {
				return err
			}
			if newest == nil || segment.SeqId > newest.SeqId {
				newest = segment
			}
		}
		// Detect timestamp-confirmed encoder resets without treating stale CDN
		// windows as new streams. processSegments already implements this check.
		if len(segments) > 0 && w.haveLastSeq && segments[len(segments)-1].SeqId < w.lastSeq {
			return w.processSegments(ctx, segments)
		}
		return nil
	}
	if err := ingest(initial, start); err != nil {
		return err
	}
	ticker := time.NewTicker(min(poll, 100*time.Millisecond))
	defer ticker.Stop()
	for {
		// Commit only contiguous complete media, regardless of completion order.
		for job := pending[next]; job != nil && job.ready; job = pending[next] {
			if job.err != nil {
				return fmt.Errorf("%s missing segment seq %d after retries: %w", w.name, next, job.err)
			}
			if job.segment.Discontinuity && w.haveLastSeq {
				return &requestError{err: fmt.Errorf("%s discontinuity at sequence %d", w.name, next)}
			}
			if err := w.writeInitMap(ctx, job.segment.Map); err != nil {
				return err
			}
			body, err := os.ReadFile(job.path)
			if err != nil {
				return fmt.Errorf("read recovered segment: %w", err)
			}
			segmentURL, _ := resolveURL(w.url, job.segment.URI)
			if err := w.appendSegment(job.segment, body, segmentURL); err != nil {
				return err
			}
			if err := os.Remove(job.path); err != nil {
				return err
			}
			delete(pending, next)
			next++
		}
		w.recovering = len(pending) > 0
		if err := w.sendProgress(ctx, events); err != nil {
			return err
		}
		if newest != nil && next <= newest.SeqId && pending[next] == nil {
			if gapSince.IsZero() {
				gapSince = time.Now()
			}
			if time.Since(gapSince) >= window {
				return &requestError{err: fmt.Errorf("%s missing segment seq %d: URI unavailable after recovery window", w.name, next)}
			}
		} else {
			gapSince = time.Time{}
		}
		if len(pending) == 0 && time.Since(w.lastProgress) >= max(window, durationFromSeconds(3*w.targetDuration)) {
			return &requestError{err: fmt.Errorf("%s playlist made no media progress for %s", w.name, window)}
		}
		// Select the earliest unscheduled job. A blocked job occupies at most
		// one worker, leaving the other workers to rescue newer CDN objects.
		var dispatch *segmentJob
		if newest != nil {
			for seq := next; seq <= newest.SeqId; seq++ {
				if job := pending[seq]; job != nil && !job.started {
					dispatch = job
					break
				}
			}
		}
		var queue chan *segmentJob
		if dispatch != nil {
			queue = jobs
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case queue <- dispatch:
			dispatch.started = true
		case result := <-finished:
			job := pending[result.segment.SeqId]
			job.err, job.ready = result.err, true
		case update := <-updates:
			if update.err != nil {
				return update.err
			}
			if err := ingest(update.media, 0); err != nil {
				return err
			}
		case <-ticker.C:
		}
	}
}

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
