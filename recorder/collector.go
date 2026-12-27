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
	"sync/atomic"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

const (
	segmentDownloaders = 4
	maxPendingSegments = 256
)

// Shared across channels. The normal in-order path never reserves disk.
var pendingBytes atomic.Int64

const maxSpoolBytes = 256 << 20

type segmentJob struct {
	segment                 *m3u8.MediaSegment
	latestURL               atomic.Pointer[string]
	successor               atomic.Bool
	retired                 atomic.Bool
	ctx                     context.Context
	cancel                  context.CancelFunc
	guessed, started, ready bool
	path                    string
	body                    []byte
	release                 chan struct{}
	err                     error
}
type downloadResult struct {
	job     *segmentJob
	body    []byte
	release chan struct{}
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
	return &trackWorker{
		app: w.app, username: w.username, name: w.name,
		owner: w.owner, master: w.master, strictMedia: w.strictMedia,
		url: w.url, referer: w.referer,
		retryWindow: window, retryInterval: w.retryInterval,
	}
}

// Downloaders lend their buffer until the coordinator writes it or spills it
// to disk. Only out-of-order results need a temporary file.
func (w *trackWorker) downloadLoop(ctx context.Context, jobs <-chan *segmentJob, finished chan<- downloadResult) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			body, err := w.downloadSegment(job.ctx, job)
			release := make(chan struct{})
			finished <- downloadResult{job, body, release, err}
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *trackWorker) collect(parent context.Context, initial *m3u8.MediaPlaylist, start int, events chan<- trackEvent, poll time.Duration) (captureErr error) {
	if w.retryWindow <= 0 {
		w.retryWindow = minStallWindow
	}
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	jobs := make(chan *segmentJob)
	finished := make(chan downloadResult, segmentDownloaders)
	updates := make(chan playlistUpdate, 1)
	pending := make(map[uint64]*segmentJob)
	var newest *m3u8.MediaSegment
	var next uint64
	var spool string
	var spooled int64
	var downloaded, discarded uint64
	var gapSince time.Time
	var gapSeq uint64
	closed := initial.Closed
	w.lastProgress = time.Now()
	add := func(seg *m3u8.MediaSegment, guessed bool) error {
		if len(pending) >= maxPendingSegments {
			return fmt.Errorf("%s recovery backlog exceeded %d", w.name, maxPendingSegments)
		}
		jobCtx, stop := context.WithCancel(ctx)
		pending[seg.SeqId] = &segmentJob{segment: seg, ctx: jobCtx, cancel: stop, guessed: guessed}
		return nil
	}
	ingest := func(media *m3u8.MediaPlaylist, start int) error {
		segments, err := playlistSegments(media, start)
		if err != nil {
			return err
		}
		w.targetDuration = float64(media.TargetDuration)
		if len(segments) > 0 {
			for seq, j := range pending {
				if seq < segments[0].SeqId {
					j.retired.Store(true)
				}
			}
		}
		if len(segments) > 0 && w.haveLastSeq {
			last := segments[len(segments)-1]
			if last.SeqId < w.lastSeq {
				if !last.ProgramDateTime.IsZero() && !w.mediaEnd.IsZero() && !last.ProgramDateTime.Before(w.mediaEnd) {
					return &requestError{err: fmt.Errorf("%s media sequence moved backwards", w.name)}
				}
				return nil
			}
		}
		for _, seg := range segments {
			if newest == nil {
				next = seg.SeqId
				if w.haveLastSeq {
					next = w.lastSeq + 1
				}
			}
			if seg.SeqId < next {
				continue
			}
			if old := pending[seg.SeqId]; old != nil {
				if !old.guessed && (old.started || old.segment.URI == seg.URI) {
					// Rotating signed URLs must not restart a slow but healthy transfer.
					// A retry can use the newest URL within the original time budget.
					sameMap := old.segment.Map == seg.Map || (old.segment.Map != nil && seg.Map != nil && *old.segment.Map == *seg.Map)
					if old.started && !old.ready && sameMap && seg.URI != old.segment.URI && seg.ProgramDateTime.Equal(old.segment.ProgramDateTime) && seg.Duration == old.segment.Duration && !seg.Discontinuity {
						if uri, e := resolveURL(w.url, seg.URI); e == nil {
							old.latestURL.Store(&uri)
						}
					}
					if seg.Discontinuity && !old.segment.Discontinuity {
						return &requestError{err: fmt.Errorf("%s discontinuity at pending sequence %d", w.name, seg.SeqId)}
					}
					continue
				}
				old.cancel()
				if old.path != "" {
					n := fileSize(old.path)
					spooled -= n
					pendingBytes.Add(-n)
					if err := os.Remove(old.path); err != nil {
						return err
					}
				}
				delete(pending, seg.SeqId)
			}
			if newest != nil && seg.SeqId > newest.SeqId+1 {
				if seg.SeqId-newest.SeqId > maxPendingSegments {
					return &requestError{err: fmt.Errorf("%s unrecoverable sequence gap", w.name)}
				}
				for seq := newest.SeqId + 1; seq < seg.SeqId; seq++ {
					if recovered := recoverSegment(newest, seg, seq); recovered != nil {
						if err := add(recovered, true); err != nil {
							return err
						}
					}
				}
			}
			if err := add(seg, false); err != nil {
				return err
			}
			if newest == nil || seg.SeqId >= newest.SeqId {
				newest = seg
			}
		}
		closed = media.Closed
		if closed && newest != nil && !newest.ProgramDateTime.IsZero() {
			end := newest.ProgramDateTime.Add(durationFromSeconds(newest.Duration))
			w.terminal.Store(&end)
		}
		return nil
	}
	// No worker can have more than one outstanding result, even on cancellation.
	accept := func(r downloadResult) error {
		j := r.job
		if pending[j.segment.SeqId] != j {
			close(r.release)
			return nil
		}
		j.ready, j.err = true, r.err
		if r.err == nil {
			downloaded++
		}
		if prev := pending[j.segment.SeqId-1]; r.err == nil && w.peer != nil && canBridge(prev, j) {
			prev.successor.Store(true)
		}
		if j.segment.SeqId == next || ctx.Err() != nil {
			j.body, j.release = r.body, r.release
			return nil
		}
		defer close(r.release)
		if r.err != nil {
			return nil
		}
		if spooled+int64(len(r.body)) > 64<<20 {
			return fmt.Errorf("%s recovery spool exceeds 64 MiB", w.name)
		}
		var err error
		if spool == "" {
			spool, err = os.MkdirTemp("", "recd-pending-*")
			if err != nil {
				return err
			}
		}
		j.path = filepath.Join(spool, strconv.FormatUint(j.segment.SeqId, 10))
		n := int64(len(r.body))
		if pendingBytes.Add(n) > maxSpoolBytes {
			pendingBytes.Add(-n)
			return fmt.Errorf("shared recovery spool exceeds 256 MiB")
		}
		spooled += n
		if err = os.WriteFile(j.path, r.body, 0600); err != nil {
			return err
		}

		return nil
	}
	// Keep discovering and downloading segments even while the supervisor
	// holds the next write for A/V alignment or file rotation.
	service := func(gate <-chan struct{}, timeout <-chan time.Time) (bool, error) {
		var dispatch *segmentJob
		for _, j := range pending {
			if !j.started && (dispatch == nil || j.segment.SeqId < dispatch.segment.SeqId) {
				dispatch = j
			}
		}
		var queue chan *segmentJob
		if dispatch != nil {
			queue = jobs
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case queue <- dispatch:
			dispatch.started = true
		case result := <-finished:
			if err := accept(result); err != nil {
				return false, err
			}
		case update := <-updates:
			if update.err != nil {
				return false, update.err
			}
			if err := ingest(update.media, 0); err != nil {
				return false, err
			}
		case <-gate:
			return true, nil
		case <-timeout:
		}
		return false, nil
	}
	discard := func(j *segmentJob) error {
		discarded++
		if j.path != "" {
			n := fileSize(j.path)
			if err := os.Remove(j.path); err != nil {
				return err
			}
			spooled -= n
			pendingBytes.Add(-n)
		}
		if j.release != nil {
			close(j.release)
		}
		j.cancel()
		delete(pending, next)
		next++
		return nil
	}
	commit := func() error {
		for j := pending[next]; j != nil && j.ready; j = pending[next] {
			if j.err != nil {
				var failure *requestError
				if w.peer != nil && errors.As(j.err, &failure) && failure.missing {
					// A 410 may finish before the next in-flight download.
					after := pending[next+1]
					if after != nil && !after.ready && ctx.Err() == nil {
						return nil
					}
					if !canBridge(j, after) {
						return fmt.Errorf("%s missing segment seq %d without a continuous successor: %w", w.name, next, j.err)
					}
					w.app.Logger.Warn("missing fragment, retaining later media with original timestamps",
						"username", w.username, "track", w.name, "sequence", next,
						"duration", j.segment.Duration, "startup", !w.haveLastSeq, "error", j.err)
					if err := discard(j); err != nil {
						return err
					}
					continue
				}
				return fmt.Errorf("%s missing segment seq %d after retries: %w", w.name, next, j.err)
			}
			if j.segment.Discontinuity && w.haveLastSeq {
				return &requestError{err: fmt.Errorf("%s discontinuity at sequence %d", w.name, next)}
			}
			if err := w.writeInitMap(ctx, j.segment.Map); err != nil {
				return err
			}
			if (w.rotate || (w.peer != nil && !w.haveLastSeq)) && ctx.Err() == nil {
				gate := &writeGate{release: make(chan struct{}), start: j.segment.ProgramDateTime}
				events <- trackEvent{gate: gate, progress: &trackProgress{name: w.name, duration: w.duration, size: w.size, mediaEnd: w.mediaEnd}}
				for {
					released, err := service(gate.release, nil)
					if err != nil {
						// The supervisor owns the writers until it releases this gate.
						// Wake it on failure even when the peer is still retrying.
						if ctx.Err() == nil {
							events <- trackEvent{err: err}
						}
						<-gate.release
						return err
					}
					if released {
						break
					}
				}
				if pending[next] != j {
					// An explicit descriptor replaced the guess during the wait.
					if j.release != nil {
						close(j.release)
					}
					continue
				}
				if gate.skip {
					if err := discard(j); err != nil {
						return err
					}
					continue
				}
			}
			body := j.body
			if j.path != "" {
				var err error
				body, err = os.ReadFile(j.path)
				if err != nil {
					return err
				}
				if err = os.Remove(j.path); err != nil {
					return err
				}
				spooled -= int64(len(body))
				pendingBytes.Add(-int64(len(body)))
			}
			uri, _ := resolveURL(w.url, j.segment.URI)
			// A terminal playlist fixes the peer's last possible timestamp. This
			// also applies to the cancellation drain and recordings without rotation.
			if w.peer != nil {
				if end := w.peer.terminal.Load(); end != nil {
					start := j.segment.ProgramDateTime
					if start.IsZero() {
						start = w.mediaEnd
					}
					if start.Add(durationFromSeconds(j.segment.Duration)).After(end.Add(maxInitialAVOffset)) {
						return &requestError{err: fmt.Errorf("%s sequence %d exceeds end of %s track", w.name, next, w.peer.name)}
					}
				}
			}
			if err := w.appendSegment(j.segment, body, uri); err != nil {
				return err
			}
			if j.release != nil {
				close(j.release)
			}
			j.cancel()
			delete(pending, next)
			next++
		}
		return nil
	}
	defer func() {
		cancel()
		workers.Wait()
		if errors.Is(captureErr, context.Canceled) || errors.Is(captureErr, context.DeadlineExceeded) {
			for len(finished) > 0 {
				_ = accept(<-finished)
			}
			if err := commit(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				captureErr = err
			}
		}
		if spool != "" {
			_ = os.RemoveAll(spool)
			pendingBytes.Add(-spooled)
		}
	}()
	if err := ingest(initial, start); err != nil {
		return err
	}
	if j := pending[next]; j != nil {
		w.strictMedia = w.strictMedia || (w.owner != nil && j.segment.Map != nil)
		if err := w.writeInitMap(ctx, j.segment.Map); err != nil {
			return err
		}
	}
	for range segmentDownloaders {
		d := w.downloader()
		workers.Go(func() { d.downloadLoop(ctx, jobs, finished) })
	}
	if !closed {
		d := w.downloader()
		workers.Go(func() { d.pollPlaylists(ctx, initial, updates, poll) })
	}
	timer := time.NewTimer(w.retryWindow)
	defer timer.Stop()
	var previous trackProgress
	lastReport := time.Now()
	for {
		if err := commit(); err != nil {
			return err
		}
		w.recovering = len(pending) > 0
		if time.Since(lastReport) >= time.Minute {
			w.app.Logger.Info("recording progress", "username", w.username, "track", w.name,
				"duration", durationFromSeconds(w.duration), "bytes", w.size,
				"committed", w.segmentsWritten, "pending", len(pending), "buffered_bytes", spooled,
				"downloaded_total", downloaded, "skipped_total", discarded)
			lastReport = time.Now()
		}
		progress := trackProgress{w.name, w.duration, w.size, w.mediaEnd, w.targetDuration, w.recovering}
		if progress != previous {
			if err := w.sendProgress(ctx, events); err != nil {
				return err
			}
			previous = progress
		}
		if closed && len(pending) == 0 {
			return nil
		}
		var timeout <-chan time.Time
		if pending[next] == nil {
			deadline := w.lastProgress.Add(max(w.retryWindow, durationFromSeconds(3*w.targetDuration)))
			if len(pending) > 0 {
				if gapSince.IsZero() || gapSeq != next {
					gapSince = time.Now()
					gapSeq = next
				}
				deadline = gapSince.Add(w.retryWindow)
			}
			if time.Until(deadline) <= 0 {
				if len(pending) > 0 {
					return &requestError{err: fmt.Errorf("%s missing segment seq %d: URI unavailable after recovery window", w.name, next)}
				}
				return &requestError{err: fmt.Errorf("%s playlist made no media progress", w.name)}
			}
			timer.Reset(time.Until(deadline))
			timeout = timer.C
		}
		if _, err := service(nil, timeout); err != nil {
			return err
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
