package recorder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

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

const maxPendingSegments = 256

// A single goroutine owns each collector. Only immutable job data and
// explicitly atomic fields are shared with network workers.
type collector struct {
	w                     *trackWorker
	ctx                   context.Context
	events                chan<- trackEvent
	jobs                  chan *segmentJob
	finished              chan downloadResult
	updates               chan playlistUpdate
	failed                chan error
	pending               map[uint64]*segmentJob
	newest                *m3u8.MediaSegment
	next                  uint64
	spool                 string
	spooled               int64
	downloaded, discarded uint64
	closed                bool
}

// Keep discovering and downloading segments even while the supervisor
// holds the next write for A/V alignment or file rotation.
func (c *collector) service(gate <-chan struct{}, timeout <-chan time.Time) (bool, error) {
	var dispatch *segmentJob
	for _, j := range c.pending {
		if !j.started && (dispatch == nil || j.segment.SeqId < dispatch.segment.SeqId) {
			dispatch = j
		}
	}
	var queue chan *segmentJob
	if dispatch != nil {
		queue = c.jobs
	}
	select {
	case <-c.ctx.Done():
		return false, c.ctx.Err()
	case err := <-c.failed:
		return false, err
	case queue <- dispatch:
		dispatch.started = true
	case result := <-c.finished:
		if err := c.accept(result); err != nil {
			return false, err
		}
	case update := <-c.updates:
		if update.err != nil {
			return false, update.err
		}
		if err := c.ingest(update.media, 0); err != nil {
			return false, err
		}
	case <-gate:
		return true, nil
	case <-timeout:
	}
	return false, nil
}

func (w *trackWorker) collect(parent context.Context, initial *m3u8.MediaPlaylist, start int, events chan<- trackEvent, poll time.Duration) (captureErr error) {
	if w.retryWindow <= 0 {
		w.retryWindow = minStallWindow
	}
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	c := &collector{
		w: w, ctx: ctx, events: events,
		jobs:     make(chan *segmentJob),
		finished: make(chan downloadResult, w.app.Workers),
		updates:  make(chan playlistUpdate, 1),
		failed:   make(chan error, 1),
		pending:  make(map[uint64]*segmentJob),
	}
	var gapSince time.Time
	var gapSeq uint64
	c.closed = initial.Closed
	w.lastProgress = time.Now()

	defer func() {
		cancel()
		workers.Wait()
		defer func() { w.app.Pending.Add(-int64(len(c.pending))) }()
		if errors.Is(captureErr, context.Canceled) || errors.Is(captureErr, context.DeadlineExceeded) {
			for len(c.finished) > 0 {
				_ = c.accept(<-c.finished)
			}
			if err := c.commit(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				captureErr = err
			}
		}
		if c.spool != "" {
			_ = os.RemoveAll(c.spool)
			w.app.Spool.Add(-c.spooled)
		}
	}()
	if err := c.ingest(initial, start); err != nil {
		return err
	}
	if j := c.pending[c.next]; j != nil {
		w.strictMedia = w.strictMedia || (w.owner != nil && j.segment.Map != nil)
		if err := w.writeInitMap(ctx, j.segment.Map); err != nil {
			return err
		}
	}
	launch := func(fn func()) {
		workers.Go(func() {
			if err := guardWorker(fn); err != nil {
				select {
				case c.failed <- err:
				case <-ctx.Done():
				}
			}
		})
	}
	for range w.app.Workers {
		d := w.downloader()
		launch(func() { d.downloadLoop(ctx, c.jobs, c.finished) })
	}
	if !c.closed {
		d := w.downloader()
		launch(func() { d.pollPlaylists(ctx, initial, c.updates, poll) })
	}
	timer := time.NewTimer(w.retryWindow)
	defer timer.Stop()
	var previous trackProgress
	lastReport := time.Now()
	for {
		if err := c.commit(); err != nil {
			return err
		}
		w.recovering = len(c.pending) > 0
		if time.Since(lastReport) >= time.Minute {
			w.app.Logger.Info("recording progress", "username", w.username, "track", w.name,
				"duration", durationFromSeconds(w.duration), "bytes", w.size,
				"committed", w.segmentsWritten, "pending", len(c.pending), "buffered_bytes", c.spooled,
				"downloaded_total", c.downloaded, "skipped_total", c.discarded)
			lastReport = time.Now()
		}
		progress := trackProgress{w.name, w.duration, w.size, w.mediaEnd, w.targetDuration, w.recovering}
		if progress != previous {
			if err := w.sendProgress(ctx, events); err != nil {
				return err
			}
			previous = progress
		}
		if c.closed && len(c.pending) == 0 {
			return nil
		}
		var timeout <-chan time.Time
		if c.pending[c.next] == nil {
			deadline := w.lastProgress.Add(max(w.retryWindow, durationFromSeconds(3*w.targetDuration)))
			if len(c.pending) > 0 {
				if gapSince.IsZero() || gapSeq != c.next {
					gapSince = time.Now()
					gapSeq = c.next
				}
				deadline = gapSince.Add(w.retryWindow)
			}
			if time.Until(deadline) <= 0 {
				if len(c.pending) > 0 {
					return &requestError{err: fmt.Errorf("%s missing segment seq %d: URI unavailable after recovery window", w.name, c.next)}
				}
				return &requestError{err: fmt.Errorf("%s playlist made no media progress", w.name)}
			}
			timer.Reset(time.Until(deadline))
			timeout = timer.C
		}
		if _, err := c.service(nil, timeout); err != nil {
			return err
		}
	}
}
