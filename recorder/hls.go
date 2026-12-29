package recorder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"recd/config"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

const maxResponseBodyBytes = 16 << 20
const maxReusableBuffer = 2 << 20

// requestError tells the monitor to obtain a fresh room session quickly.
type requestError struct {
	err          error
	retrySameURL bool
	missing      bool
	denied       bool
}

func (e *requestError) Error() string { return e.err.Error() }
func (e *requestError) Unwrap() error { return e.err }

type trackWorker struct {
	app      *config.AppContext
	username string
	name     string
	url      string
	referer  string
	writer   io.Writer

	bodyBuf     bytes.Buffer
	strictMedia bool
	initData    []byte
	rotate      bool
	terminal    atomic.Pointer[time.Time]
	peer        *trackWorker
	owner       *Recorder
	master      string

	lastSeq         uint64
	haveLastSeq     bool
	initURL         string
	initHash        [sha256.Size]byte
	haveInitHash    bool
	duration        float64
	size            int64
	mediaStart      time.Time
	mediaEnd        time.Time
	targetDuration  float64
	segmentsWritten uint64
	lastProgress    time.Time
	retryWindow     time.Duration
	retryInterval   time.Duration
	recovering      bool
}

type trackProgress struct {
	name           string
	duration       float64
	size           int64
	mediaEnd       time.Time
	targetDuration float64
	recovering     bool
}

type writeGate struct {
	release chan struct{}
	start   time.Time
	skip    bool
}

type trackEvent struct {
	gate     *writeGate
	progress *trackProgress
	err      error
	done     bool
}

func fetchAndSelectStreams(ctx context.Context, app *config.AppContext, hlsSource string, cfg config.ChannelConfig) (string, string, error) {
	referer := fmt.Sprintf("https://chaturbate.com/%s/", cfg.Username)
	body, err := fetchHTTPBytes(ctx, app, referer, "master playlist", hlsSource)
	if err != nil {
		return "", "", err
	}

	playlist, listType, err := m3u8.DecodeFrom(bytes.NewReader(body), true)
	if err != nil {
		return "", "", fmt.Errorf("parse master playlist: %w", err)
	}
	if listType != m3u8.MASTER {
		return "", "", fmt.Errorf("expected master playlist, got %v", listType)
	}

	best := selectVariant(playlist.(*m3u8.MasterPlaylist), cfg.Resolution, cfg.Framerate)
	if best == nil {
		return "", "", fmt.Errorf("no video variant found")
	}
	videoURL, err := resolveURL(hlsSource, best.URI)
	if err != nil {
		return "", "", fmt.Errorf("resolve video playlist URI: %w", err)
	}

	for _, alt := range best.Alternatives {
		if alt == nil || alt.Type != "AUDIO" || alt.GroupId != best.Audio || alt.URI == "" {
			continue
		}
		audioURL, err := resolveURL(hlsSource, alt.URI)
		if err != nil {
			return "", "", fmt.Errorf("resolve audio playlist URI: %w", err)
		}
		app.Logger.Debug("HLS streams selected",
			"username", cfg.Username,
			"resolution", best.Resolution,
			"framerate", best.FrameRate,
			"bandwidth", best.Bandwidth,
			"video", safeURL(videoURL),
			"audio", safeURL(audioURL),
		)
		return videoURL, audioURL, nil
	}

	app.Logger.Debug("HLS stream selected without separate audio",
		"username", cfg.Username,
		"resolution", best.Resolution,
		"framerate", best.FrameRate,
		"bandwidth", best.Bandwidth,
		"video", safeURL(videoURL),
	)
	return videoURL, "", nil
}

func selectVariant(master *m3u8.MasterPlaylist, targetHeight, targetFramerate int) *m3u8.Variant {
	var best *m3u8.Variant
	var fallback *m3u8.Variant
	bestHeightDist := math.MaxInt
	bestFrameDist := math.Inf(1)
	for _, variant := range master.Variants {
		if variant == nil || variant.URI == "" {
			continue
		}
		if fallback == nil {
			fallback = variant
		}
		if targetHeight <= 0 {
			return fallback
		}
		parts := strings.Split(variant.Resolution, "x")
		if len(parts) != 2 {
			continue
		}
		height, err := strconv.Atoi(parts[1])
		if err != nil || height <= 0 {
			continue
		}
		heightDist := absInt(height - targetHeight)
		frameDist := 0.0
		if targetFramerate > 0 {
			if variant.FrameRate <= 0 {
				frameDist = math.Inf(1)
			} else {
				frameDist = math.Abs(variant.FrameRate - float64(targetFramerate))
			}
		}
		if heightDist < bestHeightDist || heightDist == bestHeightDist && frameDist < bestFrameDist {
			best = variant
			bestHeightDist = heightDist
			bestFrameDist = frameDist
		}
	}
	if best != nil {
		return best
	}
	return fallback
}

func absInt(value int) int {
	if value < 0 {
		return -value
	}
	return value
}

func (w *trackWorker) fetchPlaylist(ctx context.Context) (*m3u8.MediaPlaylist, error) {
	var media *m3u8.MediaPlaylist
	_, err := w.downloadChecked(ctx, nil, w.name+" playlist", func() string { return w.url }, func(body []byte) error {
		playlist, kind, err := m3u8.DecodeFrom(bytes.NewReader(body), true)
		if err != nil {
			return fmt.Errorf("parse %s playlist: %w", w.name, err)
		}
		if kind != m3u8.MEDIA {
			return fmt.Errorf("expected media playlist for %s, got %v", w.name, kind)
		}
		media = playlist.(*m3u8.MediaPlaylist)
		if media.TargetDuration == 0 || (media.Count() == 0 && !media.Closed) {
			return fmt.Errorf("incomplete %s playlist", w.name)
		}
		for seg := range media.AllSegments() {
			if seg != nil && (seg.URI == "" || seg.Duration <= 0 || math.IsNaN(seg.Duration) || math.IsInf(seg.Duration, 0)) {
				return fmt.Errorf("invalid %s segment descriptor", w.name)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	w.targetDuration = float64(media.TargetDuration)
	w.app.Logger.Debug("media playlist parsed",
		"username", w.username,
		"track", w.name,
		"sequence", media.SeqNo,
		"segments", media.Count(),
		"closed", media.Closed,
		"url", safeURL(w.url),
	)
	return media, nil
}

func (w *trackWorker) run(ctx context.Context, initial *m3u8.MediaPlaylist, start int, events chan<- trackEvent, pollInterval time.Duration) {
	var err error
	if failure := guardWorker(func() { err = w.collect(ctx, initial, start, events, pollInterval) }); failure != nil {
		err = failure
	}

	// The supervisor drains one completion event per worker, and the channel is
	// buffered so both workers can finish concurrently during cancellation.
	events <- trackEvent{err: err, done: true}
}

func (w *trackWorker) sendProgress(ctx context.Context, events chan<- trackEvent) error {
	progress := &trackProgress{
		name:           w.name,
		duration:       w.duration,
		size:           w.size,
		mediaEnd:       w.mediaEnd,
		targetDuration: w.targetDuration,
		recovering:     w.recovering,
	}
	select {
	case events <- trackEvent{progress: progress}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func playlistSegments(media *m3u8.MediaPlaylist, start int) ([]*m3u8.MediaSegment, error) {
	if start < 0 || start > len(media.Segments) {
		return nil, fmt.Errorf("invalid playlist start index %d", start)
	}
	// The decoder attaches a map only to the segment immediately following
	// its tag. Carry it across skipped segments, but download it only when
	// writing new media. The header map may belong to an older stream epoch.
	activeMap := media.Map
	segments := make([]*m3u8.MediaSegment, 0, int(media.Count()))
	index := -1
	for segment := range media.AllSegments() {
		index++
		if segment.Map != nil {
			activeMap = segment.Map
		}
		if index >= start {
			copy := *segment
			copy.Map = activeMap
			segments = append(segments, &copy)
		}
	}
	return segments, nil
}

func (w *trackWorker) appendSegment(segment *m3u8.MediaSegment, body []byte, segmentURL string) error {
	if err := writeAll(w.writer, body); err != nil {
		return fmt.Errorf("%s segment seq %d write: %w", w.name, segment.SeqId, err)
	}
	w.size += int64(len(body))
	w.lastSeq = segment.SeqId
	w.haveLastSeq = true
	if w.segmentsWritten == 0 {
		w.mediaStart = segment.ProgramDateTime
		if w.mediaStart.IsZero() {
			w.mediaStart = w.mediaEnd
		}
	}
	w.app.Segments.Add(1)
	w.app.Bytes.Add(int64(len(body)))
	w.segmentsWritten++
	w.lastProgress = time.Now()
	w.duration += segment.Duration
	if !segment.ProgramDateTime.IsZero() {
		w.mediaEnd = segment.ProgramDateTime.Add(durationFromSeconds(segment.Duration))
	} else if !w.mediaEnd.IsZero() {
		w.mediaEnd = w.mediaEnd.Add(durationFromSeconds(segment.Duration))
	}
	w.app.Logger.Debug("media segment recorded",
		"username", w.username,
		"track", w.name,
		"sequence", segment.SeqId,
		"duration", segment.Duration,
		"bytes", len(body),
		"url", safeURL(segmentURL),
	)
	return nil
}

func (w *trackWorker) writeInitMap(ctx context.Context, initMap *m3u8.Map) error {
	if initMap == nil || initMap.URI == "" {
		return nil
	}
	initURL, err := resolveURL(w.url, initMap.URI)
	if err != nil {
		return fmt.Errorf("%s init URI: %w", w.name, err)
	}
	if initURL == w.initURL {
		return nil
	}
	body, err := w.downloadWithRetry(ctx, w.name+" init", initURL)
	if err != nil {
		return fmt.Errorf("%s init segment: %w", w.name, err)
	}
	initHash := sha256.Sum256(body)
	if w.haveInitHash && initHash == w.initHash {
		w.initURL = initURL
		w.app.Logger.Debug("initialization segment unchanged after URL refresh",
			"username", w.username,
			"track", w.name,
			"url", safeURL(initURL),
		)
		return nil
	}
	if w.haveInitHash {
		return &requestError{err: fmt.Errorf("%s initialization segment changed", w.name)}
	}
	if err := writeAll(w.writer, body); err != nil {
		return fmt.Errorf("%s init segment write: %w", w.name, err)
	}
	if w.rotate {
		w.initData = bytes.Clone(body)
	}
	w.size += int64(len(body))
	w.initURL = initURL
	w.initHash = initHash
	w.haveInitHash = true
	w.app.Logger.Debug("initialization segment recorded",
		"username", w.username,
		"track", w.name,
		"bytes", len(body),
		"url", safeURL(initURL),
	)
	return nil
}

// Retry transient transport and server failures without discarding the session.
// Collector workers use a bounded recovery window while discovery continues independently.
func (w *trackWorker) downloadWithRetry(ctx context.Context, kind, requestURL string) ([]byte, error) {
	return w.downloadChecked(ctx, nil, kind, func() string { return requestURL }, func(body []byte) error {
		return validateMedia(body, strings.HasSuffix(kind, " init"), w.strictMedia)
	})
}
func (w *trackWorker) downloadChecked(ctx context.Context, job *segmentJob, kind string, requestURL func() string, check func([]byte) error) ([]byte, error) {
	if w.retryWindow > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, w.retryWindow)
		defer cancel()
	}
	var lastErr error
	var missingURL string
	consecutive404 := 0
	for attempt := 0; ; attempt++ {
		url := requestURL()
		body, err := w.fetchBody(ctx, kind, url)
		if err == nil {
			if err = check(body); err == nil {
				if attempt > 0 {
					w.app.Logger.Info("HLS request recovered", "username", w.username, "kind", kind, "retries", attempt)
				}
				return body, nil
			}
			err = &requestError{err: err, retrySameURL: true}
		}
		if ctx.Err() != nil {
			return nil, &requestError{err: fmt.Errorf("%s recovery interrupted: %w", kind, errors.Join(lastErr, ctx.Err()))}
		}
		lastErr = err
		var requestErr *requestError
		if (w.retryWindow == 0 && attempt >= 2) || !errors.As(err, &requestErr) || !requestErr.retrySameURL {
			return nil, err
		}
		// Do not spend the full stall window retrying a missing fragment
		// once the next complete fragment is already on disk.
		if !requestErr.missing || url != missingURL {
			consecutive404 = 0
		}
		if requestErr.missing && job != nil {
			missingURL = url
			consecutive404++
			if job.successor.Load() && (consecutive404 >= 3 || (consecutive404 >= 2 && job.retired.Load())) {
				return nil, err
			}
		}
		interval := w.retryInterval
		if interval <= 0 {
			interval = time.Second
		}
		delay := time.Duration(min(attempt+1, 5)) * interval
		w.app.Retries.Add(1)
		w.app.Logger.Warn("temporary HLS request failure; retrying", "username", w.username, "track", w.name, "attempt", attempt+1, "delay", delay, "error", err)
		if err := waitFor(ctx, delay); err != nil {
			return nil, &requestError{err: fmt.Errorf("%s recovery exhausted: %w", kind, errors.Join(lastErr, err))}
		}
	}
}

func (w *trackWorker) fetchBody(ctx context.Context, kind, requestURL string) ([]byte, error) {
	if strings.HasSuffix(kind, " segment") || strings.HasSuffix(kind, " init") {
		release, err := w.app.Download(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	if w.bodyBuf.Cap() > maxReusableBuffer {
		w.bodyBuf = bytes.Buffer{}
	}
	w.bodyBuf.Reset()
	response, err := w.app.Resty.R().
		SetContext(ctx).
		SetHeader("Referer", w.referer).
		SetDoNotParseResponse(true).
		Get(requestURL)
	if err != nil {
		if response != nil && response.RawBody() != nil {
			_ = response.RawBody().Close()
		}
		return nil, &requestError{
			err:          fmt.Errorf("%s GET %s: %w", kind, safeURL(requestURL), err),
			retrySameURL: true,
		}
	}
	body := response.RawBody()
	if body == nil {
		return nil, fmt.Errorf("%s GET %s: empty response body", kind, safeURL(requestURL))
	}
	defer body.Close()

	status := response.StatusCode()
	if status != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
		return nil, &requestError{
			err:          fmt.Errorf("%s GET %s: HTTP %d", kind, safeURL(requestURL), status),
			missing:      status == http.StatusNotFound || status == http.StatusGone,
			denied:       status == 401 || status == 403 || status == 410,
			retrySameURL: status == http.StatusNotFound || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500,
		}
	}
	limit := int64(maxResponseBodyBytes)
	if strings.HasSuffix(kind, " playlist") || strings.HasSuffix(kind, " init") {
		limit = 2 << 20
	}
	if length := response.RawResponse.ContentLength; length > limit {
		return nil, fmt.Errorf("%s GET %s: response body is %d bytes, limit is %d",
			kind, safeURL(requestURL), length, limit)
	} else if length > 0 {
		w.bodyBuf.Grow(int(length) + bytes.MinRead)
	}

	limited := io.LimitReader(body, limit+1)
	size, err := w.bodyBuf.ReadFrom(limited)
	if err != nil {
		return nil, &requestError{
			err:          fmt.Errorf("%s GET %s: read body: %w", kind, safeURL(requestURL), err),
			retrySameURL: true,
		}
	}
	if size == 0 {
		return nil, &requestError{err: fmt.Errorf("%s GET %s: empty response body", kind, safeURL(requestURL)), retrySameURL: true}
	}
	if size > limit {
		w.bodyBuf.Reset()
		return nil, fmt.Errorf("%s GET %s: response body exceeds %d bytes",
			kind, safeURL(requestURL), limit)
	}

	w.app.Logger.Debug("HTTP media response",
		"kind", kind,
		"status", status,
		"bytes", size,
		"content_type", response.Header().Get("Content-Type"),
		"url", safeURL(requestURL),
	)
	return w.bodyBuf.Bytes(), nil
}

func fetchHTTPBytes(ctx context.Context, app *config.AppContext, referer, kind, requestURL string) ([]byte, error) {
	w := trackWorker{app: app, referer: referer}
	return w.fetchBody(ctx, kind, requestURL)
}

func chooseAlignedStart(videoSegments, audioSegments []*m3u8.MediaSegment) (int, int, time.Duration, bool) {
	bestOffset := time.Duration(1<<63 - 1)
	var videoIndex, audioIndex int
	var found bool
	for vi, video := range videoSegments {
		if video == nil || video.ProgramDateTime.IsZero() {
			continue
		}
		for ai, audio := range audioSegments {
			if audio == nil || audio.ProgramDateTime.IsZero() {
				continue
			}
			offset := video.ProgramDateTime.Sub(audio.ProgramDateTime)
			if offset < 0 {
				offset = -offset
			}
			if offset < bestOffset {
				videoIndex = vi
				audioIndex = ai
				bestOffset = offset
				found = true
			}
		}
	}
	return videoIndex, audioIndex, bestOffset, found
}

func writeAll(writer io.Writer, body []byte) error {
	written, err := writer.Write(body)
	if err != nil {
		return err
	}
	if written != len(body) {
		return io.ErrShortWrite
	}
	return nil
}

func durationFromSeconds(seconds float64) time.Duration {
	return time.Duration(seconds * float64(time.Second))
}

func waitFor(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func resolveURL(base, uri string) (string, error) {
	uri = strings.TrimSpace(uri)
	if uri == "" {
		return "", fmt.Errorf("empty URI")
	}
	if uri[0] == '"' || uri[0] == '\'' || uri[len(uri)-1] == '"' || uri[len(uri)-1] == '\'' {
		return "", fmt.Errorf("URI contains an unexpected surrounding quote")
	}
	baseURL, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("parse base URL: %w", err)
	}
	if (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" {
		return "", fmt.Errorf("base URL must be absolute HTTP(S)")
	}
	reference, err := url.Parse(uri)
	if err != nil {
		return "", fmt.Errorf("parse URI: %w", err)
	}
	resolved := baseURL.ResolveReference(reference)
	if (resolved.Scheme != "http" && resolved.Scheme != "https") || resolved.Host == "" {
		return "", fmt.Errorf("resolved URL must be absolute HTTP(S)")
	}
	return resolved.String(), nil
}

func safeURL(value string) string {
	parsed, err := url.Parse(value)
	if err != nil {
		return "<invalid-url>"
	}
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.User = nil
	return parsed.String()
}
