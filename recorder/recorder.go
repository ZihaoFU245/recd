package recorder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"recd/config"

	"github.com/grafov/m3u8"
)

const (
	segmentPollInterval           = 300 * time.Millisecond
	initialAlignmentRetryInterval = 300 * time.Millisecond
	initialAlignmentTimeout       = 5 * time.Second
	sessionRecoveryTimeout        = 90 * time.Second
	sessionRecoveryInitialDelay   = time.Second
	sessionRecoveryMaxDelay       = 5 * time.Second
	maxInitialAVOffset            = time.Second
	minStallWindow                = 60 * time.Second
	maxOutputPathTries            = 10000
)

// SourceRefresher obtains a newly signed master playlist URL. An empty URL
// with a nil error means the room is no longer public.
type SourceRefresher func(context.Context) (string, error)

// Recorder performs exactly one recording session. Its caller owns lifecycle,
// cancellation, session identity, and result delivery.
type Recorder struct {
	app           *config.AppContext
	cfg           config.ChannelConfig
	hlsSource     string
	refreshSource SourceRefresher
}

func New(app *config.AppContext, cfg config.ChannelConfig, hlsSource string) *Recorder {
	return &Recorder{app: app, cfg: cfg, hlsSource: hlsSource}
}

// WithSourceRefresher lets a long-running recorder renew an expired CDN
// session without finalizing a short clip and starting a separate output.
func (r *Recorder) WithSourceRefresher(refresh SourceRefresher) *Recorder {
	r.refreshSource = refresh
	return r
}

func (r *Recorder) Run(ctx context.Context) (result Result) {
	started := time.Now()
	result.Status = StatusCompleted
	defer func() {
		if recovered := recover(); recovered != nil {
			result.Status = StatusError
			result.Err = fmt.Errorf("panic: %v", recovered)
			r.app.Logger.Error("recorder panic recovered",
				"username", r.cfg.Username,
				"panic", recovered,
				"stack", string(debug.Stack()),
			)
		}
		result.Duration = time.Since(started)
	}()

	if ctx.Err() != nil {
		return result
	}
	outputPath, err := nextOutputPath(r.cfg.Pattern, r.cfg.Username, started)
	if err != nil {
		setRecordError(&result, err)
		return result
	}
	result.Path = outputPath
	if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
		setRecordError(&result, fmt.Errorf("create output directory: %w", err))
		return result
	}

	videoURL, audioURL, err := fetchAndSelectStreams(ctx, r.app, r.hlsSource, r.cfg)
	if err != nil {
		if ctx.Err() == nil {
			setRecordError(&result, fmt.Errorf("stream selection: %w", err))
		}
		return result
	}
	if audioURL == "" {
		return r.recordCombinedStream(ctx, videoURL, outputPath, started, result)
	}

	videoFile, err := os.CreateTemp("", "rec_video_*.bin")
	if err != nil {
		setRecordError(&result, fmt.Errorf("create video temp file: %w", err))
		return result
	}
	videoPath := videoFile.Name()
	audioFile, err := os.CreateTemp("", "rec_audio_*.bin")
	if err != nil {
		_ = videoFile.Close()
		_ = os.Remove(videoPath)
		setRecordError(&result, fmt.Errorf("create audio temp file: %w", err))
		return result
	}
	audioPath := audioFile.Name()
	filesClosed := false
	defer func() {
		if !filesClosed {
			_ = videoFile.Close()
			_ = audioFile.Close()
		}
	}()

	referer := fmt.Sprintf("https://chaturbate.com/%s/", r.cfg.Username)
	video := &trackWorker{
		app: r.app, username: r.cfg.Username, name: "video",
		url: videoURL, referer: referer, writer: videoFile,
	}
	audio := &trackWorker{
		app: r.app, username: r.cfg.Username, name: "audio",
		url: audioURL, referer: referer, writer: audioFile,
	}
	r.app.Logger.Info("recording started",
		"username", r.cfg.Username,
		"resolution", r.cfg.Resolution,
		"video_tmp", videoPath,
		"audio_tmp", audioPath,
	)

	result = r.capture(ctx, video, audio, result)

	if closeErr := errors.Join(videoFile.Close(), audioFile.Close()); closeErr != nil {
		filesClosed = true
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("close temporary media: %w", closeErr))
		return result
	}
	filesClosed = true
	if video.segmentsWritten == 0 || audio.segmentsWritten == 0 {
		// Startup/session failures otherwise leave empty rec_*.bin files behind
		// on every retry. Retain only tracks that contain complete media, which
		// can still be useful when diagnosing a one-sided capture failure.
		if video.segmentsWritten == 0 {
			removeTempFile(r.app, r.cfg.Username, "video", videoPath)
		}
		if audio.segmentsWritten == 0 {
			removeTempFile(r.app, r.cfg.Username, "audio", audioPath)
		}
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf(
			"no complete media pair recorded: video=%t audio=%t",
			video.segmentsWritten > 0,
			audio.segmentsWritten > 0,
		))
		return result
	}

	finalizeRecording(r.app, r.cfg.Username, videoPath, audioPath, outputPath, &result)
	r.app.Logger.Info("recording finalized",
		"username", r.cfg.Username,
		"path", result.Path,
		"size", result.Filesize,
		"duration", time.Since(started),
		"status", result.Status,
		"error", result.Err,
	)
	return result
}

func (r *Recorder) capture(
	ctx context.Context,
	video, audio *trackWorker,
	result Result,
) Result {
	progress := make(map[string]trackProgress, 2)
	var recoveryDeadline time.Time
	for {
		videoMedia, audioMedia, videoStart, audioStart, offset, alignErr := r.fetchAlignedInitialPlaylists(ctx, video, audio)
		var recoveryErr error
		if alignErr != nil {
			if ctx.Err() != nil {
				return result
			}
			if r.refreshSource == nil || !isRequestFailure(alignErr) {
				setRecordError(&result, alignErr)
				return result
			}
			recoveryErr = alignErr
		} else {
			r.app.Logger.Info("initial tracks aligned",
				"username", r.cfg.Username,
				"video_seq", videoMedia.Segments[videoStart].SeqId,
				"audio_seq", audioMedia.Segments[audioStart].SeqId,
				"offset", offset,
			)

			videoBefore := video.segmentsWritten
			audioBefore := audio.segmentsWritten
			recoveryErr = r.captureGeneration(
				ctx,
				video,
				audio,
				videoMedia,
				audioMedia,
				videoStart,
				audioStart,
				progress,
				&result,
			)
			if video.segmentsWritten > videoBefore && audio.segmentsWritten > audioBefore {
				recoveryDeadline = time.Time{}
			}
			if recoveryErr == nil || ctx.Err() != nil || result.Status != StatusCompleted {
				return result
			}
		}

		if recoveryDeadline.IsZero() {
			recoveryDeadline = time.Now().Add(sessionRecoveryTimeout)
		}
		offline, err := r.recoverStreamURLs(ctx, video, audio, recoveryErr, recoveryDeadline)
		if err != nil {
			setRecordError(&result, err)
			return result
		}
		if offline {
			return result
		}
	}
}

func (r *Recorder) captureGeneration(
	ctx context.Context,
	video, audio *trackWorker,
	videoMedia, audioMedia *m3u8.MediaPlaylist,
	videoStart, audioStart int,
	progress map[string]trackProgress,
	result *Result,
) error {
	generationCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := make(chan trackEvent, 8)
	go video.run(generationCtx, videoMedia, videoStart, events, segmentPollInterval)
	go audio.run(generationCtx, audioMedia, audioStart, events, segmentPollInterval)

	active := 2
	stopping := false
	var recoveryErr error
	for active > 0 {
		event := <-events
		if event.done {
			active--
			if event.err != nil &&
				!errors.Is(event.err, context.Canceled) &&
				!errors.Is(event.err, context.DeadlineExceeded) &&
				!stopping {
				if r.refreshSource != nil && isRequestFailure(event.err) {
					recoveryErr = event.err
				} else {
					setRecordError(result, event.err)
				}
				cancel()
				stopping = true
			}
			continue
		}
		progress[event.progress.name] = *event.progress
		if stopping {
			continue
		}

		if maxDurationReached(r.cfg.MaxDuration, progress) {
			result.Status = StatusMaxDuration
			cancel()
			stopping = true
			continue
		}
		if maxFilesizeReached(r.cfg.MaxFilesize, progress) {
			result.Status = StatusMaxFilesize
			cancel()
			stopping = true
			continue
		}
		if drift, limit, exceeded := trackDrift(progress); exceeded {
			result.Status = StatusDesync
			result.Err = fmt.Errorf("audio/video end-time drift %s exceeds %s", drift, limit)
			cancel()
			stopping = true
		}
	}
	return recoveryErr
}

func isRequestFailure(err error) bool {
	var requestErr *requestError
	return errors.As(err, &requestErr)
}

// recoverStreamURLs repeatedly obtains a fresh room token and consumes it once
// to create new child-playlist session URLs. Media already written stays in the
// same temporary tracks, and sequence IDs deduplicate overlap after recovery.
func (r *Recorder) recoverStreamURLs(
	ctx context.Context,
	video, audio *trackWorker,
	cause error,
	deadline time.Time,
) (offline bool, err error) {
	recoveryCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	delay := sessionRecoveryInitialDelay
	lastErr := cause
	for {
		r.app.Logger.Warn("refreshing HLS session without splitting output",
			"username", r.cfg.Username,
			"delay", delay,
			"error", lastErr,
		)
		source, refreshErr := r.refreshSource(recoveryCtx)
		if refreshErr == nil && source == "" {
			r.app.Logger.Info("room no longer public during HLS recovery", "username", r.cfg.Username)
			return true, nil
		}
		if refreshErr == nil {
			videoURL, audioURL, selectErr := fetchAndSelectStreams(recoveryCtx, r.app, source, r.cfg)
			switch {
			case selectErr != nil:
				lastErr = fmt.Errorf("refresh stream selection: %w", selectErr)
			case audioURL == "":
				lastErr = fmt.Errorf("refreshed stream changed from separate tracks to combined media")
			default:
				video.url = videoURL
				audio.url = audioURL
				r.app.Logger.Info("HLS session refreshed; continuing existing output",
					"username", r.cfg.Username,
					"video_last_sequence", video.lastSeq,
					"audio_last_sequence", audio.lastSeq,
				)
				return false, nil
			}
		} else {
			lastErr = fmt.Errorf("refresh room session: %w", refreshErr)
		}

		if err := waitFor(recoveryCtx, delay); err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, &requestError{err: fmt.Errorf(
				"HLS session recovery made no media progress for %s: %w",
				sessionRecoveryTimeout,
				lastErr,
			)}
		}
		delay = min(delay*2, sessionRecoveryMaxDelay)
	}
}

func (r *Recorder) fetchAlignedInitialPlaylists(
	ctx context.Context,
	video, audio *trackWorker,
) (*m3u8.MediaPlaylist, *m3u8.MediaPlaylist, int, int, time.Duration, error) {
	type initialResult struct {
		worker *trackWorker
		media  *m3u8.MediaPlaylist
		err    error
	}
	alignmentCtx, cancel := context.WithTimeout(ctx, initialAlignmentTimeout)
	defer cancel()

	var lastAlignmentErr error
	for {
		initial := make(chan initialResult, 2)
		for _, worker := range []*trackWorker{video, audio} {
			go func(worker *trackWorker) {
				media, err := worker.fetchPlaylist(alignmentCtx)
				initial <- initialResult{worker: worker, media: media, err: err}
			}(worker)
		}

		playlists := make(map[string]*m3u8.MediaPlaylist, 2)
		for range 2 {
			fetched := <-initial
			if fetched.err != nil {
				if ctx.Err() != nil {
					return nil, nil, 0, 0, 0, ctx.Err()
				}
				if alignmentCtx.Err() != nil && lastAlignmentErr != nil {
					return nil, nil, 0, 0, 0, &requestError{err: lastAlignmentErr}
				}
				return nil, nil, 0, 0, 0, fmt.Errorf("initial %s playlist: %w", fetched.worker.name, fetched.err)
			}
			playlists[fetched.worker.name] = fetched.media
		}

		videoStart, audioStart, offset, ok := chooseAlignedStart(
			playlists["video"].Segments,
			playlists["audio"].Segments,
		)
		if ok && offset <= maxInitialAVOffset {
			return playlists["video"], playlists["audio"], videoStart, audioStart, offset, nil
		}
		if !ok {
			lastAlignmentErr = fmt.Errorf("initial playlists have no comparable program date times")
		} else {
			lastAlignmentErr = fmt.Errorf(
				"initial audio/video offset %s exceeds %s",
				offset,
				maxInitialAVOffset,
			)
		}
		r.app.Logger.Debug("initial tracks not aligned; retrying playlists",
			"username", r.cfg.Username,
			"delay", initialAlignmentRetryInterval,
			"error", lastAlignmentErr,
		)

		timer := time.NewTimer(initialAlignmentRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, 0, 0, 0, ctx.Err()
		case <-alignmentCtx.Done():
			timer.Stop()
			return nil, nil, 0, 0, 0, &requestError{err: lastAlignmentErr}
		case <-timer.C:
		}
	}
}

func setRecordError(result *Result, err error) {
	result.Status = StatusError
	result.Err = err
	var requestErr *requestError
	result.FastRetry = errors.As(err, &requestErr)
}

func maxDurationReached(maxMinutes int, progress map[string]trackProgress) bool {
	if maxMinutes <= 0 || len(progress) < 2 {
		return false
	}
	limit := float64(maxMinutes * 60)
	for _, state := range progress {
		if state.duration >= limit {
			return true
		}
	}
	return false
}

func maxFilesizeReached(maxBytes int64, progress map[string]trackProgress) bool {
	if maxBytes <= 0 || len(progress) < 2 {
		return false
	}
	var total int64
	for _, state := range progress {
		if state.size >= maxBytes-total {
			return true
		}
		total += state.size
	}
	return false
}

func trackDrift(progress map[string]trackProgress) (time.Duration, time.Duration, bool) {
	video, hasVideo := progress["video"]
	audio, hasAudio := progress["audio"]
	if !hasVideo || !hasAudio || video.mediaEnd.IsZero() || audio.mediaEnd.IsZero() {
		return 0, 0, false
	}
	drift := video.mediaEnd.Sub(audio.mediaEnd)
	if drift < 0 {
		drift = -drift
	}
	target := max(video.targetDuration, audio.targetDuration)
	limit := max(minStallWindow, durationFromSeconds(3*target))
	return drift, limit, drift > limit
}

func nextOutputPath(pattern, username string, start time.Time) (string, error) {
	compiled, err := config.CompilePathPattern(pattern)
	if err != nil {
		return "", fmt.Errorf("pattern expansion: %w", err)
	}
	seen := make(map[string]struct{})
	for seq := 0; seq < maxOutputPathTries; seq++ {
		path, err := compiled.Expand(config.PathVars(username, start, seq))
		if err != nil {
			return "", fmt.Errorf("pattern expansion: %w", err)
		}
		if strings.TrimSpace(path) == "" {
			return "", fmt.Errorf("pattern expansion produced an empty path")
		}
		if _, repeated := seen[path]; repeated {
			path += "_" + strconv.Itoa(seq)
		}
		seen[path] = struct{}{}
		path += ".mkv"
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return path, nil
		} else if err != nil {
			return "", fmt.Errorf("stat output path %s: %w", path, err)
		}
	}
	return "", fmt.Errorf("no available output path after %d attempts", maxOutputPathTries)
}
