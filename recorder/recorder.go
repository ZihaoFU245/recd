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
	"sync/atomic"
	"time"

	"recd/config"
)

const (
	segmentPollInterval           = 300 * time.Millisecond
	initialAlignmentRetryInterval = 300 * time.Millisecond
	initialAlignmentTimeout       = 5 * time.Second
	maxInitialAVOffset            = time.Second
	minStallWindow                = 60 * time.Second
	maxOutputPathTries            = 10000
)

// Recorder performs exactly one recording session. Its caller owns lifecycle,
// cancellation, session identity, and result delivery.
type Recorder struct {
	app       *config.AppContext
	cfg       config.ChannelConfig
	hlsSource string
	latest    atomic.Pointer[string]
}

func New(app *config.AppContext, cfg config.ChannelConfig, hlsSource string) *Recorder {
	return &Recorder{app: app, cfg: cfg, hlsSource: hlsSource}
}

// UpdateSource remembers the latest authorized public room probe for recovery.
func (r *Recorder) UpdateSource(source string) {
	if source != "" {
		r.latest.Store(&source)
	}
}

func (r *Recorder) Run(ctx context.Context) (result Result) {
	r.app.Sessions.Add(1)
	defer r.app.Sessions.Add(-1)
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

	videoFile, audioFile, err := r.newPair(outputPath, nil, nil)
	if err != nil {
		setRecordError(&result, fmt.Errorf("create tracks: %w", err))
		return result
	}
	videoPath := videoFile.Name()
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
		owner: r, master: r.hlsSource, app: r.app, username: r.cfg.Username, name: "video",
		url: videoURL, referer: referer, writer: videoFile,
	}
	audio := &trackWorker{
		owner: r, master: r.hlsSource, app: r.app, username: r.cfg.Username, name: "audio",
		url: audioURL, referer: referer, writer: audioFile,
	}
	r.app.Logger.Info("recording started",
		"username", r.cfg.Username,
		"resolution", r.cfg.Resolution,
		"video_tmp", videoPath,
		"audio_tmp", audioPath,
	)

	rot := &rotation{recorder: r, video: video, audio: audio, path: outputPath}
	captureStart := time.Now()
	result = r.capture(ctx, video, audio, result, rot)
	captureTime := time.Since(captureStart)
	videoFile, audioFile = video.writer.(*os.File), audio.writer.(*os.File)
	videoPath, audioPath = videoFile.Name(), audioFile.Name()
	result.Path, outputPath = rot.path, rot.path
	result.expected = expectedTracks(video, audio)
	result.MediaDuration = durationFromSeconds(max(video.duration, audio.duration))
	if err := rot.wait(); err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, err)
	}

	if closeErr := errors.Join(videoFile.Close(), audioFile.Close()); closeErr != nil {
		filesClosed = true
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("close temporary media: %w", closeErr))
		return result
	}
	filesClosed = true
	if video.segmentsWritten == 0 || audio.segmentsWritten == 0 {
		// Startup/session failures otherwise leave empty tracks behind
		// on every retry. Retain only tracks that contain complete media, which
		// can still be useful when diagnosing a one-sided capture failure.
		if video.segmentsWritten == 0 {
			removeTempFile(r.app, r.cfg.Username, "video", videoPath)
		}
		if audio.segmentsWritten == 0 {
			removeTempFile(r.app, r.cfg.Username, "audio", audioPath)
		}
		cleanPair(videoPath, audioPath)
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf(
			"no complete media pair recorded: video=%t audio=%t",
			video.segmentsWritten > 0,
			audio.segmentsWritten > 0,
		))
		return result
	}

	mergeStart := time.Now()
	finalizeRecording(r.app, r.cfg.Username, videoPath, audioPath, outputPath, &result)
	r.app.Logger.Info("recording finished",
		"username", r.cfg.Username,
		"path", result.Path,
		"media_duration", result.MediaDuration,
		"capture_time", captureTime, "merge_time", time.Since(mergeStart),
		"size", result.Filesize,
		"duration", time.Since(started),
		"status", result.Status,
		"error", result.Err,
	)
	return result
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
	if !hasVideo || !hasAudio || video.recovering || audio.recovering || video.mediaEnd.IsZero() || audio.mediaEnd.IsZero() {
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

func guardWorker(fn func()) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("worker panic: %v\n%s", v, debug.Stack())
		}
	}()
	fn()
	return nil
}
