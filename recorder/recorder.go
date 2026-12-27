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

	"github.com/Eyevinn/hls-m3u8/m3u8"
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

func (r *Recorder) capture(
	ctx context.Context,
	video, audio *trackWorker,
	result Result, rot *rotation,
) Result {
	videoMedia, audioMedia, videoStart, audioStart, _, err := r.fetchAlignedInitialPlaylists(ctx, video, audio)
	if err != nil {
		if ctx.Err() == nil {
			setRecordError(&result, err)
		}
		return result
	}
	progress := make(map[string]trackProgress, 2)
	captureCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := make(chan trackEvent, 8)
	video.rotate = r.cfg.MaxDuration > 0 || r.cfg.MaxFilesize > 0
	audio.rotate = video.rotate
	video.peer, audio.peer = audio, video
	gates := make(map[string]*writeGate, 2)
	release := func(name string) {
		if g := gates[name]; g != nil {
			close(g.release)
			delete(gates, name)
		}
	}
	releaseBoth := func() { release("audio"); release("video") }
	go video.run(captureCtx, videoMedia, videoStart, events, segmentPollInterval)
	go audio.run(captureCtx, audioMedia, audioStart, events, segmentPollInterval)

	active := 2
	var drain <-chan time.Time
	stopping := false
	for active > 0 {
		var event trackEvent
		select {
		case event = <-events:
		case <-drain:
			drain = nil
			if ctx.Err() == nil && !stopping {
				setRecordError(&result, &requestError{err: errors.New("only one track reached ENDLIST")})
				stopping = true
				cancel()
			}
			continue
		}
		if !event.done && event.err != nil {
			if !stopping && ctx.Err() == nil {
				setRecordError(&result, event.err)
				cancel()
				stopping = true
			}
			releaseBoth()
			continue
		}
		if event.done {
			if event.err == nil && active == 2 {
				drain = time.After(minStallWindow)
			}
			active--
			releaseBoth()
			if event.err != nil && !stopping && ctx.Err() == nil {
				setRecordError(&result, event.err)
				cancel()
				stopping = true
			}
			continue
		}
		state := event.progress
		progress[state.name] = *state
		if event.gate != nil {
			gates[state.name] = event.gate
			if active < 2 || stopping || ctx.Err() != nil {
				releaseBoth()
				continue
			}
			if len(gates) < 2 {
				continue
			}
			v, a := progress["video"], progress["audio"]
			if v.mediaEnd.IsZero() && a.mediaEnd.IsZero() {
				// A failed startup fragment may have moved either candidate.
				// Compare the actual downloaded pair before committing either.
				delta := gates["audio"].start.Sub(gates["video"].start)
				if delta.Abs() > maxInitialAVOffset {
					early := "video"
					if delta < 0 {
						early = "audio"
					}
					r.app.Logger.Warn("advancing earlier track to recover startup alignment", "username", r.cfg.Username, "track", early, "audio_offset", delta)
					gates[early].skip = true
					release(early)
				} else {
					releaseBoth()
				}
				continue
			}
			// Keep the faster track within one fragment of its peer, even if a
			// playlist returns a long batch after an outage.
			if v.mediaEnd.IsZero() != a.mediaEnd.IsZero() {
				if v.mediaEnd.IsZero() {
					release("video")
				} else {
					release("audio")
				}
				continue
			}
			drift := v.mediaEnd.Sub(a.mediaEnd)
			if drift > time.Second {
				release("audio")
				continue
			}
			if drift < -time.Second {
				release("video")
				continue
			}
			reason := StatusCompleted
			if maxDurationReached(r.cfg.MaxDuration, progress) {
				reason = StatusMaxDuration
			} else if maxFilesizeReached(r.cfg.MaxFilesize, progress) {
				reason = StatusMaxFilesize
			}
			if reason != StatusCompleted && v.duration > 0 && a.duration > 0 {
				if err := rot.cut(reason); err != nil {
					setRecordError(&result, err)
					cancel()
					stopping = true
				}
			}
			releaseBoth()
			continue
		}
		if stopping || video.rotate {
			continue
		}
		if drift, limit, exceeded := trackDrift(progress); exceeded {
			result.Status = StatusDesync
			result.FastRetry = true
			result.Err = fmt.Errorf("audio/video end-time drift %s exceeds %s", drift, limit)
			cancel()
			stopping = true
		}
	}
	if result.Err == nil && !video.mediaEnd.IsZero() && !audio.mediaEnd.IsZero() && video.mediaEnd.Sub(audio.mediaEnd).Abs() > 2*time.Second {
		setRecordError(&result, &requestError{err: fmt.Errorf("final audio/video endpoints differ by %s", video.mediaEnd.Sub(audio.mediaEnd).Abs())})
	}
	return result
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
