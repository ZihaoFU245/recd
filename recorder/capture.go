package recorder

import (
	"context"
	"errors"
	"fmt"
	"time"

	"recd/config"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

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
		if v, a := progress["video"], progress["audio"]; !v.mediaEnd.IsZero() && !a.mediaEnd.IsZero() {
			config.ObservePeak(&r.app.Drift, v.mediaEnd.Sub(a.mediaEnd).Abs())
		}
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
				var media *m3u8.MediaPlaylist
				var err error
				if failure := guardWorker(func() { media, err = worker.fetchPlaylist(alignmentCtx) }); failure != nil {
					err = failure
				}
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
