package recorder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"

	"syscall"
	"time"
)

const (
	combinedSizeCheckInterval = 250 * time.Millisecond
	ffmpegQuitTimeout         = 5 * time.Second
	ffmpegInterruptTimeout    = 3 * time.Second
)

// recordCombinedStream preserves support for variants whose media playlist
// contains both audio and video. ffmpeg owns HLS ingestion for this path because
// the Go segment collector is intentionally built around separate fMP4 tracks.
func (r *Recorder) recordCombinedStream(
	ctx context.Context,
	streamURL,
	outputPath string,
	started time.Time,
	result Result,
) Result {
	if err := r.app.CheckSpace(filepath.Dir(outputPath)); err != nil {
		setRecordError(&result, err)
		return result
	}
	partial, err := os.CreateTemp(
		filepath.Dir(outputPath),
		"."+filepath.Base(outputPath)+".*.part",
	)
	if err != nil {
		setRecordError(&result, fmt.Errorf("create partial output: %w", err))
		return result
	}
	partialPath := partial.Name()
	if err := partial.Close(); err != nil {
		_ = os.Remove(partialPath)
		setRecordError(&result, fmt.Errorf("close partial output: %w", err))
		return result
	}
	removePartial := true
	defer func() {
		if removePartial {
			_ = os.Remove(partialPath)
		}
	}()

	if ctx.Err() != nil {
		return result
	}
	referer := fmt.Sprintf("https://chaturbate.com/%s/", r.cfg.Username)
	userAgent := r.app.Resty.Header.Get("User-Agent")
	command := exec.Command(
		"ffmpeg",
		"-hide_banner",
		"-loglevel", "warning",
		"-xerror",
		"-err_detect", "explode",
		"-rw_timeout", "15000000",
		"-user_agent", userAgent,
		"-referer", referer,
		"-i", streamURL,
		"-c", "copy",
		"-f", "matroska",
		"-y",
		partialPath,
	)
	command.Stderr = os.Stderr
	stdin, err := command.StdinPipe()
	if err != nil {
		setRecordError(&result, fmt.Errorf("open ffmpeg stdin: %w", err))
		return result
	}

	r.app.Logger.Info("recording combined HLS stream",
		"username", r.cfg.Username,
		"input", safeURL(streamURL),
	)
	if err := command.Start(); err != nil {
		_ = stdin.Close()
		setRecordError(&result, fmt.Errorf("start ffmpeg: %w", err))
		return result
	}

	ffmpegDone := make(chan error, 1)
	go func() {
		ffmpegDone <- command.Wait()
	}()
	stopFFmpeg := func() error {
		_, _ = io.WriteString(stdin, "q\n")
		_ = stdin.Close()
		select {
		case err := <-ffmpegDone:
			return err
		case <-time.After(ffmpegQuitTimeout):
			r.app.Logger.Warn("ffmpeg did not exit after quit; interrupting",
				"username", r.cfg.Username,
			)
			_ = command.Process.Signal(syscall.SIGINT)
			select {
			case err := <-ffmpegDone:
				return err
			case <-time.After(ffmpegInterruptTimeout):
				r.app.Logger.Warn("ffmpeg did not exit after interrupt; killing",
					"username", r.cfg.Username,
				)
				_ = command.Process.Kill()
				return <-ffmpegDone
			}
		}
	}

	var durationTimer *time.Timer
	var durationReached <-chan time.Time
	if r.cfg.MaxDuration > 0 {
		remaining := time.Until(started.Add(time.Duration(r.cfg.MaxDuration) * time.Minute))
		durationTimer = time.NewTimer(remaining)
		durationReached = durationTimer.C
		defer durationTimer.Stop()
	}

	var sizeTicker *time.Ticker
	var checkSize <-chan time.Time
	if r.cfg.MaxFilesize > 0 {
		sizeTicker = time.NewTicker(combinedSizeCheckInterval)
		checkSize = sizeTicker.C
		defer sizeTicker.Stop()
	}

	spaceTicker := time.NewTicker(5 * time.Second)
	defer spaceTicker.Stop()
capturing:
	for {
		select {
		case err := <-ffmpegDone:
			_ = stdin.Close()
			if err != nil {
				setRecordError(&result, fmt.Errorf("ffmpeg exited: %w", err))
			} else {
				result.Status = StatusCompleted
			}
			break capturing

		case <-ctx.Done():
			result.Status = StatusCompleted
			if err := stopFFmpeg(); err != nil {
				setRecordError(&result, fmt.Errorf("stop ffmpeg: %w", err))
			}
			break capturing

		case <-durationReached:
			result.Status = StatusMaxDuration
			if err := stopFFmpeg(); err != nil {
				setRecordError(&result, fmt.Errorf("stop ffmpeg: %w", err))
			}
			break capturing

		case <-spaceTicker.C:
			if err := r.app.CheckSpace(filepath.Dir(outputPath)); err != nil {
				setRecordError(&result, errors.Join(err, stopFFmpeg()))
				break capturing
			}
		case <-checkSize:
			if fileSize(partialPath) >= r.cfg.MaxFilesize {
				result.Status = StatusMaxFilesize
				if err := stopFFmpeg(); err != nil {
					setRecordError(&result, fmt.Errorf("stop ffmpeg: %w", err))
				}
				break capturing
			}
		}
	}

	if err := r.validateCombined(partialPath); err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("validate combined media: %w", err))
		if fileSize(partialPath) > 0 {
			removePartial = false
			result.Err = errors.Join(result.Err, fmt.Errorf("retained unvalidated recording at %s", partialPath))
		}
		return result
	}
	if fileSize(partialPath) == 0 {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("validated partial output is empty"))
		return result
	}
	outputPath, err = publishMedia(partialPath, outputPath)
	if err != nil {
		removePartial = false
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("publish output: %w", err))
		return result
	}
	result.Path = outputPath
	result.Filesize = fileSize(outputPath)
	if result.Filesize == 0 {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("published output is empty"))
		return result
	}
	r.app.Logger.Info("recording finalized",
		"username", r.cfg.Username,
		"path", outputPath,
		"size", result.Filesize,
		"duration", time.Since(started),
		"status", result.Status,
		"error", result.Err,
	)
	return result
}

func (r *Recorder) validateCombined(path string) error {
	ctx, release, err := r.app.Finalize()
	if err != nil {
		return err
	}
	defer release()
	return checkOffsetAndDuration(ctx, path, trackDurations{}, math.NaN())
}
