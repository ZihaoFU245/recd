package recorder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"recd/config"
)

type trackDurations struct {
	video, audio   float64
	playlistOffset time.Duration
	hasOffset      bool
}

var finalizeMediaFiles = runFFmpegAndProbe

// Only returned after all other checks, including decoding, have passed.
var errUnequalTails = errors.New("validated tracks have unequal end times")

func finalizeRecording(app *config.AppContext, username, videoPath, audioPath, outputPath string, result *Result) {
	// Capture errors describe why collection stopped, not whether the complete
	// fragments already written are usable. Publish only after muxing and probing;
	// preserve the capture error so the monitor still schedules recovery.
	videoSize := fileSize(videoPath)
	audioSize := fileSize(audioPath)
	if videoSize == 0 || audioSize == 0 {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf(
			"no mergeable media: video=%d bytes audio=%d bytes",
			videoSize,
			audioSize,
		))
		return
	}

	if err := saveExpectations(videoPath, audioPath, result.expected); err != nil {
		setRecordError(result, errors.Join(result.Err, fmt.Errorf("save track timing: %w", err)))
		return
	}
	ctx, release, err := app.Finalize()
	if err != nil {
		setRecordError(result, errors.Join(result.Err, err))
		return
	}
	defer release()
	if err = app.CheckSpace(filepath.Dir(outputPath)); err != nil {
		setRecordError(result, errors.Join(result.Err, err))
		return
	}
	partial, err := os.CreateTemp(
		filepath.Dir(outputPath),
		"."+filepath.Base(outputPath)+".*.part",
	)
	if err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("create partial output: %w", err))
		return
	}
	partialPath := partial.Name()
	defer os.Remove(partialPath)
	if err := partial.Close(); err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("close partial output: %w", err))
		return
	}

	app.Logger.Info("merging video and audio",
		"playlist_audio_offset", result.expected.playlistOffset,
		"username", username,
		"output", outputPath,
		"video_size", videoSize,
		"audio_size", audioSize,
	)
	validation := finalizeMediaFiles(ctx, result.expected, videoPath, audioPath, partialPath)
	if errors.Is(validation, errUnequalTails) && ctx.Err() == nil {
		outputPath = strings.TrimSuffix(outputPath, ".mkv") + ".partial.mkv"
	} else if err := validation; err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("finalize media: %w", errors.Join(err, ctx.Err())))
		return
	}
	if fileSize(partialPath) == 0 {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("validated partial output is empty"))
		return
	}
	outputPath, err = publishMedia(partialPath, outputPath)
	if err != nil {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("publish output: %w", err))
		return
	}

	result.Path = outputPath
	result.Filesize = fileSize(outputPath)
	if result.Filesize == 0 {
		result.Status = StatusError
		result.Err = errors.Join(result.Err, fmt.Errorf("published output is empty"))
		return
	}
	if validation != nil {
		app.Logger.Warn("published partial recording with unmatched tail", "path", outputPath, "reason", validation)
	}
	removeTempFile(app, username, "video", videoPath)
	removeTempFile(app, username, "audio", audioPath)
	cleanPair(videoPath, audioPath)
}

func expectedTracks(v, a *trackWorker) trackDurations {
	t := trackDurations{video: v.duration, audio: a.duration}
	if !v.mediaStart.IsZero() && !a.mediaStart.IsZero() {
		t.hasOffset = true
		t.playlistOffset = a.mediaStart.Sub(v.mediaStart)
	}
	return t
}

// Probe presentation times, not decode times. The two fMP4 inputs normally
// share an encoder clock even when their first complete fragments differ.
func streamStart(ctx context.Context, path, selector string) (float64, error) {
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-select_streams", selector, "-show_entries", "stream=start_time", "-of", "csv=p=0", path).Output()
	if err != nil {
		return 0, fmt.Errorf("probe %s start: %w", selector, err)
	}
	t, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil || math.IsNaN(t) || math.IsInf(t, 0) {
		return 0, fmt.Errorf("invalid %s start %q", selector, out)
	}
	return t, nil
}

func formatSeconds(t float64) string { return strconv.FormatFloat(t, 'f', 6, 64) }

func runFFmpegAndProbe(ctx context.Context, expected trackDurations, videoPath, audioPath, outputPath string) error {
	video, err := streamStart(ctx, videoPath, "v:0")
	if err != nil {
		return err
	}
	audio, err := streamStart(ctx, audioPath, "a:0")
	if err != nil {
		return err
	}
	offset := audio - video
	// Independent encoder epochs cannot use a shared origin. Anchor them
	// to the first actually committed program times in this file instead.
	if expected.hasOffset && math.Abs(offset-expected.playlistOffset.Seconds()) > maxInitialAVOffset.Seconds() {
		offset = expected.playlistOffset.Seconds()
	}
	origin := video + min(0, offset)
	merge := exec.CommandContext(ctx,
		"ffmpeg",
		"-hide_banner",
		"-loglevel", "warning",
		"-xerror",
		"-err_detect", "explode",
		"-copyts",
		"-i", videoPath,
		"-err_detect", "explode",
		"-itsoffset", formatSeconds(video+offset-audio),
		"-i", audioPath,
		"-output_ts_offset", formatSeconds(-origin),
		"-map", "0:v:0",
		"-map", "1:a:0",
		"-c", "copy",
		"-f", "matroska",
		"-y",
		outputPath,
	)
	merge.Stderr = os.Stderr
	if err := merge.Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w", err)
	}

	return checkOffsetAndDuration(ctx, outputPath, expected, offset)
}

func checkOffsetAndDuration(ctx context.Context, path string, expected trackDurations, offset float64) error {
	probe := exec.CommandContext(ctx,
		"ffprobe",
		"-v", "error",
		"-show_entries", "stream=codec_type,start_time:stream_tags=DURATION:format=duration",
		"-of", "json",
		path,
	)
	output, err := probe.Output()
	if err != nil {
		return fmt.Errorf("ffprobe: %w", err)
	}
	var metadata struct {
		Streams []struct {
			Tags struct {
				Duration string `json:"DURATION"`
			} `json:"tags"`
			Start     string `json:"start_time"`
			CodecType string `json:"codec_type"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err := json.Unmarshal(output, &metadata); err != nil {
		return fmt.Errorf("decode ffprobe output: %w", err)
	}
	var video, audio bool
	var ends, starts trackDurations
	for _, stream := range metadata.Streams {
		if stream.CodecType != "audio" && stream.CodecType != "video" {
			continue
		}
		start := 0.0
		if !math.IsNaN(offset) {
			var err error
			start, err = strconv.ParseFloat(stream.Start, 64)
			if err != nil || math.IsNaN(start) || math.IsInf(start, 0) {
				return fmt.Errorf("invalid merged %s start %q", stream.CodecType, stream.Start)
			}
			if stream.CodecType == "audio" {
				starts.audio = start
			} else {
				starts.video = start
			}
		}
		want := expected.video
		if stream.CodecType == "audio" {
			want = expected.audio
		}
		if stream.Tags.Duration != "" {
			var h, m int
			var sec float64
			if _, err := fmt.Sscanf(stream.Tags.Duration, "%d:%d:%f", &h, &m, &sec); err != nil {
				return fmt.Errorf("invalid %s duration: %w", stream.CodecType, err)
			}
			end := float64(h*3600+m*60) + sec
			switch stream.CodecType {
			case "video":
				ends.video = end
			case "audio":
				ends.audio = end
			default:
				continue
			}
			if end <= 0 || math.IsNaN(end) || math.IsInf(end, 0) || end-start+0.5 < want {
				return fmt.Errorf("short %s track: %s, expected %.3fs", stream.CodecType, stream.Tags.Duration, want)
			}
		}
		video = video || stream.CodecType == "video"
		audio = audio || stream.CodecType == "audio"
	}
	if !video || !audio {
		return fmt.Errorf("ffprobe found video=%t audio=%t", video, audio)
	}
	// Matroska rounds each track to milliseconds.
	if !math.IsNaN(offset) && math.Abs(starts.audio-starts.video-offset) > 0.002 {
		return fmt.Errorf("merged audio offset %.6fs, expected %.6fs", starts.audio-starts.video, offset)
	}
	duration, err := strconv.ParseFloat(metadata.Format.Duration, 64)
	if err != nil || duration <= 0 || duration+0.5 < max(expected.video, expected.audio) || math.IsNaN(duration) || math.IsInf(duration, 0) {
		return fmt.Errorf("ffprobe returned invalid duration %q", metadata.Format.Duration)
	}
	unequal := ends.video > 0 && ends.audio > 0 && math.Abs(ends.video-ends.audio) > 2
	if unequal {
		// Never infer a partial from combined streams or unknown capture timing.
		if !expected.hasOffset || expected.video <= 0 || expected.audio <= 0 ||
			math.IsNaN(offset) || math.Abs(offset) > maxInitialAVOffset.Seconds() ||
			min(ends.video, ends.audio) <= max(starts.video, starts.audio) {
			return fmt.Errorf("unbalanced recording: video %.3fs audio %.3fs", ends.video, ends.audio)
		}
	}
	if err := validateDecoding(ctx, path, duration, ends, unequal); err != nil {
		return err
	}
	if unequal {
		return fmt.Errorf("%w: video %.3fs audio %.3fs", errUnequalTails, ends.video, ends.audio)
	}
	return nil
}

// Fully decode short files. For longer files sample the beginning and end.
func validateDecoding(ctx context.Context, path string, duration float64, ends trackDurations, unequal bool) error {
	if duration <= 30 {
		return decodeWindow(ctx, path, 0, duration)
	}
	if err := decodeWindow(ctx, path, 0, 2); err != nil {
		return err
	}
	if !unequal {
		return decodeWindow(ctx, path, duration-2, 2)
	}
	// The final window contains only one stream. Sample each track at its own end.
	if err := decodeStreams(ctx, path, max(0, ends.video-2), 2, "0:v:0"); err != nil {
		return err
	}
	return decodeStreams(ctx, path, max(0, ends.audio-2), 2, "0:a:0")
}

func decodeWindow(ctx context.Context, path string, start, length float64) error {
	return decodeStreams(ctx, path, start, length, "0:v:0", "0:a:0")
}

func decodeStreams(ctx context.Context, path string, start, length float64, streams ...string) error {
	args := []string{"-nostdin", "-v", "error", "-xerror", "-abort_on", "empty_output_stream", "-err_detect", "explode", "-threads", "2"}
	if start > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.6f", start))
	}
	args = append(args, "-i", path, "-t", fmt.Sprintf("%.6f", length))
	for _, stream := range streams {
		args = append(args, "-map", stream)
	}
	args = append(args, "-f", "null", "-")
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("decode at %.3fs: %w", start, err)
	}
	return nil
}

func removeTempFile(app *config.AppContext, username, track, path string) {
	if err := os.Remove(path); err != nil {
		app.Logger.Warn("failed to remove temp file",
			"username", username,
			"track", track,
			"path", path,
			"error", err,
		)
	}
}

func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

// Both paths are in the same directory. A hard link publishes a fully written
// file atomically and fails if another session won the name during capture.
func publishMedia(partial, preferred string) (string, error) {
	suffix := ".mkv"
	if strings.HasSuffix(preferred, ".partial.mkv") {
		suffix = ".partial.mkv"
	}
	base := strings.TrimSuffix(preferred, suffix)
	path := preferred
	for n := 1; n <= maxOutputPathTries; n++ {
		err := os.Link(partial, path)
		if !errors.Is(err, os.ErrExist) {
			return path, err
		}
		path = fmt.Sprintf("%s_%d%s", base, n, suffix)
	}
	return "", fmt.Errorf("no free output path for %s", preferred)
}
