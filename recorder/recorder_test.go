package recorder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"recd/config"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

func TestTrackWorkerWritesSequenceZeroAndReusesBodyBuffer(t *testing.T) {
	bodies := map[string][]byte{
		"/video.m3u8": []byte(mediaPlaylist(0, "init.mp4", []timedSegment{{
			uri: "seg0.m4s", at: time.Now().UTC(),
		}})),
		"/init.mp4": []byte("init|"),
		"/seg0.m4s": bytes.Repeat([]byte("s"), 1024),
	}
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		body, ok := bodies[request.URL.Path]
		if !ok {
			return response(request, http.StatusNotFound, nil), nil
		}
		return response(request, http.StatusOK, body), nil
	}))
	var output bytes.Buffer
	worker := &trackWorker{
		app: app, username: "test", name: "video",
		url:     "https://segments.test/video.m3u8",
		referer: "https://chaturbate.com/test/",
		writer:  &output,
	}
	if worker.bodyBuf.Cap() != 0 {
		t.Fatal("body buffer allocated before first request")
	}
	playlist, err := worker.fetchPlaylist(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.processPlaylist(context.Background(), playlist, 0); err != nil {
		t.Fatal(err)
	}
	if !worker.haveLastSeq || worker.lastSeq != 0 {
		t.Fatalf("sequence state = have:%t last:%d", worker.haveLastSeq, worker.lastSeq)
	}
	if got := output.String(); !strings.HasPrefix(got, "init|") || len(got) != len("init|")+1024 {
		t.Fatalf("unexpected recorded body length %d", len(got))
	}
	// Segment downloads now run on separate workers. Exercise reuse on the same downloader.
	if _, err := worker.fetchBody(context.Background(), "segment", "https://segments.test/seg0.m4s"); err != nil {
		t.Fatal(err)
	}
	firstCapacity := worker.bodyBuf.Cap()
	if firstCapacity < 1024 {
		t.Fatalf("buffer capacity = %d, want at least 1024", firstCapacity)
	}

	bodies["/small"] = []byte("small")
	if _, err := worker.fetchBody(context.Background(), "small", "https://segments.test/small"); err != nil {
		t.Fatal(err)
	}
	if worker.bodyBuf.Cap() != firstCapacity {
		t.Fatalf("buffer capacity changed from %d to %d for smaller body", firstCapacity, worker.bodyBuf.Cap())
	}
}

func TestTrackWorkerDoesNotAppendUnchangedInitAfterSessionRefresh(t *testing.T) {
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return response(request, http.StatusOK, []byte("same-init")), nil
	}))
	var output bytes.Buffer
	worker := &trackWorker{
		app: app, username: "test", name: "video",
		url: "https://segments.test/video.m3u8", writer: &output,
	}
	if err := worker.writeInitMap(context.Background(), &m3u8.Map{URI: "init.mp4?session=first"}); err != nil {
		t.Fatal(err)
	}
	if err := worker.writeInitMap(context.Background(), &m3u8.Map{URI: "init.mp4?session=second"}); err != nil {
		t.Fatal(err)
	}
	if output.String() != "same-init" {
		t.Fatalf("unchanged init was appended more than once: %q", output.String())
	}
	if worker.size != int64(len("same-init")) {
		t.Fatalf("worker size = %d, want %d", worker.size, len("same-init"))
	}
}

func TestTrackWorkerRejectsBodyOverLimit(t *testing.T) {
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		response := response(request, http.StatusOK, nil)
		response.ContentLength = maxResponseBodyBytes + 1
		return response, nil
	}))
	worker := &trackWorker{
		app: app, name: "video",
		referer: "https://chaturbate.com/test/",
	}
	_, err := worker.fetchBody(context.Background(), "segment", "https://segments.test/large.m4s")
	if err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("oversize response error = %v", err)
	}
}

func TestTrackWorkerStopsBeforeBrokenMedia(t *testing.T) {
	for _, tc := range []struct {
		name     string
		segments []*m3u8.MediaSegment
		status   int
		body     []byte
		want     string
		written  uint64
	}{
		{"discontinuity", []*m3u8.MediaSegment{{SeqId: 4, URI: "4.m4s", Discontinuity: true}}, 200, []byte("media"), "discontinuity", 0},
		{"expired", []*m3u8.MediaSegment{{SeqId: 4, URI: "4.m4s"}}, 410, nil, "HTTP 410", 0},
		{"transient", []*m3u8.MediaSegment{{SeqId: 4, URI: "4.m4s"}}, 503, nil, "HTTP 503", 0},
		{"empty", []*m3u8.MediaSegment{{SeqId: 4, URI: "4.m4s"}}, 200, nil, "empty response body", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
				requests++
				return response(request, tc.status, tc.body), nil
			}))
			var output bytes.Buffer
			worker := &trackWorker{
				app: app, name: "video", username: "test",
				url: "https://segments.test/video.m3u8", writer: &output,
				haveLastSeq: true, lastSeq: 3,
			}
			err := worker.processSegments(context.Background(), tc.segments)
			var requestErr *requestError
			if !errors.As(err, &requestErr) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("capture error = %v, want %q", err, tc.want)
			}
			if worker.lastSeq != 3+tc.written || worker.segmentsWritten != tc.written || output.Len() != int(tc.written)*len(tc.body) {
				t.Fatalf("broken media appended: last=%d written=%d output=%q", worker.lastSeq, worker.segmentsWritten, output.String())
			}
			maxRequests := 1
			if tc.name == "transient" || tc.name == "empty" {
				maxRequests = 8
			}
			if requests > maxRequests {
				t.Fatalf("continued after failure: %d requests", requests)
			}
		})
	}
}

func TestTrackWorkerRejectsChangedInit(t *testing.T) {
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return response(request, http.StatusOK, []byte(request.URL.Path)), nil
	}))
	var output bytes.Buffer
	worker := &trackWorker{app: app, name: "video", url: "https://segments.test/video.m3u8", writer: &output}
	if err := worker.writeInitMap(context.Background(), &m3u8.Map{URI: "first.mp4"}); err != nil {
		t.Fatal(err)
	}
	err := worker.writeInitMap(context.Background(), &m3u8.Map{URI: "changed.mp4"})
	if err == nil || !strings.Contains(err.Error(), "initialization segment changed") || output.String() != "/first.mp4" {
		t.Fatalf("changed init: error=%v output=%q", err, output.String())
	}
}

func TestTrackWorkerDetectsSequenceResetInDecodedPlaylist(t *testing.T) {
	base := time.Now().UTC()
	decoded, listType, err := m3u8.DecodeFrom(strings.NewReader(mediaPlaylist(
		3,
		"init.mp4",
		[]timedSegment{{uri: "seg3.m4s", at: base}},
	)), true)
	if err != nil {
		t.Fatal(err)
	}
	if listType != m3u8.MEDIA {
		t.Fatalf("playlist type = %v, want media", listType)
	}
	media := decoded.(*m3u8.MediaPlaylist)
	if len(media.Segments) <= int(media.Count()) {
		t.Fatalf("test requires a padded decoded segment slice")
	}

	worker := &trackWorker{
		app:         testApp(nil),
		name:        "video",
		haveLastSeq: true,
		lastSeq:     100,
		mediaEnd:    base,
	}
	err = worker.processSegments(context.Background(), media.Segments)
	if err == nil || !strings.Contains(err.Error(), "moved backwards") {
		t.Fatalf("sequence reset error = %v", err)
	}
	var requestErr *requestError
	if !errors.As(err, &requestErr) {
		t.Fatalf("sequence reset is not a request error: %v", err)
	}
}

func TestChooseAlignedStartUsesClosestProgramTimes(t *testing.T) {
	base := time.Now().UTC()
	video, audio, offset, ok := chooseAlignedStart(
		[]*m3u8.MediaSegment{
			{SeqId: 1, ProgramDateTime: base},
			{SeqId: 2, ProgramDateTime: base.Add(1600 * time.Millisecond)},
		},
		[]*m3u8.MediaSegment{
			{SeqId: 10, ProgramDateTime: base.Add(1300 * time.Millisecond)},
			{SeqId: 11, ProgramDateTime: base.Add(2900 * time.Millisecond)},
		},
	)
	if !ok || video != 1 || audio != 0 || offset != 300*time.Millisecond {
		t.Fatalf("alignment = video:%d audio:%d offset:%s ok:%t", video, audio, offset, ok)
	}
}

func TestFetchAlignedInitialPlaylistsRetriesTransientMisalignment(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	var mu sync.Mutex
	requests := map[string]int{}
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		mu.Lock()
		requests[request.URL.Path]++
		attempt := requests[request.URL.Path]
		mu.Unlock()

		var at time.Time
		switch request.URL.Path {
		case "/video.m3u8":
			at = base
			if attempt > 1 {
				at = base.Add(5 * time.Second)
			}
		case "/audio.m3u8":
			at = base.Add(4 * time.Second)
			if attempt > 1 {
				at = base.Add(5100 * time.Millisecond)
			}
		default:
			return response(request, http.StatusNotFound, nil), nil
		}
		return response(request, http.StatusOK, []byte(mediaPlaylist(
			uint64(attempt),
			"init.mp4",
			[]timedSegment{{uri: "segment.m4s", at: at}},
		))), nil
	}))
	recorder := New(app, config.ChannelConfig{Username: "test"}, "")
	video := &trackWorker{
		app: app, username: "test", name: "video",
		url: "https://segments.test/video.m3u8",
	}
	audio := &trackWorker{
		app: app, username: "test", name: "audio",
		url: "https://segments.test/audio.m3u8",
	}

	videoMedia, audioMedia, videoStart, audioStart, offset, err := recorder.fetchAlignedInitialPlaylists(
		context.Background(), video, audio,
	)
	if err != nil {
		t.Fatal(err)
	}
	if videoMedia.Segments[videoStart].SeqId != 2 || audioMedia.Segments[audioStart].SeqId != 2 {
		t.Fatalf("alignment did not use refreshed playlists: video=%d audio=%d",
			videoMedia.Segments[videoStart].SeqId,
			audioMedia.Segments[audioStart].SeqId,
		)
	}
	if offset != 100*time.Millisecond {
		t.Fatalf("refreshed alignment offset = %s, want 100ms", offset)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests["/video.m3u8"] != 2 || requests["/audio.m3u8"] != 2 {
		t.Fatalf("playlist requests = %#v, want two per track", requests)
	}
}

func TestTrackDriftUsesWindowBasedLimit(t *testing.T) {
	base := time.Now()
	progress := map[string]trackProgress{
		"video": {name: "video", mediaEnd: base.Add(61 * time.Second), targetDuration: 2},
		"audio": {name: "audio", mediaEnd: base, targetDuration: 2},
	}
	drift, limit, exceeded := trackDrift(progress)
	if drift != 61*time.Second || limit != minStallWindow || !exceeded {
		t.Fatalf("drift=%s limit=%s exceeded=%t", drift, limit, exceeded)
	}
	progress["video"] = trackProgress{name: "video", mediaEnd: base.Add(59 * time.Second), targetDuration: 30}
	if _, limit, exceeded := trackDrift(progress); limit != 90*time.Second || exceeded {
		t.Fatalf("target-derived limit=%s exceeded=%t", limit, exceeded)
	}
}

func TestRecorderPreservesMediaAfterCaptureFailure(t *testing.T) {
	for _, failure := range []string{"forbidden", "timeout"} {
		t.Run(failure, func(t *testing.T) {
			base := time.Now().UTC().Truncate(time.Second)
			var mu sync.Mutex
			requests := map[string]int{}
			app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
				mu.Lock()
				defer mu.Unlock()
				path := request.URL.Path
				requests[path]++
				switch path {
				case "/master.m3u8":
					return response(request, 200, []byte(masterPlaylist())), nil
				case "/video.m3u8", "/audio.m3u8":
					if requests[path] > 1 {
						if failure == "timeout" {
							return nil, context.DeadlineExceeded
						}
						return response(request, 403, nil), nil
					}
					kind := strings.TrimSuffix(path[1:], ".m3u8")
					return response(request, 200, []byte(mediaPlaylist(0, kind+".mp4", []timedSegment{{uri: kind + ".m4s", at: base}}))), nil
				default:
					return response(request, 200, fakeMP4(path)), nil
				}
			}))
			tempDir := t.TempDir()
			app.WorkDir = tempDir
			oldFinalizer := finalizeMediaFiles
			t.Cleanup(func() { finalizeMediaFiles = oldFinalizer })
			finalizeMediaFiles = func(_ context.Context, _ trackDurations, video, audio, output string) error {
				for _, path := range []string{video, audio} {
					body, err := os.ReadFile(path)
					if err != nil || !bytes.Contains(body, []byte(".m4s")) {
						t.Fatalf("missing captured media: %q, %v", body, err)
					}
				}
				return os.WriteFile(output, []byte("validated"), 0644)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			result := New(app, config.ChannelConfig{Username: "broken", Pattern: filepath.Join(t.TempDir(), "{{.Username}}")}, "https://segments.test/master.m3u8").Run(ctx)
			if failure == "timeout" {
				if result.Status != StatusCompleted || result.Err != nil {
					t.Fatalf("transient outage split recording: %+v", result)
				}
			} else if result.Status != StatusError || !result.FastRetry || result.Err == nil {
				t.Fatalf("capture result = %+v", result)
			}
			assertExists(t, result.Path)
			if result.Filesize == 0 {
				t.Fatal("captured media was not published")
			}
			files, err := filepath.Glob(filepath.Join(tempDir, "session-*"))
			if err != nil || len(files) != 0 {
				t.Fatalf("raw tracks after successful merge = %v, %v", files, err)
			}

		})
	}
}

func TestRecorderFetchesInitialTracksConcurrentlyAndUsesWorkDir(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	videoStarted := make(chan struct{})
	audioStarted := make(chan struct{})
	segments := make(chan string, 2)
	var onceVideo, onceAudio sync.Once

	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/master.m3u8":
			return response(request, http.StatusOK, []byte(masterPlaylist())), nil
		case "/video.m3u8":
			onceVideo.Do(func() { close(videoStarted) })
			select {
			case <-audioStarted:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
			return response(request, http.StatusOK, []byte(mediaPlaylist(0, "vinit.mp4", []timedSegment{{
				uri: "v0.m4s", at: base,
			}}))), nil
		case "/audio.m3u8":
			onceAudio.Do(func() { close(audioStarted) })
			select {
			case <-videoStarted:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
			return response(request, http.StatusOK, []byte(mediaPlaylist(0, "ainit.mp4", []timedSegment{{
				uri: "a0.m4s", at: base,
			}}))), nil
		case "/vinit.mp4":
			return response(request, http.StatusOK, fakeMP4("vinit.mp4")), nil
		case "/ainit.mp4":
			return response(request, http.StatusOK, fakeMP4("ainit.mp4")), nil
		case "/v0.m4s", "/a0.m4s":
			segments <- request.URL.Path
			return response(request, http.StatusOK, fakeMP4(request.URL.Path)), nil
		default:
			return response(request, http.StatusNotFound, nil), nil
		}
	}))

	tempDir := t.TempDir()
	app.WorkDir = tempDir
	outputDir := t.TempDir()
	oldFinalizer := finalizeMediaFiles
	t.Cleanup(func() { finalizeMediaFiles = oldFinalizer })
	var videoPath, audioPath string
	finalizeMediaFiles = func(_ context.Context, _ trackDurations, video, audio, output string) error {
		videoPath, audioPath = video, audio
		return os.WriteFile(output, []byte("valid-mkv"), 0644)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan Result, 1)
	go func() {
		done <- New(app, config.ChannelConfig{
			Username: "parallel",
			Pattern:  filepath.Join(outputDir, "{{.Username}}"),
		}, "https://segments.test/master.m3u8").Run(runCtx)
	}()
	for range 2 {
		select {
		case <-segments:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("both tracks did not download initial segments")
		}
	}
	cancel()
	result := <-done
	if result.Status != StatusCompleted {
		t.Fatalf("recording result = %+v", result)
	}
	if filepath.Dir(filepath.Dir(videoPath)) != tempDir || filepath.Dir(videoPath) != filepath.Dir(audioPath) {
		t.Fatalf("work dir not used: video=%q audio=%q", videoPath, audioPath)
	}
	if _, err := os.Stat(result.Path); err != nil {
		t.Fatalf("final output missing: %v", err)
	}
}

func TestRecorderRemovesTracksWithoutCompleteMediaAfterStartupFailure(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/master.m3u8":
			return response(request, http.StatusOK, []byte(masterPlaylist())), nil
		case "/video.m3u8":
			return response(request, http.StatusOK, []byte(mediaPlaylist(
				0,
				"vinit.mp4",
				[]timedSegment{{uri: "v0.m4s", at: base}},
			))), nil
		case "/audio.m3u8":
			return response(request, http.StatusGone, nil), nil
		default:
			return response(request, http.StatusNotFound, nil), nil
		}
	}))
	tempDir := t.TempDir()
	app.WorkDir = tempDir
	result := New(app, config.ChannelConfig{
		Username: "expired",
		Pattern:  filepath.Join(t.TempDir(), "{{.Username}}"),
	}, "https://segments.test/master.m3u8").Run(context.Background())

	if result.Status != StatusError || !result.FastRetry || !strings.Contains(result.Err.Error(), "HTTP 410") {
		t.Fatalf("startup failure result = %+v", result)
	}
	files, err := filepath.Glob(filepath.Join(tempDir, "session-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Fatalf("startup failure left temporary tracks: %v", files)
	}
}

func TestFetchAndSelectStreamsAllowsCombinedMedia(t *testing.T) {
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return response(request, http.StatusOK, []byte(
			"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000,RESOLUTION=1280x720\nvideo.m3u8\n",
		)), nil
	}))
	video, audio, err := fetchAndSelectStreams(
		context.Background(),
		app,
		"https://segments.test/master.m3u8",
		config.ChannelConfig{Username: "test", Resolution: 720},
	)
	if err != nil {
		t.Fatal(err)
	}
	if video != "https://segments.test/video.m3u8" || audio != "" {
		t.Fatalf("selected video=%q audio=%q", video, audio)
	}
}

func TestRecorderCapturesCombinedMediaWithFFmpeg(t *testing.T) {
	binDir := t.TempDir()
	startedMarker := filepath.Join(binDir, "ffmpeg-started")
	writeExecutable(t, binDir, "ffmpeg", `#!/bin/sh
if [ "$1" = "-nostdin" ]; then exit 0; fi
for output_path in "$@"; do :; done
printf 'combined-media' > "$output_path"
: > "$FAKE_FFMPEG_STARTED"
read -r _
`)
	writeExecutable(t, binDir, "ffprobe", `#!/bin/sh
printf '%s\n' '{"streams":[{"codec_type":"video"},{"codec_type":"audio"}],"format":{"duration":"1.5"}}'
`)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_FFMPEG_STARTED", startedMarker)

	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != "/master.m3u8" {
			return response(request, http.StatusNotFound, nil), nil
		}
		return response(request, http.StatusOK, []byte(
			"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000,RESOLUTION=1280x720\ncombined.m3u8\n",
		)), nil
	}))
	outputDir := t.TempDir()
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan Result, 1)
	go func() {
		done <- New(app, config.ChannelConfig{
			Username:   "combined",
			Pattern:    filepath.Join(outputDir, "{{.Username}}"),
			Resolution: 720,
		}, "https://segments.test/master.m3u8").Run(runCtx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(startedMarker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("ffmpeg did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	select {
	case result := <-done:
		if result.Status != StatusCompleted || result.Err != nil {
			t.Fatalf("combined recording result = %+v", result)
		}
		if result.Filesize == 0 {
			t.Fatalf("combined recording is empty: %+v", result)
		}
		assertExists(t, result.Path)
	case <-time.After(2 * time.Second):
		t.Fatal("combined recorder did not stop")
	}
}

func TestFinalizeRecordingPublishesOnlyValidatedOutput(t *testing.T) {
	dir := t.TempDir()
	video := writeFile(t, dir, "video.bin", []byte("video"))
	audio := writeFile(t, dir, "audio.bin", []byte("audio"))
	output := filepath.Join(dir, "output.mkv")

	oldFinalizer := finalizeMediaFiles
	t.Cleanup(func() { finalizeMediaFiles = oldFinalizer })
	finalizeMediaFiles = func(_ context.Context, _ trackDurations, _, _, partial string) error {
		return os.WriteFile(partial, []byte("validated"), 0644)
	}
	result := Result{Status: StatusCompleted, Path: output}
	finalizeRecording(testApp(nil), "test", video, audio, output, &result)
	if result.Status != StatusCompleted || result.Filesize == 0 {
		t.Fatalf("finalized result = %+v", result)
	}
	assertMissing(t, video)
	assertMissing(t, audio)
	assertExists(t, output)
}

func TestFinalizeRecordingRetainsBinsOnValidationFailure(t *testing.T) {
	dir := t.TempDir()
	video := writeFile(t, dir, "video.bin", []byte("video"))
	audio := writeFile(t, dir, "audio.bin", []byte("audio"))
	output := filepath.Join(dir, "output.mkv")

	oldFinalizer := finalizeMediaFiles
	t.Cleanup(func() { finalizeMediaFiles = oldFinalizer })
	finalizeMediaFiles = func(_ context.Context, _ trackDurations, _, _, _ string) error {
		return errors.New("ffprobe rejected output")
	}
	result := Result{Status: StatusCompleted, Path: output}
	finalizeRecording(testApp(nil), "test", video, audio, output, &result)
	if result.Status != StatusError || !strings.Contains(result.Err.Error(), "ffprobe") {
		t.Fatalf("failed result = %+v", result)
	}
	assertExists(t, video)
	assertExists(t, audio)
	assertMissing(t, output)
}

func TestRunFFmpegAndProbe(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s unavailable: %v", tool, err)
		}
	}
	dir := t.TempDir()
	video, audio := filepath.Join(dir, "video.mp4"), filepath.Join(dir, "audio.mp4")
	for _, args := range [][]string{
		{"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10", "-t", "1", "-c:v", "mpeg4", video},
		{"-f", "lavfi", "-i", "sine=frequency=440", "-t", "1", "-c:a", "aac", audio},
	} {
		if output, err := exec.Command("ffmpeg", append([]string{"-hide_banner", "-loglevel", "error"}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("generate media: %v: %s", err, output)
		}
	}
	output := filepath.Join(dir, "output.mkv")
	captureErr := errors.New("video media sequence gap: last=1725 next=1727")
	result := Result{Status: StatusError, Err: captureErr, FastRetry: true, Path: output}
	finalizeRecording(testApp(nil), "test", video, audio, output, &result)
	if result.Status != StatusError || !errors.Is(result.Err, captureErr) || !result.FastRetry || result.Filesize == 0 {
		t.Fatalf("finalize real media after capture failure: %+v", result)
	}
	if err := checkOffsetAndDuration(t.Context(), output, trackDurations{}, math.NaN()); err != nil {
		t.Fatal(err)
	}
	assertMissing(t, video)
	assertMissing(t, audio)
}

func TestCombinedFailureDoesNotPublish(t *testing.T) {
	binDir := t.TempDir()
	writeExecutable(t, binDir, "ffmpeg", `#!/bin/sh
if [ "$1" = "-nostdin" ]; then exit 0; fi
for output_path in "$@"; do :; done
printf 'broken-media' > "$output_path"
exit 1
`)
	writeExecutable(t, binDir, "ffprobe", "#!/bin/sh\nexit 1\n")
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	dir := t.TempDir()
	path := filepath.Join(dir, "output.mkv")
	r := New(testApp(nil), config.ChannelConfig{Username: "test"}, "")
	result := r.recordCombinedStream(context.Background(), "https://segments.test/video.m3u8", path, time.Now(), Result{Path: path})
	if result.Status != StatusError || result.Err == nil {
		t.Fatalf("combined failure result = %+v", result)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || filepath.Ext(files[0].Name()) != ".part" {
		t.Fatalf("expected one recoverable partial: %v, %v", files, err)
	}
}

func TestNextOutputPathAddsSequence(t *testing.T) {
	dir := t.TempDir()
	pattern := filepath.Join(dir, "{{.Username}}")
	writeFile(t, dir, "test.mkv", []byte("existing"))
	path, err := nextOutputPath(pattern, "test", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(dir, "test_1.mkv") {
		t.Fatalf("next output path = %q", path)
	}
}

func testApp(transport http.RoundTripper) *config.AppContext {
	app := config.NewAppContext(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, false)
	app.WorkDir = os.TempDir()
	app.ReserveMiB = 0
	if transport != nil {
		app.Resty.SetTransport(transport)
	}
	return app
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (function roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return function(request)
}

func response(request *http.Request, status int, body []byte) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:        http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       request,
	}
}

func masterPlaylist() string {
	return `#EXTM3U
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="audio",DEFAULT=YES,AUTOSELECT=YES,URI="audio.m3u8"
#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=960x540,FRAME-RATE=30.000,AUDIO="audio"
video.m3u8
`
}

type timedSegment struct {
	uri string
	at  time.Time
}

func mediaPlaylist(sequence uint64, init string, segments []timedSegment) string {
	var body strings.Builder
	fmt.Fprintf(&body,
		"#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:%d\n#EXT-X-MAP:URI=\"%s\"\n",
		sequence,
		init,
	)
	for _, segment := range segments {
		fmt.Fprintf(&body, "#EXT-X-PROGRAM-DATE-TIME:%s\n", segment.at.Format(time.RFC3339Nano))
		fmt.Fprintf(&body, "#EXTINF:1.600000,\n%s\n", segment.uri)
	}
	return body.String()
}

func writeFile(t *testing.T, dir, name string, body []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, body, 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeExecutable(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := writeFile(t, dir, name, []byte(body))
	if err := os.Chmod(path, 0755); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertExists(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("%s should exist: %v", path, err)
	}
}

func assertMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s should not exist: %v", path, err)
	}
}

func TestTrackWorkerRetriesIncompleteDownload(t *testing.T) {
	attempts := 0
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			res := response(request, 200, nil)
			res.Body = io.NopCloser(&brokenBody{})
			return res, nil
		}
		return response(request, 200, []byte("complete")), nil
	}))
	var output bytes.Buffer
	worker := &trackWorker{app: app, name: "video", url: "https://segments.test/video.m3u8", writer: &output}
	err := worker.processSegments(context.Background(), []*m3u8.MediaSegment{{SeqId: 1, URI: "1.m4s"}})
	if err != nil || attempts != 2 || output.String() != "complete" || worker.segmentsWritten != 1 {
		t.Fatalf("retry: err=%v attempts=%d output=%q segments=%d", err, attempts, output.String(), worker.segmentsWritten)
	}
}

type brokenBody struct{}

func (*brokenBody) Read(p []byte) (int, error) {
	return copy(p, "partial"), io.ErrUnexpectedEOF
}

func TestCombinedFailurePublishesValidatedMedia(t *testing.T) {
	binDir := t.TempDir()
	writeExecutable(t, binDir, "ffmpeg", `#!/bin/sh
if [ "$1" = "-nostdin" ]; then exit 0; fi
for output_path in "$@"; do :; done
printf 'complete-media' > "$output_path"
exit 1
`)
	writeExecutable(t, binDir, "ffprobe", `#!/bin/sh
printf '{"streams":[{"codec_type":"video"},{"codec_type":"audio"}],"format":{"duration":"1"}}'
`)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	path := filepath.Join(t.TempDir(), "output.mkv")
	r := New(testApp(nil), config.ChannelConfig{Username: "test"}, "")
	result := r.recordCombinedStream(context.Background(), "https://segments.test/video.m3u8", path, time.Now(), Result{Path: path})
	if result.Status != StatusError || result.Err == nil || result.Filesize == 0 {
		t.Fatalf("combined recovery = %+v", result)
	}
	assertExists(t, path)
}
