package recorder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

func TestCollectorKeepsPollingAndDownloadsAheadDuringRetries(t *testing.T) {
	for _, failure := range []string{"404", "503", "timeout", "truncated"} {
		t.Run(failure, func(t *testing.T) {
			var mu sync.Mutex
			requests := map[string]int{}
			base := time.Now().UTC()
			laterDownloaded := make(chan struct{})
			var once sync.Once
			app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				requests[r.URL.Path]++
				attempt := requests[r.URL.Path]
				mu.Unlock()
				switch r.URL.Path {
				case "/media.m3u8":
					// The missing fragment disappears from the next sliding window.
					return response(r, 200, []byte(mediaPlaylist(2, "init.mp4", []timedSegment{{uri: "2.m4s", at: base.Add(1600 * time.Millisecond)}}))), nil
				case "/1.m4s":
					if attempt <= 4 {
						switch failure {
						case "404":
							return response(r, 404, nil), nil
						case "503":
							return response(r, 503, nil), nil
						case "timeout":
							return nil, context.DeadlineExceeded
						default:
							res := response(r, 200, nil)
							res.Body = &brokenReadCloser{}
							return res, nil
						}
					}
					select {
					case <-laterDownloaded:
					default:
						t.Error("retry blocked newer segment download")
					}
				case "/2.m4s":
					once.Do(func() { close(laterDownloaded) })
				}
				return response(r, 200, []byte(r.URL.Path)), nil
			}))
			var output bytes.Buffer
			w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &output, retryWindow: time.Second, retryInterval: time.Millisecond}
			initial := decodeMedia(t, mediaPlaylist(1, "init.mp4", []timedSegment{{uri: "1.m4s", at: base}}))
			err := collectUntil(t, w, initial, 2)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("collector stopped: %v", err)
			}
			if output.String() != "/init.mp4/1.m4s/2.m4s" {
				t.Fatalf("lost, duplicated or partial media: %q", output.String())
			}
			mu.Lock()
			defer mu.Unlock()
			if requests["/1.m4s"] != 5 || requests["/2.m4s"] != 1 || requests["/media.m3u8"] == 0 {
				t.Fatalf("requests: %v", requests)
			}
		})
	}
}

type brokenReadCloser struct{ brokenBody }

func (*brokenReadCloser) Close() error { return nil }

func collectUntil(t *testing.T, w *trackWorker, initial *m3u8.MediaPlaylist, count int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	events := make(chan trackEvent, 8)
	go w.run(ctx, initial, 0, events, time.Millisecond)
	for event := range events {
		if event.done {
			return event.err
		}
		if event.progress.duration >= float64(count)*1.6-0.001 {
			cancel()
		}
	}
	panic("unreachable")
}

func TestCollectorRecoversCDNSegmentsThatSlidOutDuringPlaylistOutage(t *testing.T) {
	base := time.Now().UTC()
	uri := func(seq int) string { return fmt.Sprintf("seg_2_%d_video_epoch_llhls.m4s?session=fixed", seq) }
	initial := decodeMedia(t, mediaPlaylist(1, "init.mp4", []timedSegment{{uri: uri(1), at: base}}))
	playlistRequests := 0
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/media.m3u8" {
			playlistRequests++
			if playlistRequests <= 4 {
				return nil, context.DeadlineExceeded
			}
			return response(r, 200, []byte(mediaPlaylist(4, "init.mp4", []timedSegment{{uri: uri(4), at: base.Add(4800 * time.Millisecond)}}))), nil
		}
		if strings.Contains(r.URL.Path, "seg_") && r.URL.Query().Get("session") != "fixed" {
			t.Error("lost session query")
		}
		return response(r, 200, []byte(r.URL.Path)), nil
	}))
	var output bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &output, retryWindow: time.Second, retryInterval: time.Millisecond}
	if err := collectUntil(t, w, initial, 4); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	want := "/init.mp4"
	for seq := 1; seq <= 4; seq++ {
		want += fmt.Sprintf("/seg_2_%d_video_epoch_llhls.m4s", seq)
	}
	if output.String() != want {
		t.Fatalf("gap recovery = %q, want %q", output.String(), want)
	}
}

func TestCollectorReportsPermanentMissingSegmentWithoutSkipping(t *testing.T) {
	base := time.Now().UTC()
	initial := decodeMedia(t, mediaPlaylist(1, "init.mp4", []timedSegment{{uri: "1.m4s", at: base}, {uri: "2.m4s", at: base.Add(1600 * time.Millisecond)}}))
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/media.m3u8" {
			return response(r, 200, initial.Encode().Bytes()), nil
		}
		if r.URL.Path == "/1.m4s" {
			return response(r, 404, nil), nil
		}
		return response(r, 200, []byte(r.URL.Path)), nil
	}))
	var output bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &output, retryWindow: 30 * time.Millisecond, retryInterval: time.Millisecond}
	err := collectUntil(t, w, initial, 2)
	if err == nil || !strings.Contains(err.Error(), "missing segment seq 1") || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("unreported missing media: %v", err)
	}
	if output.String() != "/init.mp4" {
		t.Fatalf("appended media beyond gap: %q", output.String())
	}
}

func TestGapRecoveryNeverChangesQualityOrEpoch(t *testing.T) {
	base := time.Now().UTC()
	before := &m3u8.MediaSegment{SeqId: 1, URI: "seg_2_1_video_epoch_llhls.m4s?session=a", Map: &m3u8.Map{URI: "init.mp4"}, ProgramDateTime: base}
	for _, uri := range []string{
		"seg_3_3_video_epoch_llhls.m4s?session=a",
		"seg_2_3_video_other_llhls.m4s?session=a",
		"seg_2_3_video_epoch_llhls.m4s?session=b",
		"opaque.m4s",
		"https://other.test/seg_2_3_video_epoch_llhls.m4s?session=a",
	} {
		after := *before
		after.SeqId, after.URI, after.ProgramDateTime = 3, uri, base.Add(3200*time.Millisecond)
		if recoverSegment(before, &after, 2) != nil {
			t.Fatalf("unsafe recovery across %s", uri)
		}
	}
}

func TestCollectorRetriesPreserveRealEncodedMedia(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	dir := t.TempDir()
	playlistPath := filepath.Join(dir, "media.m3u8")
	args := []string{"-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10", "-t", "6.4", "-an", "-c:v", "mpeg4", "-g", "16", "-f", "hls", "-hls_time", "1.6", "-hls_list_size", "0", "-hls_segment_type", "fmp4", playlistPath}
	if out, err := exec.Command("ffmpeg", args...).CombinedOutput(); err != nil {
		t.Fatalf("generate fragments: %v: %s", err, out)
	}
	playlistBody, err := os.ReadFile(playlistPath)
	if err != nil {
		t.Fatal(err)
	}
	initial := decodeMedia(t, string(playlistBody))
	segments, err := playlistSegments(initial, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) < 4 {
		t.Fatalf("expected at least four real fragments, got %d", len(segments))
	}
	init, err := os.ReadFile(filepath.Join(dir, segments[0].Map.URI))
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.NewBuffer(init)
	for _, segment := range segments {
		body, err := os.ReadFile(filepath.Join(dir, segment.URI))
		if err != nil {
			t.Fatal(err)
		}
		want.Write(body)
	}
	var mu sync.Mutex
	attempts := map[string]int{}
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		attempts[name]++
		attempt := attempts[name]
		mu.Unlock()
		if name == segments[1].URI && attempt <= 4 {
			return response(r, 503, nil), nil
		}
		if name == segments[2].URI && attempt == 1 {
			res := response(r, 200, nil)
			res.Body = &brokenReadCloser{}
			return res, nil
		}
		body, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		return response(r, 200, body), nil
	}))
	var output bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &output, retryWindow: time.Second, retryInterval: time.Millisecond}
	if err := collectUntil(t, w, initial, 4); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), want.Bytes()) {
		t.Fatalf("encoded media changed: got %d bytes, want %d", output.Len(), want.Len())
	}
	path := filepath.Join(dir, "recovered.mp4")
	if err := os.WriteFile(path, output.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("ffmpeg", "-v", "error", "-xerror", "-err_detect", "explode", "-i", path, "-f", "null", "-").CombinedOutput(); err != nil {
		t.Fatalf("recovered media does not decode: %v: %s", err, out)
	}
}
