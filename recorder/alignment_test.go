package recorder

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"recd/config"
)

func TestMuxPreservesSignedOffset(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	dir := t.TempDir()
	video := filepath.Join(dir, "video.mp4")
	audio := filepath.Join(dir, "audio.mp4")
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=160x90:rate=25", "-f", "lavfi", "-i", "anullsrc=r=48000", "-map", "0:v", "-t", "2", "-c:v", "mpeg4", "-output_ts_offset", "73.405", video, "-map", "1:a", "-t", "2", "-c:a", "aac", "-output_ts_offset", "73.621333", audio)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	// Move only the audio to another time origin. The playlist must
	// restore its signed offset even though the raw starts are far apart.
	reset := filepath.Join(dir, "reset.m4a")
	if out, err := exec.Command("ffmpeg", "-v", "error", "-i", audio, "-c", "copy", reset).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	independent := filepath.Join(dir, "independent.mkv")
	if err := runFFmpegAndProbe(t.Context(), trackDurations{hasOffset: true, playlistOffset: -195 * time.Millisecond}, video, reset, independent); err != nil {
		t.Fatal(err)
	}
	if start, err := streamStart(t.Context(), independent, "v:0"); err != nil || math.Abs(start-0.195) > 0.002 {
		t.Fatalf("independent clock video start %.6f: %v", start, err)
	}
	for _, reverse := range []bool{false, true} {
		v, a := video, audio
		if reverse {
			a = filepath.Join(dir, "early.m4a")
			if out, err := exec.Command("ffmpeg", "-v", "error", "-copyts", "-i", audio, "-c", "copy", "-output_ts_offset", "-0.500", a).CombinedOutput(); err != nil {
				t.Fatalf("%v %s", err, out)
			}
		}
		vt, err := streamStart(t.Context(), v, "v:0")
		if err != nil {
			t.Fatal(err)
		}
		at, err := streamStart(t.Context(), a, "a:0")
		if err != nil {
			t.Fatal(err)
		}
		if (at < vt) != reverse || math.Abs(at-vt) < 0.1 {
			t.Fatalf("bad input offset: %f", at-vt)
		}
		path := filepath.Join(dir, fmt.Sprintf("out-%t.mkv", reverse))
		if err := runFFmpegAndProbe(t.Context(), trackDurations{video: 2, audio: 2}, v, a, path); err != nil {
			t.Fatal(err)
		}
		ov, err := streamStart(t.Context(), path, "v:0")
		if err != nil {
			t.Fatal(err)
		}
		oa, err := streamStart(t.Context(), path, "a:0")
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(oa-ov-(at-vt)) > 0.002 || math.Abs(min(ov, oa)) > 0.002 {
			t.Fatalf("input %f/%f output %f/%f", vt, at, ov, oa)
		}
		if err := checkOffsetAndDuration(t.Context(), path, trackDurations{}, 0); err == nil {
			t.Fatal("missed offset mismatch")
		}
	}
}

func TestMissingAudioKeepsTimedSuccessors(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	dir := t.TempDir()
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=160x90:rate=25", "-f", "lavfi", "-i", "anullsrc=r=48000", "-t", "4.8", "-c:v", "mpeg4", "-g", "40", "-c:a", "aac", "-f", "dash", "-seg_duration", "1.6", "test.mpd")
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	for _, tc := range []struct{ missing, status, attempts, workers int }{
		{8, 404, 3, 4},
		{9, 404, 3, 4},
		{8, 410, 1, 4},
		{8, 410, 1, 1},
		{9, 410, 1, 1},
	} {
		missing := tc.missing
		t.Run(fmt.Sprintf("seq%d-http%d/workers%d", missing, tc.status, tc.workers), func(t *testing.T) {
			base := time.Now().UTC()
			var failures atomic.Int32
			app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				path := r.URL.Path
				switch path {
				case "/master.m3u8":
					return response(r, 200, []byte(masterPlaylist())), nil
				case "/audio.m3u8", "/video.m3u8":
					k := path[1:2]
					var segs []timedSegment
					for i := 8; i <= 10; i++ {
						at := base.Add(time.Duration(i-8) * 1600 * time.Millisecond)
						if k == "a" {
							at = at.Add(195 * time.Millisecond)
						}
						segs = append(segs, timedSegment{uri: fmt.Sprintf("%s%d.m4s", k, i), at: at})
					}
					return response(r, 200, []byte(mediaPlaylist(8, k+".mp4", segs)+"#EXT-X-ENDLIST\n")), nil
				case fmt.Sprintf("/a%d.m4s", missing):
					failures.Add(1)
					return response(r, tc.status, nil), nil
				}
				track := 0
				if path[1] == 'a' {
					track = 1
				}
				file := fmt.Sprintf("init-stream%d.m4s", track)
				if strings.HasSuffix(path, ".m4s") {
					var seq int
					if _, err := fmt.Sscanf(path[2:], "%d.m4s", &seq); err != nil {
						return nil, err
					}
					file = fmt.Sprintf("chunk-stream%d-%05d.m4s", track, seq-7)
				}
				data, err := os.ReadFile(filepath.Join(dir, file))
				if err != nil {
					return nil, err
				}
				return response(r, 200, data), nil
			}))
			app.Workers = tc.workers
			ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			defer cancel()
			result := New(app, config.ChannelConfig{Username: "gap", Pattern: filepath.Join(t.TempDir(), "{{.Username}}")}, "https://cdn.test/master.m3u8").Run(ctx)
			if result.Err != nil || result.Filesize == 0 || int(failures.Load()) != tc.attempts {
				t.Fatalf("result %+v attempts %d", result, failures.Load())
			}
			if !result.expected.hasOffset || result.expected.playlistOffset != 195*time.Millisecond {
				t.Fatalf("offset %+v", result.expected)
			}
			// A missing opening fragment trims both tracks. A midstream hole
			// must leave later audio at its original presentation time.
			wantEnd := 4.8
			if missing == 8 {
				wantEnd = 3.2
			}
			for _, track := range []string{"v", "a"} {
				out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", track, "-show_packets", "-show_entries", "packet=pts_time", "-of", "csv=p=0", result.Path).Output()
				if err != nil {
					t.Fatal(err)
				}
				var last float64
				for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
					var pts float64
					if _, err := fmt.Sscan(strings.Split(line, ",")[0], &pts); err != nil {
						continue
					}
					if missing == 9 && track == "a" && pts > 1.65 && pts < 3.1 {
						t.Fatalf("audio gap collapsed at %f", pts)
					}
					last = pts
				}
				if math.Abs(last-wantEnd) > 0.1 {
					t.Fatalf("%s ends at %.3f, expected %.3f", track, last, wantEnd)
				}
			}
		})
	}
}

func TestMissingRetryCutoffRequiresConsecutive404s(t *testing.T) {
	for _, retired := range []bool{false, true} {
		codes := []int{404, 503, 404, 404, 200}
		calls := 0
		app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			status := codes[calls]
			calls++
			return response(r, status, []byte("fragment")), nil
		}))
		w := trackWorker{app: app, name: "audio", retryWindow: time.Second, retryInterval: time.Millisecond}
		job := &segmentJob{}
		job.successor.Store(true)
		job.retired.Store(retired)
		_, err := w.downloadChecked(context.Background(), job, "audio segment", func() string { return "https://cdn.test/a.m4s" }, func([]byte) error { return nil })
		if retired && (calls != 4 || err == nil) || !retired && (calls != 5 || err != nil) {
			t.Fatalf("retired=%t calls=%d err=%v", retired, calls, err)
		}
	}
}
