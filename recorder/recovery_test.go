package recorder

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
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

// Each iteration collects one complete 256 KiB video fragment.
func BenchmarkSingleFragment(b *testing.B) {
	data := make([]byte, 256<<10)
	playlist := mediaPlaylist(1, "init.mp4", []timedSegment{{uri: "1.m4s", at: time.Now()}}) + "#EXT-X-ENDLIST\n"
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/media.m3u8" {
			return response(r, 200, []byte(playlist)), nil
		}
		if r.URL.Path == "/init.mp4" {
			return response(r, 200, []byte("init")), nil
		}
		return response(r, 200, data), nil
	}))
	b.ReportAllocs()
	for b.Loop() {
		w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: io.Discard}
		ctx, cancel := context.WithCancel(context.Background())
		initial, err := w.fetchPlaylist(ctx)
		if err != nil {
			b.Fatal(err)
		}
		events := make(chan trackEvent, 8)
		go w.run(ctx, initial, 0, events, time.Second)
		for e := range events {
			if e.done {
				break
			}
			if e.progress.duration > 0 {
				cancel()
			}
		}
		cancel()
		if w.segmentsWritten != 1 {
			b.Fatal(w.segmentsWritten)
		}
	}
}

func fakeMP4(path string) []byte {
	box := func(kind string) []byte {
		b := []byte("0000" + kind + path)
		binary.BigEndian.PutUint32(b, uint32(len(b)))
		return b
	}
	if strings.HasSuffix(path, ".mp4") {
		return box("moov")
	}
	return append(box("moof"), box("mdat")...)
}

func TestMalformedPlaylistRecoversAndEndlistDrains(t *testing.T) {
	base := time.Now()
	var polls atomic.Int32
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/media.m3u8" {
			switch polls.Add(1) {
			case 1:
				return response(r, 200, []byte("<html>temporary failure</html>")), nil
			case 2:
				return response(r, 200, []byte(mediaPlaylist(2, "init.mp4", []timedSegment{{uri: "2.m4s", at: base.Add(1600 * time.Millisecond)}})+"#EXT-X-ENDLIST\n")), nil
			default:
				t.Error("polled after ENDLIST")
			}
		}
		return response(r, 200, []byte(r.URL.Path)), nil
	}))
	var out bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &out, retryWindow: time.Second, retryInterval: time.Millisecond}
	initial := decodeMedia(t, mediaPlaylist(1, "init.mp4", []timedSegment{{uri: "1.m4s", at: base}}))
	if err := collectUntil(t, w, initial, 3); err != nil || out.String() != "/init.mp4/1.m4s/2.m4s" || polls.Load() != 2 {
		t.Fatalf("%v %q polls=%d", err, out.String(), polls.Load())
	}
}

func TestRotationPreservesEveryFragment(t *testing.T) {
	base := time.Now()
	var masters atomic.Int32
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		switch path {
		case "/master.m3u8":
			masters.Add(1)
			return response(r, 200, []byte(masterPlaylist())), nil
		case "/video.m3u8", "/audio.m3u8":
			k := path[1:2]
			return response(r, 200, []byte(mediaPlaylist(1, k+".mp4", []timedSegment{{uri: k + "1.m4s", at: base}, {uri: k + "2.m4s", at: base.Add(1600 * time.Millisecond)}, {uri: k + "3.m4s", at: base.Add(3200 * time.Millisecond)}})+"#EXT-X-ENDLIST\n")), nil
		case "/a1.m4s":
			time.Sleep(20 * time.Millisecond)
		}
		return response(r, 200, fakeMP4(path)), nil
	}))
	dir := t.TempDir()
	old := finalizeMediaFiles
	defer func() { finalizeMediaFiles = old }()
	var merges atomic.Int32
	finalizeMediaFiles = func(_ context.Context, _ trackDurations, v, a, path string) error {
		n := string(rune('0' + merges.Add(1)))
		for k, f := range map[string]string{"v": v, "a": a} {
			body, err := os.ReadFile(f)
			if err != nil || !bytes.Equal(body, append(fakeMP4("/"+k+".mp4"), fakeMP4("/"+k+n+".m4s")...)) {
				t.Errorf("part %s %s: %q %v", n, k, body, err)
			}
		}
		time.Sleep(10 * time.Millisecond)
		return os.WriteFile(path, []byte(n), 0600)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := New(app, config.ChannelConfig{Username: "rotate", Pattern: filepath.Join(dir, "{{.Username}}"), MaxFilesize: 1}, "https://cdn.test/master.m3u8").Run(ctx)
	files, _ := filepath.Glob(filepath.Join(dir, "*.mkv"))
	if result.Err != nil || masters.Load() != 1 || len(files) != 3 || merges.Load() != 3 {
		t.Fatalf("%+v files=%v masters=%d", result, files, masters.Load())
	}
}

func TestMediaValidation(t *testing.T) {
	good := fakeMP4("ok.m4s")
	if err := validateMedia(good, false, true); err != nil {
		t.Fatal(err)
	}
	for _, body := range [][]byte{good[:len(good)-1], []byte("<!doctype html>"), fakeMP4("init.mp4"), []byte("garbage")} {
		if validateMedia(body, false, true) == nil {
			t.Fatalf("accepted %q", body)
		}
	}
}

func TestPublishDoesNotReplaceExistingOutput(t *testing.T) {
	for _, suffix := range []string{".mkv", ".partial.mkv"} {
		dir := t.TempDir()
		target := writeFile(t, dir, "output"+suffix, []byte("old"))
		partial := writeFile(t, dir, "new.part", []byte("new"))
		path, err := publishMedia(partial, target)
		if err != nil {
			t.Fatal(err)
		}
		if want := filepath.Join(dir, "output_1"+suffix); path != want {
			t.Fatalf("published %q, want %q", path, want)
		}
		old, _ := os.ReadFile(target)
		newBody, _ := os.ReadFile(path)
		if string(old) != "old" || string(newBody) != "new" {
			t.Fatalf("unexpected contents: original %q published %q", old, newBody)
		}
	}
}

func TestRecorderRealMediaSurvivesBadReload(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	dir := t.TempDir()
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=160x90:rate=25", "-f", "lavfi", "-i", "anullsrc=r=48000", "-t", "3.2", "-c:v", "mpeg4", "-g", "40", "-c:a", "aac", "-f", "dash", "-seg_duration", "1.6", "test.mpd")
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	base := time.Now().UTC()
	var video, audio atomic.Int32
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		if path == "/master.m3u8" {
			return response(r, 200, []byte(masterPlaylist())), nil
		}
		if path == "/video.m3u8" || path == "/audio.m3u8" {
			track := 0
			calls := &video
			if path == "/audio.m3u8" {
				track = 1
				calls = &audio
			}
			n := calls.Add(1)
			if n == 2 && track == 0 {
				return response(r, 200, []byte("<html>bad reload</html>")), nil
			}
			seq := 1
			if n > 1 {
				seq = 2
			}
			body := mediaPlaylist(uint64(seq), fmt.Sprintf("init-stream%d.m4s", track), []timedSegment{{uri: fmt.Sprintf("chunk-stream%d-%05d.m4s", track, seq), at: base.Add(time.Duration(seq-1) * 1600 * time.Millisecond)}})
			if seq == 1 {
				body = strings.Replace(body, "#EXT-X-MEDIA-SEQUENCE", "#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=2.430000\n#EXT-X-PART-INF:PART-TARGET=0.799000\n#EXT-X-MEDIA-SEQUENCE", 1)
				body += "#EXT-X-PART:DURATION=0.799000,URI=\"part.m4s\"\n"
			} else {
				if r.URL.Query().Get("_HLS_msn") != "2" {
					t.Errorf("expected blocking reload: %s", r.URL)
				}
				body += "#EXT-X-ENDLIST\n"
			}
			return response(r, 200, []byte(body)), nil
		}
		data, err := os.ReadFile(filepath.Join(dir, filepath.Base(path)))
		if err != nil {
			return nil, err
		}
		return response(r, 200, data), nil
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	result := New(app, config.ChannelConfig{Username: "synthetic", Pattern: filepath.Join(dir, "{{.Username}}"), MaxDuration: 120}, "https://cdn.test/master.m3u8").Run(ctx)
	if result.Err != nil || video.Load() != 3 || audio.Load() != 2 {
		t.Fatalf("%+v requests=%d/%d", result, video.Load(), audio.Load())
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", result.Path).Output()
	var seconds float64
	if _, scanErr := fmt.Sscan(string(out), &seconds); err != nil || scanErr != nil || seconds < 3.1 || seconds > 3.4 {
		t.Fatalf("duration %s %v", out, err)
	}
	t.Logf("one MKV after malformed reload: %.3fs", seconds)
}

func TestRefreshUsesOnlyContinuousPublicRendition(t *testing.T) {
	base := time.Now().UTC()
	for _, jump := range []bool{false, true} {
		t.Run(fmt.Sprint("jump=", jump), func(t *testing.T) {
			var denied atomic.Int32
			app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/master.m3u8":
					return response(r, 200, []byte(strings.Replace(masterPlaylist(), "video.m3u8", "video.m3u8?new", 1))), nil
				case "/video.m3u8":
					if r.URL.RawQuery != "new" {
						denied.Add(1)
						return response(r, 403, nil), nil
					}
					at := base.Add(1600 * time.Millisecond)
					if jump {
						at = at.Add(time.Minute)
					}
					return response(r, 200, []byte(mediaPlaylist(2, "i.mp4", []timedSegment{{uri: "2.m4s", at: at}})+"#EXT-X-ENDLIST\n")), nil
				}
				return response(r, 200, fakeMP4(r.URL.Path)), nil
			}))
			owner := New(app, config.ChannelConfig{}, "https://cdn.test/master.m3u8?old")
			owner.UpdateSource("https://cdn.test/master.m3u8?new")
			w := &trackWorker{app: app, owner: owner, master: owner.hlsSource, name: "video", url: "https://cdn.test/video.m3u8?old", writer: io.Discard}
			initial := decodeMedia(t, mediaPlaylist(1, "i.mp4", []timedSegment{{uri: "1.m4s", at: base}}))
			err := collectUntil(t, w, initial, 3)
			if denied.Load() != 1 || (jump && (err == nil || w.segmentsWritten > 1)) || (!jump && (err != nil || w.segmentsWritten != 2)) {
				t.Fatalf("err=%v written=%d denials=%d", err, w.segmentsWritten, denied.Load())
			}
		})
	}
}

func TestExplicitSegmentReplacesInFlightGuess(t *testing.T) {
	base := time.Now().UTC()
	name := func(i int) string { return fmt.Sprintf("seg_2_%d_video_epoch_llhls.m4s", i) }
	initial := decodeMedia(t, mediaPlaylist(1, "init.mp4", []timedSegment{{uri: name(1), at: base}}))
	started := make(chan struct{})
	var calls atomic.Int32
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/media.m3u8":
			third := timedSegment{uri: name(3), at: base.Add(3200 * time.Millisecond)}
			if calls.Add(1) == 1 {
				return response(r, 200, []byte(mediaPlaylist(3, "init.mp4", []timedSegment{third}))), nil
			}
			select {
			case <-started:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return response(r, 200, []byte(mediaPlaylist(2, "init.mp4", []timedSegment{{uri: "correct.m4s", at: base.Add(1600 * time.Millisecond)}, third})+"#EXT-X-ENDLIST\n")), nil
		case "/" + name(2):
			close(started)
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return response(r, 200, []byte(r.URL.Path)), nil
	}))
	var out bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &out}
	if err := collectUntil(t, w, initial, 4); err != nil || out.String() != "/init.mp4/"+name(1)+"/correct.m4s/"+name(3) {
		t.Fatalf("%q %v", out.String(), err)
	}
}

func TestEarlyAudioEndBoundsVideo(t *testing.T) {
	base := time.Now()
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		p := r.URL.Path
		if p == "/video" || p == "/audio" {
			n := 1
			if p == "/video" {
				n = 50
			}
			var segs []timedSegment
			for i := 0; i < n; i++ {
				segs = append(segs, timedSegment{uri: fmt.Sprintf("%s%d.m4s", p, i), at: base.Add(time.Duration(i) * 1600 * time.Millisecond)})
			}
			return response(r, 200, []byte(mediaPlaylist(1, "init.mp4", segs)+"#EXT-X-ENDLIST\n")), nil
		}
		return response(r, 200, []byte("body")), nil
	}))
	v := &trackWorker{app: app, name: "video", url: "https://cdn.test/video", writer: io.Discard}
	a := &trackWorker{app: app, name: "audio", url: "https://cdn.test/audio", writer: io.Discard}
	result := New(app, config.ChannelConfig{MaxDuration: 1}, "").capture(context.Background(), v, a, Result{}, nil)
	if result.Err == nil || v.segmentsWritten != 1 || a.segmentsWritten != 1 {
		t.Fatalf("video=%.1fs audio=%.1fs status=%v err=%v", v.duration, a.duration, result.Status, result.Err)
	}
}

func TestChangingURIDoesNotCancelActiveTransfer(t *testing.T) {
	base := time.Now()
	var hits atomic.Int32
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/list" {
			return response(r, 200, []byte(mediaPlaylist(1, "init.mp4", []timedSegment{{uri: fmt.Sprintf("1.m4s?token=%d", hits.Add(1)), at: base}}))), nil
		}
		if r.URL.Path == "/1.m4s" {
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-time.After(60 * time.Millisecond):
			}
		}
		return response(r, 200, []byte("body")), nil
	}))
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/list", writer: io.Discard, retryWindow: 100 * time.Millisecond}
	initial, fetchErr := w.fetchPlaylist(context.Background())
	if fetchErr != nil {
		t.Fatal(fetchErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	events := make(chan trackEvent, 8)
	go w.run(ctx, initial, 0, events, 10*time.Millisecond)
	var err error
	for event := range events {
		if event.done {
			err = event.err
			break
		}
		if event.progress.duration > 0 {
			cancel()
		}
	}
	if hits.Load() < 2 || w.segmentsWritten != 1 || err != context.Canceled {
		t.Fatalf("polls=%d written=%d err=%v", hits.Load(), w.segmentsWritten, err)
	}
}

func TestRejectUndecodableVideoWithIntactMetadata(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	path := filepath.Join(t.TempDir(), "damaged.mkv")
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=10", "-f", "lavfi", "-i", "anullsrc=r=48000", "-t", "2", "-c:v", "mpeg4", "-g", "5", "-c:a", "aac", path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	if err := checkOffsetAndDuration(t.Context(), path, trackDurations{}, math.NaN()); err != nil {
		t.Fatal(err)
	}
	// Destroy one MPEG-4 picture start code while preserving the Matroska
	// headers, packet lengths, timestamps and duration tags.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	offset := bytes.LastIndex(data, []byte{0, 0, 1, 0xb6})
	if offset < 0 {
		t.Fatal("missing MPEG-4 picture")
	}
	data[offset+3] = 0xff
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err = checkOffsetAndDuration(t.Context(), path, trackDurations{}, math.NaN()); err == nil || !strings.Contains(err.Error(), "decode at") {
		t.Fatalf("damaged video passed metadata checks without decoder failure: %v", err)
	}
}

// A slow audio request must not stop discovery on a sliding video playlist.
// Release audio only after video has downloaded the last advertised fragment.
func TestRotationDownloadsAheadWhileAudioStalls(t *testing.T) {
	base := time.Now().UTC()
	var polls atomic.Int32
	videoReady := make(chan struct{})
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		switch path {
		case "/video.m3u8", "/audio.m3u8":
			first, last := 1, 4
			if path == "/video.m3u8" {
				first = int(polls.Add(1))
				last = first
			}
			var segments []timedSegment
			for i := first; i <= last; i++ {
				segments = append(segments, timedSegment{uri: fmt.Sprintf("%s%d.m4s", path[1:2], i), at: base.Add(time.Duration(i-1) * 1600 * time.Millisecond)})
			}
			body := mediaPlaylist(uint64(first), "init.mp4", segments)
			if last == 4 {
				body += "#EXT-X-ENDLIST\n"
			}
			return response(r, 200, []byte(body)), nil
		case "/a1.m4s":
			select {
			case <-videoReady:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		case "/v4.m4s":
			close(videoReady)
		}
		return response(r, 200, []byte(path)), nil
	}))
	var video, audio bytes.Buffer
	v := &trackWorker{app: app, name: "video", url: "https://cdn.test/video.m3u8", writer: &video}
	a := &trackWorker{app: app, name: "audio", url: "https://cdn.test/audio.m3u8", writer: &audio}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := New(app, config.ChannelConfig{MaxDuration: 120}, "").capture(ctx, v, a, Result{}, nil)
	if ctx.Err() != nil || result.Err != nil || video.String() != "/init.mp4/v1.m4s/v2.m4s/v3.m4s/v4.m4s" || audio.String() != "/init.mp4/a1.m4s/a2.m4s/a3.m4s/a4.m4s" {
		t.Fatalf("polls=%d video=%q audio=%q result=%+v ctx=%v", polls.Load(), video.String(), audio.String(), result, ctx.Err())
	}
}
