package recorder

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"recd/config"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

func TestRecoverInterruptedPair(t *testing.T) {
	app := testApp(nil)
	app.WorkDir = t.TempDir()
	lock, err := OpenWorkspace(app)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if other, err := OpenWorkspace(app); err == nil {
		other.Close()
		t.Fatal("second workspace owner")
	}
	dest := filepath.Join(t.TempDir(), "output.mkv")
	r := New(app, config.ChannelConfig{Username: "test"}, "")
	v, a, err := r.newPair(dest, []byte("video"), []byte("audio"))
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
	a.Close()
	want := trackDurations{video: 10, audio: 9.9, hasOffset: true, playlistOffset: 100 * time.Millisecond}
	if err = saveExpectations(v.Name(), a.Name(), want); err != nil {
		t.Fatal(err)
	}
	old := finalizeMediaFiles
	defer func() { finalizeMediaFiles = old }()
	finalizeMediaFiles = func(_ context.Context, _ trackDurations, v, a, out string) error { return fmt.Errorf("interrupted") }
	if done, err := StartRecovery(app, lock); err == nil {
		<-done
	} else {
		t.Fatal(err)
	}
	assertExists(t, v.Name())
	assertExists(t, a.Name())
	lock.Close()
	lock, err = OpenWorkspace(app)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	finalizeMediaFiles = func(_ context.Context, got trackDurations, v, a, out string) error {
		if got != want {
			return fmt.Errorf("lost timing metadata: %+v", got)
		}
		return os.WriteFile(out, []byte("merged"), 0600)
	}
	if done, err := StartRecovery(app, lock); err == nil {
		<-done
	} else {
		t.Fatal(err)
	}
	assertExists(t, dest)
	if _, err = os.Stat(filepath.Dir(v.Name())); !os.IsNotExist(err) {
		t.Fatal("published session still present")
	}
}

func TestWorkerPanicReturnsError(t *testing.T) {
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, ".mp4") {
			return response(r, 200, []byte("init")), nil
		}
		panic("bad downloader")
	}))
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media", writer: io.Discard}
	playlist := mediaPlaylist(1, "init.mp4", []timedSegment{{uri: "1.m4s", at: time.Now()}}) + "#EXT-X-ENDLIST\n"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := w.collect(ctx, decodeMedia(t, playlist), 0, make(chan trackEvent, 8), time.Second)
	if err == nil || !strings.Contains(err.Error(), "bad downloader") || app.Pending.Load() != 0 {
		t.Fatalf("panic result: %v", err)
	}
}

func TestFinalizeDeadlineKillsProbe(t *testing.T) {
	app := testApp(nil)
	dir := t.TempDir()
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(dir, "ffprobe"), []byte("#!/bin/sh\nexec sleep 10\n"), 0700); err != nil {
		t.Fatal(err)
	}
	app.FinalizeTimeout = 100 * time.Millisecond
	v := writeFile(t, dir, "video", []byte("video"))
	a := writeFile(t, dir, "audio", []byte("audio"))
	var result Result
	start := time.Now()
	finalizeRecording(app, "deadline", v, a, filepath.Join(dir, "out.mkv"), &result)
	if result.Err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("probe deadline: %v", result.Err)
	}
	assertExists(t, v)
	assertExists(t, a)
}

func BenchmarkConcurrentChannels(b *testing.B) {
	const channels = 8
	const segments = 16
	l := config.DefaultLimits()
	l.Downloads = 8
	l.WorkDir = b.TempDir()
	l.ReserveMiB = 0
	data := make([]byte, 256<<10)
	var active, peak atomic.Int64
	app := testApp(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for prev := peak.Load(); n > prev; prev = peak.Load() {
			if peak.CompareAndSwap(prev, n) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		return response(req, 200, data), nil
	}))
	app.Resources, _ = config.NewResources(l)
	defer app.Abort()
	var list []timedSegment
	now := time.Now()
	for i := range segments {
		list = append(list, timedSegment{uri: fmt.Sprintf("%d.m4s", i), at: now.Add(time.Duration(i) * 1600 * time.Millisecond)})
	}
	body := mediaPlaylist(1, "init.mp4", list) + "#EXT-X-ENDLIST\n"
	b.ReportAllocs()
	b.SetBytes(channels * 2 * segments * int64(len(data)))
	for b.Loop() {
		var wg sync.WaitGroup
		for range channels * 2 {
			wg.Go(func() {
				w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media", writer: io.Discard}
				playlist, _, err := m3u8.DecodeFrom(strings.NewReader(body), true)
				if err == nil {
					err = w.collect(context.Background(), playlist.(*m3u8.MediaPlaylist), 0, make(chan trackEvent, 64), time.Second)
				}
				if err != nil || w.segmentsWritten != segments {
					b.Errorf("segments=%d err=%v", w.segmentsWritten, err)
				}
			})
		}
		wg.Wait()
		if app.Pending.Load() != 0 || app.Spool.Load() != 0 || peak.Load() > int64(l.Downloads) {
			b.Fatal("resources not bounded")
		}
	}
	b.ReportMetric(float64(peak.Load()), "peak_requests")
}
