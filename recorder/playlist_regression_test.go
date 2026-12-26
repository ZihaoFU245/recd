package recorder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

func TestStalePlaylistDoesNotSplitRecording(t *testing.T) {
	var output bytes.Buffer
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return response(request, http.StatusOK, []byte(request.URL.Path)), nil
	}))
	w := &trackWorker{app: app, name: "video", url: "https://segments.test/video.m3u8", writer: &output}
	base := time.Now().UTC()
	for _, seq := range []uint64{100, 99, 100, 101} {
		playlist := mediaPlaylist(seq, "init.mp4", []timedSegment{{uri: fmt.Sprintf("%d.m4s", seq), at: base.Add(time.Duration(seq) * time.Second)}})
		if err := w.processPlaylist(context.Background(), decodeMedia(t, playlist), 0); err != nil {
			t.Fatalf("playlist %d split recording: %v", seq, err)
		}
	}
	if output.String() != "/init.mp4/100.m4s/101.m4s" || w.segmentsWritten != 2 {
		t.Fatalf("stale response duplicated or lost media: %q (%d segments)", output.String(), w.segmentsWritten)
	}
}

func TestPlaylistMapFollowsSelectedSegments(t *testing.T) {
	// A stream can start recording after a map transition that still appears
	// in the sliding window. The first map belongs only to skipped segments.
	playlist := `#EXTM3U
#EXT-X-VERSION:7
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:10
#EXT-X-MAP:URI="old.mp4"
#EXTINF:1.6,
10.m4s
#EXT-X-DISCONTINUITY
#EXT-X-MAP:URI="new.mp4"
#EXTINF:1.6,
11.m4s
#EXTINF:1.6,
12.m4s
`
	for _, start := range []int{1, 2} {
		var output bytes.Buffer
		app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
			if request.URL.Path == "/old.mp4" {
				t.Error("requested initialization for skipped media")
			}
			return response(request, http.StatusOK, []byte(request.URL.Path)), nil
		}))
		w := &trackWorker{app: app, name: "video", url: "https://segments.test/video.m3u8", writer: &output}
		if err := w.processPlaylist(context.Background(), decodeMedia(t, playlist), start); err != nil {
			t.Fatalf("start %d split recording: %v", start, err)
		}
		// Polling the same window must not reapply the old header map.
		if err := w.processPlaylist(context.Background(), decodeMedia(t, playlist), 0); err != nil {
			t.Fatalf("overlapping playlist split recording: %v", err)
		}
		want := "/new.mp4/12.m4s"
		if start == 1 {
			want = "/new.mp4/11.m4s/12.m4s"
		}
		if output.String() != want {
			t.Fatalf("start %d: output %q, want %q", start, output.String(), want)
		}
	}
}

func decodeMedia(t *testing.T, body string) *m3u8.MediaPlaylist {
	t.Helper()
	playlist, _, err := m3u8.DecodeFrom(strings.NewReader(body), true)
	if err != nil {
		t.Fatal(err)
	}
	return playlist.(*m3u8.MediaPlaylist)
}

func TestUnchangedPlaylistsHaveBoundedWait(t *testing.T) {
	body := strings.Replace(mediaPlaylist(100, "init.mp4", []timedSegment{{uri: "100.m4s", at: time.Now()}}), "1.600000", "0.8", 1)
	app := testApp(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/media.m3u8" {
			return response(r, 200, []byte(strings.Replace(body, "TARGETDURATION:2", "TARGETDURATION:1", 1))), nil
		}
		return response(r, 200, []byte(r.URL.Path)), nil
	}))
	w := &trackWorker{app: app, name: "video", url: "https://cdn.test/media.m3u8", writer: &bytes.Buffer{}, retryWindow: time.Millisecond * 30}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := w.collect(ctx, decodeMedia(t, body), 0, make(chan trackEvent, 8), 50*time.Millisecond)
	var req *requestError
	if !errors.As(err, &req) || !strings.Contains(err.Error(), "no media progress") || w.segmentsWritten != 1 {
		t.Fatalf("stall: %v", err)
	}
}

func TestPlaylistRetainsMapChangeOnSkippedSegment(t *testing.T) {
	app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return response(request, http.StatusOK, []byte(request.URL.Path)), nil
	}))
	var output bytes.Buffer
	w := &trackWorker{app: app, name: "video", url: "https://segments.test/video.m3u8", writer: &output}
	if err := w.writeInitMap(context.Background(), &m3u8.Map{URI: "old.mp4"}); err != nil {
		t.Fatal(err)
	}
	w.haveLastSeq, w.lastSeq = true, 10
	media := decodeMedia(t, `#EXTM3U
#EXT-X-VERSION:7
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:10
#EXT-X-MAP:URI="new.mp4"
#EXTINF:1.6,
10.m4s
#EXTINF:1.6,
11.m4s
`)
	err := w.processPlaylist(context.Background(), media, 0)
	if err == nil || !strings.Contains(err.Error(), "initialization segment changed") || output.String() != "/old.mp4" {
		t.Fatalf("appended media with incompatible inherited map: err=%v output=%q", err, output.String())
	}
}

// Exercise the real collector with a finite window, without starting a poller.
func (w *trackWorker) processPlaylist(ctx context.Context, p *m3u8.MediaPlaylist, start int) error {
	p.Closed = true
	w.retryWindow = 100 * time.Millisecond
	w.retryInterval = 5 * time.Millisecond
	return w.collect(ctx, p, start, make(chan trackEvent, 32), time.Second)
}
func (w *trackWorker) processSegments(ctx context.Context, segs []*m3u8.MediaSegment) error {
	p, err := m3u8.NewMediaPlaylist(0, uint(len(segs)))
	if err != nil {
		return err
	}
	p.SeqNo = segs[0].SeqId
	for _, seg := range segs {
		if seg != nil {
			if err := p.AppendSegment(seg); err != nil {
				return err
			}
		}
	}
	return w.processPlaylist(ctx, p, 0)
}
