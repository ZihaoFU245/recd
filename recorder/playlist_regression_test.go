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

	"github.com/grafov/m3u8"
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
	for _, seq := range []uint64{99, 100} {
		w := &trackWorker{app: testApp(nil), name: "video", haveLastSeq: true, lastSeq: 100}
		segments := []*m3u8.MediaSegment{{SeqId: seq, URI: "old.m4s"}}
		if err := w.processSegments(context.Background(), segments); err != nil {
			t.Fatalf("stopped on first unchanged response: %v", err)
		}
		w.lastProgress = time.Now().Add(-minStallWindow)
		err := w.processSegments(context.Background(), segments)
		var requestErr *requestError
		if !errors.As(err, &requestErr) || !strings.Contains(err.Error(), "no media progress") {
			t.Fatalf("persistent stall did not request a new session: %v", err)
		}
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

func TestForwardSequenceGapsKeepRecording(t *testing.T) {
	for _, track := range []string{"video", "audio"} {
		t.Run(track, func(t *testing.T) {
			var output bytes.Buffer
			app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
				return response(request, http.StatusOK, []byte(request.URL.Path)), nil
			}))
			w := &trackWorker{app: app, name: track, url: "https://segments.test/media.m3u8", writer: &output}
			base := time.Now().UTC()
			// Reproduce both gaps from the logs, including overlap and a gap
			// within one batch. Already written segments must not be repeated.
			for _, batch := range [][]uint64{{1168}, {1170, 1171}, {1170, 1171}, {1186, 1190}} {
				var segments []*m3u8.MediaSegment
				for _, seq := range batch {
					segments = append(segments, &m3u8.MediaSegment{
						SeqId: seq, URI: fmt.Sprintf("%d.m4s", seq), Duration: 2,
						ProgramDateTime: base.Add(time.Duration(seq) * 2 * time.Second),
						Map:             &m3u8.Map{URI: "init.mp4"},
					})
				}
				if err := w.processSegments(context.Background(), segments); err != nil {
					t.Fatalf("gap stopped recording: %v", err)
				}
			}
			if want := "/init.mp4/1168.m4s/1170.m4s/1171.m4s/1186.m4s/1190.m4s"; output.String() != want {
				t.Fatalf("output = %q, want %q", output.String(), want)
			}
			if w.lastSeq != 1190 || w.segmentsWritten != 5 || w.missedSegments != 18 || w.duration != 10 {
				t.Fatalf("incorrect progress: %+v", w)
			}
			if want := base.Add(2382 * time.Second); !w.mediaEnd.Equal(want) {
				t.Fatalf("media timestamp = %v, want %v", w.mediaEnd, want)
			}
		})
	}
}

func TestSequenceGapStillRejectsStreamChanges(t *testing.T) {
	for _, discontinuity := range []bool{false, true} {
		var output bytes.Buffer
		app := testApp(roundTripFunc(func(request *http.Request) (*http.Response, error) {
			return response(request, http.StatusOK, []byte(request.URL.Path)), nil
		}))
		w := &trackWorker{app: app, name: "video", url: "https://segments.test/media.m3u8", writer: &output}
		if err := w.processSegments(context.Background(), []*m3u8.MediaSegment{{SeqId: 1, URI: "1.m4s", Map: &m3u8.Map{URI: "old.mp4"}}}); err != nil {
			t.Fatal(err)
		}
		err := w.processSegments(context.Background(), []*m3u8.MediaSegment{{SeqId: 3, URI: "3.m4s", Discontinuity: discontinuity, Map: &m3u8.Map{URI: "new.mp4"}}})
		if err == nil || output.String() != "/old.mp4/1.m4s" {
			t.Fatalf("stream change after gap accepted: err=%v output=%q", err, output.String())
		}
	}
}
