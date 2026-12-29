package recorder

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"recd/config"
)

// Opt-in only. A producer writes atomic HLS updates into a private directory.
// One recorder drains ENDLIST and a second exercises cancellation while live.
func TestLiveHLS(t *testing.T) {
	dir := os.Getenv("RECD_LIVE_DIR")
	out := os.Getenv("RECD_LIVE_OUTPUT")
	if dir == "" || out == "" {
		t.Skip("requires RECD_LIVE_DIR and RECD_LIVE_OUTPUT")
	}
	server := httptest.NewServer(http.FileServer(http.Dir(dir)))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	for _, file := range []string{"master.m3u8", "video.m3u8", "audio.m3u8"} {
		for fileSize(filepath.Join(dir, file)) == 0 {
			if err := waitFor(ctx, 100*time.Millisecond); err != nil {
				t.Fatal(file, err)
			}
		}
	}
	app := config.NewAppContext(slog.Default(), nil, false)
	defer app.Close()
	limits := config.DefaultLimits()
	limits.WorkDir = filepath.Join(out, ".working")
	limits.Downloads = 3
	limits.Finalizers = 1
	resources, err := config.NewResources(limits)
	if err != nil {
		t.Fatal(err)
	}
	app.Resources = resources
	workspace, err := OpenWorkspace(app)
	if err != nil {
		t.Fatal(err)
	}
	defer workspace.Close()
	run := func(ctx context.Context, dir string) Result {
		return New(app, config.ChannelConfig{Username: "camera", Pattern: filepath.Join(dir, "camera")}, server.URL+"/master.m3u8").Run(ctx)
	}
	secondary := make(chan Result, 1)
	scratch := t.TempDir()
	go func() {
		short, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		secondary <- run(short, scratch)
	}()
	result := run(ctx, out)
	other := <-secondary
	for _, recording := range []Result{result, other} {
		if recording.Err != nil || recording.Filesize == 0 || recording.MediaDuration < 5*time.Second {
			t.Errorf("live recording: %+v", recording)
		}
	}
	if ctx.Err() != nil || result.MediaDuration < 20*time.Second || app.Spool.Load() != 0 || app.Pending.Load() != 0 || app.Sessions.Load() != 0 {
		t.Errorf("incomplete live capture: %+v", result)
	}
	app.Report(app.Logger, result.Duration)
}
