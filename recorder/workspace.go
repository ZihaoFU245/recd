package recorder

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"recd/config"
)

// A private directory per pair keeps rotated files independent. Only the
// output destination and channel are persisted, never signed URLs or headers.
type manifest struct {
	Username     string
	Output       string
	Video, Audio float64
	Offset       time.Duration
	HasOffset    bool
}

func (r *Recorder) newPair(output string, video, audio []byte) (*os.File, *os.File, error) {
	if err := r.app.Prepare(); err != nil {
		return nil, nil, err
	}
	dest, err := filepath.Abs(output)
	if err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp(r.app.WorkDir, "session-*")
	if err != nil {
		return nil, nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.RemoveAll(dir)
		}
	}()
	data, err := json.Marshal(manifest{Username: r.cfg.Username, Output: dest})
	if err != nil {
		return nil, nil, err
	}
	if err = os.WriteFile(filepath.Join(dir, "session.json"), data, 0600); err != nil {
		return nil, nil, err
	}
	v, err := newTrack(dir, "video", video)
	if err != nil {
		return nil, nil, err
	}
	a, err := newTrack(dir, "audio", audio)
	if err != nil {
		v.Close()
		return nil, nil, err
	}
	ok = true
	return v, a, nil
}

func newTrack(dir, name string, init []byte) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, name+".bin"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err = writeAll(f, init); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func managedPair(video, audio string) bool {
	dir := filepath.Dir(video)
	if filepath.Base(video) != "video.bin" || filepath.Join(dir, "audio.bin") != audio || !strings.HasPrefix(filepath.Base(dir), "session-") {
		return false
	}
	return true
}

func saveExpectations(video, audio string, t trackDurations) error {
	if !managedPair(video, audio) {
		return nil
	}
	path := filepath.Join(filepath.Dir(video), "session.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(data, &m); err != nil {
		return err
	}
	m.Video, m.Audio, m.Offset, m.HasOffset = t.video, t.audio, t.playlistOffset, t.hasOffset
	data, err = json.Marshal(m)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(video), ".timing-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, err = temp.Write(data)
	closeErr := temp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(temp.Name(), path)
}

func cleanPair(video, audio string) {
	if !managedPair(video, audio) {
		return
	}
	dir := filepath.Dir(video)
	if _, err := os.Stat(video); !os.IsNotExist(err) {
		return
	}
	if _, err := os.Stat(audio); !os.IsNotExist(err) {
		return
	}
	_ = os.Remove(filepath.Join(dir, "session.json"))
	_ = os.Remove(dir)
}

// Lock before enumerating, so another daemon cannot merge active writers.
func OpenWorkspace(app *config.AppContext) (*os.File, error) {
	if err := app.Prepare(); err != nil {
		return nil, err
	}
	dir, err := os.Open(app.WorkDir)
	if err != nil {
		return nil, err
	}
	info, err := dir.Stat()
	if err != nil {
		dir.Close()
		return nil, err
	}
	if info.Mode().Perm()&0022 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		dir.Close()
		return nil, fmt.Errorf("work directory must be owned by this user and not writable by group or others")
	}
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		dir.Close()
		return nil, fmt.Errorf("lock work directory: %w", err)
	}
	return dir, nil
}

// Snapshot before starting capture. Failed or incomplete pairs remain intact.
func StartRecovery(app *config.AppContext, workspace *os.File) (<-chan struct{}, error) {
	entries, err := workspace.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, entry := range entries {
			if app.Draining() {
				return
			}
			if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "session-") {
				continue
			}
			dir := filepath.Join(app.WorkDir, entry.Name())
			var err error
			if failure := guardWorker(func() { err = recoverPair(app, dir) }); failure != nil {
				err = failure
			}
			if err != nil {
				app.Logger.Warn("retaining interrupted recording", "directory", dir, "error", err)
			}
		}
	}()
	return done, nil
}

func recoverPair(app *config.AppContext, dir string) error {
	var m manifest
	data, err := os.ReadFile(filepath.Join(dir, "session.json"))
	if err != nil {
		return err
	}
	if err = json.Unmarshal(data, &m); err != nil {
		return err
	}
	if !filepath.IsAbs(m.Output) || filepath.Ext(m.Output) != ".mkv" || m.Username == "" {
		return fmt.Errorf("invalid session manifest")
	}
	v, a := filepath.Join(dir, "video.bin"), filepath.Join(dir, "audio.bin")
	for _, path := range []string{v, a} {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("incomplete track %s", path)
		}
	}
	result := Result{expected: trackDurations{video: m.Video, audio: m.Audio, hasOffset: m.HasOffset, playlistOffset: m.Offset}}
	finalizeRecording(app, m.Username, v, a, m.Output, &result)
	if result.Err == nil {
		app.Logger.Info("recovered interrupted recording", "path", result.Path)
	}
	return result.Err
}
