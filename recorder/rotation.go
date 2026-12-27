package recorder

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Both collectors pause immediately before their next complete segment.
// This lets us change files without resetting either playlist cursor. Network
// workers continue during the handoff. At most one previous pair is merging.
type rotation struct {
	recorder     *Recorder
	video, audio *trackWorker
	path         string
	merging      chan Result
}

func (rot *rotation) wait() error {
	if rot.merging == nil {
		return nil
	}
	result := <-rot.merging
	rot.merging = nil
	return result.Err
}

func (rot *rotation) cut(reason Status) error {
	if err := rot.wait(); err != nil {
		return err
	}
	r := rot.recorder
	next, err := nextOutputPath(r.cfg.Pattern, r.cfg.Username, time.Now())
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(next), 0755); err != nil {
		return err
	}
	v, a := rot.video, rot.audio
	oldV, oldA := v.writer.(*os.File), a.writer.(*os.File)
	nv, err := newTrack("video", v.initData)
	if err != nil {
		return err
	}
	na, err := newTrack("audio", a.initData)
	if err != nil {
		nv.Close()
		os.Remove(nv.Name())
		return err
	}
	result := Result{expected: expectedTracks(v, a), Path: rot.path, Status: reason, MediaDuration: durationFromSeconds(max(v.duration, a.duration))}
	rot.path = next
	for w, f := range map[*trackWorker]*os.File{v: nv, a: na} {
		w.writer = f
		w.mediaStart = time.Time{}
		w.duration = 0
		w.size = int64(len(w.initData))
		w.segmentsWritten = 0
	}
	done := make(chan Result, 1)
	rot.merging = done
	go func() {
		start := time.Now()
		if err := errors.Join(oldV.Close(), oldA.Close()); err != nil {
			result.Err = fmt.Errorf("closing rotated tracks %s and %s: %w", oldV.Name(), oldA.Name(), err)
		} else {
			finalizeRecording(r.app, r.cfg.Username, oldV.Name(), oldA.Name(), result.Path, &result)
		}
		r.app.Logger.Info("recording rotated", "username", r.cfg.Username, "path", result.Path, "status", result.Status, "media_duration", result.MediaDuration, "merge_time", time.Since(start), "error", result.Err)
		done <- result
	}()
	return nil
}

func newTrack(name string, init []byte) (*os.File, error) {
	f, err := os.CreateTemp("", "rec_"+name+"_*.bin")
	if err != nil {
		return nil, err
	}
	if err = writeAll(f, init); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}
