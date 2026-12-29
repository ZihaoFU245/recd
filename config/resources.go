package config

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"
)

type Limits struct {
	WorkDir                          string
	Downloads, Finalizers, Workers   int
	SpoolMiB, ReserveMiB             int64
	FinalizeTimeout, ShutdownTimeout time.Duration
}

func DefaultLimits() Limits {
	return Limits{
		WorkDir:   "videos/.working",
		Downloads: 64, Finalizers: 2, Workers: 4,
		SpoolMiB: 256, ReserveMiB: 1024,
		FinalizeTimeout: 10 * time.Minute, ShutdownTimeout: 15 * time.Minute,
	}
}

type Resources struct {
	Limits
	downloads, finalizers    chan struct{}
	drain                    context.Context
	abort                    context.CancelFunc
	Spool, Sessions, Pending atomic.Int64
	Retries, Skips, Bytes    atomic.Int64
	Waiting, Segments        atomic.Int64
	ProbeDelay, Drift        atomic.Int64
}

func NewResources(l Limits) (*Resources, error) {
	if l.WorkDir == "" || l.Downloads < 1 || l.Downloads > 65536 ||
		l.Finalizers < 1 || l.Finalizers > 1024 || l.Workers < 1 || l.Workers > 256 ||
		l.SpoolMiB < 1 || l.SpoolMiB > 1<<40 || l.ReserveMiB < 0 || l.ReserveMiB > 1<<40 ||
		l.FinalizeTimeout <= 0 || l.ShutdownTimeout <= 0 {
		return nil, fmt.Errorf("invalid work directory, resource limits or timeouts")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Resources{Limits: l, downloads: make(chan struct{}, l.Downloads), finalizers: make(chan struct{}, l.Finalizers), drain: ctx, abort: cancel}, nil
}

func (r *Resources) Download(ctx context.Context) (func(), error) {
	select {
	case r.downloads <- struct{}{}:
		return func() { <-r.downloads }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Finalization survives capture cancellation, but shutdown bounds the entire queue.
func (r *Resources) Finalize() (context.Context, func(), error) {
	r.Waiting.Add(1)
	defer r.Waiting.Add(-1)
	select {
	case r.finalizers <- struct{}{}:
		if err := r.drain.Err(); err != nil {
			<-r.finalizers
			return nil, nil, err
		}
		ctx, cancel := context.WithTimeout(r.drain, r.FinalizeTimeout)
		return ctx, func() { cancel(); <-r.finalizers }, nil
	case <-r.drain.Done():
		return nil, nil, r.drain.Err()
	}
}

func (r *Resources) Draining() bool { return r.drain.Err() != nil }

func (r *Resources) Abort() { r.abort() }

func (r *Resources) Free(dir string) (int64, error) {
	var s syscall.Statfs_t
	if err := syscall.Statfs(dir, &s); err != nil {
		return 0, err
	}
	return int64(s.Bavail) * int64(s.Bsize), nil
}

func (r *Resources) CheckSpace(dir string) error {
	free, err := r.Free(dir)
	if err != nil {
		return err
	}
	if free < r.ReserveMiB<<20 {
		return fmt.Errorf("low free space in %s: %d bytes available", dir, free)
	}
	return nil
}

func (r *Resources) Prepare() error {
	if err := os.MkdirAll(r.WorkDir, 0700); err != nil {
		return err
	}
	return r.CheckSpace(r.WorkDir)
}

func (r *Resources) Report(log *slog.Logger, elapsed time.Duration) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	free, err := r.Free(r.WorkDir)
	log.Info("collector metrics",
		"sessions", r.Sessions.Load(), "downloads", len(r.downloads),
		"finalizers", len(r.finalizers), "queued_finalizers", r.Waiting.Load(),
		"pending", r.Pending.Load(), "spool_bytes", r.Spool.Load(), "retries", r.Retries.Load(),
		"skipped", r.Skips.Load(), "segments", r.Segments.Load(), "bytes_per_second", float64(r.Bytes.Swap(0))/elapsed.Seconds(),
		"peak_probe_delay", time.Duration(r.ProbeDelay.Swap(0)), "peak_av_drift", time.Duration(r.Drift.Swap(0)),
		"work_free_bytes", free, "disk_error", err,
		"heap_bytes", mem.HeapAlloc, "goroutines", runtime.NumGoroutine())
}

func ObservePeak(counter *atomic.Int64, d time.Duration) {
	for old := counter.Load(); old < int64(d); old = counter.Load() {
		if counter.CompareAndSwap(old, int64(d)) {
			return
		}
	}
}
