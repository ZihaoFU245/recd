package config

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLimitsAndDrain(t *testing.T) {
	limits := DefaultLimits()
	limits.Downloads = 1
	limits.Finalizers = 1
	limits.FinalizeTimeout = 20 * time.Millisecond
	r, err := NewResources(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	release, err := r.Download(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = r.Download(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("download limit: %v", err)
	}
	release()
	active, done, err := r.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	select {
	case <-active.Done():
	case <-time.After(time.Second):
		t.Fatal("deadline did not expire")
	}
	queued := make(chan error, 1)
	go func() {
		_, release, err := r.Finalize()
		if release != nil {
			release()
		}
		queued <- err
	}()
	r.Abort()
	if err = <-queued; !errors.Is(err, context.Canceled) {
		t.Fatalf("drain: %v", err)
	}
}

func TestInvalidLimitsAndDiskReserve(t *testing.T) {
	l := DefaultLimits()
	l.WorkDir = t.TempDir()
	l.ReserveMiB = 1 << 40
	r, err := NewResources(l)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if r.Prepare() == nil {
		t.Fatal("impossible disk reservation accepted")
	}
	l.Workers = 0
	if _, err = NewResources(l); err == nil {
		t.Fatal("zero workers accepted")
	}
}
