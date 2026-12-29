package recorder

import (
	"bytes"
	"context"
)

// Each downloader owns its response buffer. The shared HTTP client is safe for
// concurrent requests; sequence state and the output writer have one owner.
func (w *trackWorker) downloader() *trackWorker {
	window := w.retryWindow
	if window <= 0 {
		window = minStallWindow
	}
	return &trackWorker{
		app: w.app, username: w.username, name: w.name,
		owner: w.owner, master: w.master, strictMedia: w.strictMedia,
		url: w.url, referer: w.referer,
		retryWindow: window, retryInterval: w.retryInterval,
	}
}

// Downloaders lend their buffer until the coordinator writes it or spills it
// to disk. Only out-of-order results need a temporary file.
func (w *trackWorker) downloadLoop(ctx context.Context, jobs <-chan *segmentJob, finished chan<- downloadResult) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			body, err := w.downloadSegment(job.ctx, job)
			release := make(chan struct{})
			finished <- downloadResult{job, body, release, err}
			select {
			case <-release:
				// Idle downloaders should not pin a large response until the next job.
				if w.bodyBuf.Cap() > maxReusableBuffer {
					w.bodyBuf = bytes.Buffer{}
				}
			case <-ctx.Done():
				return
			}
		}
	}
}
