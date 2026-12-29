package recorder

import (
	"errors"
	"fmt"
	"os"
)

func (c *collector) commit() error {
	w := c.w
	for j := c.pending[c.next]; j != nil && j.ready; j = c.pending[c.next] {
		if j.err != nil {
			var failure *requestError
			if w.peer != nil && errors.As(j.err, &failure) && failure.missing {
				// A 410 may finish before the next in-flight download.
				after := c.pending[c.next+1]
				if after != nil && !after.ready && c.ctx.Err() == nil {
					return nil
				}
				if !canBridge(j, after) {
					return fmt.Errorf("%s missing segment seq %d without a continuous successor: %w", w.name, c.next, j.err)
				}
				w.app.Logger.Warn("missing fragment, retaining later media with original timestamps",
					"username", w.username, "track", w.name, "sequence", c.next,
					"duration", j.segment.Duration, "startup", !w.haveLastSeq, "error", j.err)
				if err := c.discard(j); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("%s missing segment seq %d after retries: %w", w.name, c.next, j.err)
		}
		if j.segment.Discontinuity && w.haveLastSeq {
			return &requestError{err: fmt.Errorf("%s discontinuity at sequence %d", w.name, c.next)}
		}
		if err := w.writeInitMap(c.ctx, j.segment.Map); err != nil {
			return err
		}
		if (w.rotate || (w.peer != nil && !w.haveLastSeq)) && c.ctx.Err() == nil {
			gate := &writeGate{release: make(chan struct{}), start: j.segment.ProgramDateTime}
			c.events <- trackEvent{gate: gate, progress: &trackProgress{name: w.name, duration: w.duration, size: w.size, mediaEnd: w.mediaEnd}}
			for {
				released, err := c.service(gate.release, nil)
				if err != nil {
					// The supervisor owns the writers until it releases this gate.
					// Wake it on failure even when the peer is still retrying.
					if c.ctx.Err() == nil {
						c.events <- trackEvent{err: err}
					}
					<-gate.release
					return err
				}
				if released {
					break
				}
			}
			if c.pending[c.next] != j {
				// An explicit descriptor replaced the guess during the wait.
				if j.release != nil {
					close(j.release)
				}
				continue
			}
			if gate.skip {
				if err := c.discard(j); err != nil {
					return err
				}
				continue
			}
		}
		body := j.body
		if j.path != "" {
			var err error
			body, err = os.ReadFile(j.path)
			if err != nil {
				return err
			}
			if err = os.Remove(j.path); err != nil {
				return err
			}
			c.spooled -= int64(len(body))
			w.app.Spool.Add(-int64(len(body)))
		}
		uri, _ := resolveURL(w.url, j.segment.URI)
		// A terminal playlist fixes the peer's last possible timestamp. This
		// also applies to the cancellation drain and recordings without rotation.
		if w.peer != nil {
			if end := w.peer.terminal.Load(); end != nil {
				start := j.segment.ProgramDateTime
				if start.IsZero() {
					start = w.mediaEnd
				}
				if start.Add(durationFromSeconds(j.segment.Duration)).After(end.Add(maxInitialAVOffset)) {
					return &requestError{err: fmt.Errorf("%s sequence %d exceeds end of %s track", w.name, c.next, w.peer.name)}
				}
			}
		}
		if w.owner != nil {
			if err := w.app.CheckSpace(w.app.WorkDir); err != nil {
				return err
			}
		}
		if err := w.appendSegment(j.segment, body, uri); err != nil {
			return err
		}
		if j.release != nil {
			close(j.release)
		}
		j.cancel()
		w.app.Pending.Add(-1)
		delete(c.pending, c.next)
		c.next++
	}
	return nil
}
