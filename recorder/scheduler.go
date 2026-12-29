package recorder

import (
	"context"
	"fmt"
	"os"

	"github.com/Eyevinn/hls-m3u8/m3u8"
)

func (c *collector) add(seg *m3u8.MediaSegment, guessed bool) error {
	w := c.w
	if len(c.pending) >= maxPendingSegments {
		return fmt.Errorf("%s recovery backlog exceeded %d", w.name, maxPendingSegments)
	}
	jobCtx, stop := context.WithCancel(c.ctx)
	w.app.Pending.Add(1)
	c.pending[seg.SeqId] = &segmentJob{segment: seg, ctx: jobCtx, cancel: stop, guessed: guessed}
	return nil
}

func (c *collector) ingest(media *m3u8.MediaPlaylist, start int) error {
	w := c.w
	segments, err := playlistSegments(media, start)
	if err != nil {
		return err
	}
	w.targetDuration = float64(media.TargetDuration)
	if len(segments) > 0 {
		for seq, j := range c.pending {
			if seq < segments[0].SeqId {
				j.retired.Store(true)
			}
		}
	}
	if len(segments) > 0 && w.haveLastSeq {
		last := segments[len(segments)-1]
		if last.SeqId < w.lastSeq {
			if !last.ProgramDateTime.IsZero() && !w.mediaEnd.IsZero() && !last.ProgramDateTime.Before(w.mediaEnd) {
				return &requestError{err: fmt.Errorf("%s media sequence moved backwards", w.name)}
			}
			return nil
		}
	}
	for _, seg := range segments {
		if c.newest == nil {
			c.next = seg.SeqId
			if w.haveLastSeq {
				c.next = w.lastSeq + 1
			}
		}
		if seg.SeqId < c.next {
			continue
		}
		if old := c.pending[seg.SeqId]; old != nil {
			if !old.guessed && (old.started || old.segment.URI == seg.URI) {
				// Rotating signed URLs must not restart a slow but healthy transfer.
				// A retry can use the newest URL within the original time budget.
				sameMap := old.segment.Map == seg.Map || (old.segment.Map != nil && seg.Map != nil && *old.segment.Map == *seg.Map)
				if old.started && !old.ready && sameMap && seg.URI != old.segment.URI && seg.ProgramDateTime.Equal(old.segment.ProgramDateTime) && seg.Duration == old.segment.Duration && !seg.Discontinuity {
					if uri, e := resolveURL(w.url, seg.URI); e == nil {
						old.latestURL.Store(&uri)
					}
				}
				if seg.Discontinuity && !old.segment.Discontinuity {
					return &requestError{err: fmt.Errorf("%s discontinuity at pending sequence %d", w.name, seg.SeqId)}
				}
				continue
			}
			old.cancel()
			if old.path != "" {
				n := fileSize(old.path)
				c.spooled -= n
				w.app.Spool.Add(-n)
				if err := os.Remove(old.path); err != nil {
					return err
				}
			}
			w.app.Pending.Add(-1)
			delete(c.pending, seg.SeqId)
		}
		if c.newest != nil && seg.SeqId > c.newest.SeqId+1 {
			if seg.SeqId-c.newest.SeqId > maxPendingSegments {
				return &requestError{err: fmt.Errorf("%s unrecoverable sequence gap", w.name)}
			}
			for seq := c.newest.SeqId + 1; seq < seg.SeqId; seq++ {
				if recovered := recoverSegment(c.newest, seg, seq); recovered != nil {
					if err := c.add(recovered, true); err != nil {
						return err
					}
				}
			}
		}
		if err := c.add(seg, false); err != nil {
			return err
		}
		if c.newest == nil || seg.SeqId >= c.newest.SeqId {
			c.newest = seg
		}
	}
	c.closed = media.Closed
	if c.closed && c.newest != nil && !c.newest.ProgramDateTime.IsZero() {
		end := c.newest.ProgramDateTime.Add(durationFromSeconds(c.newest.Duration))
		w.terminal.Store(&end)
	}
	return nil
}
