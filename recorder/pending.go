package recorder

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// No worker can have more than one outstanding result, even on cancellation.
func (c *collector) accept(r downloadResult) error {
	w := c.w
	j := r.job
	if c.pending[j.segment.SeqId] != j {
		close(r.release)
		return nil
	}
	j.ready, j.err = true, r.err
	if r.err != nil {
		// Commit may need this same worker to fetch the successor.
		close(r.release)
		return nil
	}
	c.downloaded++
	if prev := c.pending[j.segment.SeqId-1]; w.peer != nil && canBridge(prev, j) {
		prev.successor.Store(true)
	}
	if j.segment.SeqId == c.next || c.ctx.Err() != nil {
		j.body, j.release = r.body, r.release
		return nil
	}
	defer close(r.release)
	if c.spooled+int64(len(r.body)) > 64<<20 {
		return fmt.Errorf("%s recovery spool exceeds 64 MiB", w.name)
	}
	var err error
	if c.spool == "" {
		if err = w.app.Prepare(); err != nil {
			return err
		}
		c.spool, err = os.MkdirTemp(w.app.WorkDir, "recd-pending-*")
		if err != nil {
			return err
		}
	}
	j.path = filepath.Join(c.spool, strconv.FormatUint(j.segment.SeqId, 10))
	n := int64(len(r.body))
	if w.app.Spool.Add(n) > w.app.SpoolMiB<<20 {
		w.app.Spool.Add(-n)
		return fmt.Errorf("shared recovery spool exceeds configured limit")
	}
	c.spooled += n
	if err = os.WriteFile(j.path, r.body, 0600); err != nil {
		return err
	}

	return nil
}

func (c *collector) discard(j *segmentJob) error {
	w := c.w
	w.app.Skips.Add(1)
	c.discarded++
	if j.path != "" {
		n := fileSize(j.path)
		if err := os.Remove(j.path); err != nil {
			return err
		}
		c.spooled -= n
		w.app.Spool.Add(-n)
	}
	if j.release != nil {
		close(j.release)
	}
	j.cancel()
	w.app.Pending.Add(-1)
	delete(c.pending, c.next)
	c.next++
	return nil
}
