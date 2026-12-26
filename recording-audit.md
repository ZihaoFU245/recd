# Recording audit · 2026-12-26

## Follow-up verification

The findings below describe the pre-fix revision. The permanent regression
`TestRecorderRealMediaSurvivesBadReload` now serves two real fragment pairs,
injects an HTML response on the second video request and verifies a single
3.200-second MKV using FFprobe. The synthetic source is black video and silence.
The test exercises blocking playlist reload, retry, ENDLIST and the production
merger. Separate tests cover URL renewal, stale responses, corrected guessed
URIs, duplicate output names and rotation with late audio.

For the 256 KiB single-fragment benchmark including startup, allocation fell
from 1,143,446 bytes/op to approximately 329,000–334,000 bytes/op on Apple M5.
These values measure cumulative allocations per iteration. They do not measure
peak RSS or the cost of FFmpeg. See README.md for storage and rotation limits.

## Original investigation

Reviewed revision `733f603`. The existing race suite and Go vet passed. The findings below distinguish a reproduced failure from risks identified in source. No production logs or affected recordings were available to attribute a particular incident.

## Reproduced short output

A temporary Go test overlay adapted `TestRecorderPreservesMediaAfterCaptureFailure` to run the real FFmpeg merger and probe. It served a valid master and one 1.6-second segment per track. Only the second video playlist GET returned HTTP 200 with an HTML body. All later requests would succeed. Audio remained valid.

The recorder reported `parse video playlist: #EXTM3U absent`, requested the video playlist only twice, returned an error with FastRetry, and published a **1.621-second MKV** (3,299 bytes). Elapsed time was 379 ms. Synthetic black video and silence were generated with the following command in an empty temporary directory.

```sh
ffmpeg -f lavfi -i color=size=160x90:rate=25 -f lavfi -i anullsrc=r=48000 \
  -t 1.6 -c:v libx264 -c:a aac -f dash -seg_duration 2 test.mpd
```

Serve init-stream0 and chunk-stream0 as video, stream1 as audio. Replace the test's finalizer stub with the normal implementation. For a permanent regression test, advance both playlists after the bad response and require both tracks to reach the next sequence exactly once in the same file. Also test persistent malformed bodies and cancellation during recovery.

The HTTP retry loop finishes before decoding (recorder/hls.go:179–194). The poller exits on the first decode error (recorder/collector.go:106–122, 300–307). The supervisor cancels the other track (recorder/recorder.go:180–190). The finalizer preserves whatever valid pair exists (recorder/finalize.go:17–81). The monitor then schedules a new session (monitor/monitor.go:285–304). Repeated failures can produce a series of short files.

**First fix** — Include playlist validation in bounded recovery. Keep the last good cursor and queued downloads, respect cancellation and the no-progress deadline, and log the first and final failure. Preserve valid partial media if recovery ultimately fails. Do not silently drop short clips or concatenate across encoder changes.

## Live checks

Both configured examples returned HTTP 200 with offline dossiers. A public room found via the room-list endpoint supplied a master with separate audio and video. Two playlist samples per track showed fragmented MP4, initialization maps, program timestamps, numbered segment paths, a two-second target, complete video fragments of 0.832 and 1.664 seconds, and 1.600-second audio fragments. Partial segments and blocking reload support were advertised. These timings describe input fragments. The sample did not demonstrate a live failure. Only metadata was fetched from the live service.

## Further findings, in priority order

| Priority | Evidence and impact | Recommended change |
|---|---|---|
| High | recorder/hls.go:463–470 and monitor/monitor.go:225–234. Media 401/403 ends capture immediately. A later public probe with a fresh URL is ignored while recording. | Respect access denial. If a normal authorized probe supplies a fresh URL, verify rendition, map and timeline continuity before resuming. Never retry a denied URL indefinitely. |
| High | monitor/streams.go:114–118 and monitor/monitor.go:216–224. Even a public dossier with an empty source cancels an active session on one check. | Treat an incomplete public response as indeterminate and recheck promptly. Stop on confirmed offline or restricted status. |
| High | recorder/collector.go:195–200, 262–271. A pending sequence ignores corrected descriptors, including a real URI that supersedes a guessed one. The gap timer also carries over if the cursor advances directly to a different hole. | Track descriptor provenance and the missing sequence. Prefer verified playlist data, guard against late worker results, and reset the deadline per hole. |
| High | recorder/recorder.go:340–365 and recorder/finalize.go:65–72. A path is checked before capture, then published by rename. Concurrent sessions with the same pattern can overwrite each other on Unix. Reload can start a replacement while the old session finalizes. | Reserve paths exclusively and publish without replacing an existing file. Test simultaneous finalizers and reload. |
| High | recorder/hls.go:442–504 accepts nonempty HTTP 200 media within the size cap, including an HTML error or a structurally incomplete fragment delivered with a matching length. recorder/finalize.go:112–147 checks stream types and positive container duration only. | Validate expected media structure before committing. Compare per-track timestamps and output duration with collected media before deleting raw tracks. |
| Medium | recorder/recorder.go:196–212, 298–337. Either track can hit a duration cap while its peer is recovering. Drift checks are suspended during recovery. Cancellation can leave a long single-track tail. | Stop at a shared media boundary and allow a bounded drain. Test delayed audio at rotation. Document max_filesize in bytes, excluding container overhead on separate tracks. |
| Medium | recorder/hls.go:199 and recorder/collector.go:106–122, 274–276. ENDLIST is logged but ignored, causing extra polling and a stall error if the monitor does not stop first. Combined FFmpeg clean exit is also classified as failure (recorder/combined.go:164–174). | Drain terminal playlists and distinguish confirmed completion from premature exits. |
| Medium | recorder/recorder.go:137–156 and monitor/monitor.go:259–304. Ordinary rotation waits for merge, probe and rediscovery before capture resumes. Logs count that time as recording duration. | Separate capture handoff from bounded finalization, coordinate sequence boundaries, and log media duration, capture time, merge time and stop reason separately. |
| Medium | recorder/combined.go:38–52, 198–214. Failed validation removes the combined partial. Separate-track failures retain raw media. | Retain recoverable nonempty failures under a distinct name with a storage limit. |
| Medium | config/context.go:39–48 and recorder/combined.go:61–97. Extra headers are global and passed to FFmpeg on the command line. A room cookie can reach unrelated media hosts or appear in process listings. | Scope sensitive headers to intended origins, check redirects, and keep credentials out of process arguments. |

## Efficiency and maintenance

- The 300 ms delay after each playlist request allows up to about 6.7 playlist GETs per second per channel across two tracks, excluding request time. Test blocking reload with a timeout and ordinary polling fallback. Measure requests per new segment and missed sequences before changing cadence.
- The collector wakes every 100 ms per track and sends progress even without changes (recorder/collector.go:232–261). Send progress on changes and schedule timers for actual deadlines.
- Each segment is written, read back into a new allocation, appended and unlinked (recorder/collector.go:82–94, 246–259). Stream from spool using a reusable buffer or use a bounded in-memory fast path. The theoretical pending payload cap is 256 × 16 MiB × 2 = 8 GiB per channel, excluding raw tracks and final output. Add a shared byte budget and free-space monitoring.
- Room probes start at most twice per second across channels (monitor/monitor.go:16–22). Even without cooldowns, 60 live channels consume the entire 30-second probe capacity. Track queue age and prioritize recovery without increasing upstream load.
- The [pinned parser project](https://github.com/grafov/m3u8) moved to [Eyevinn](https://github.com/Eyevinn/hls-m3u8). Evaluate migration with saved, sanitized playlist fixtures covering maps, timestamps, partial tags, resets and sequence gaps. The live sample alone gives no evidence that the dependency caused the split.
