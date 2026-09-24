**Build and Run**

```bash
go build -o recd main.go

./recd --extra-headers=<Json file> config.json

# Use --http3 for H3
```

**Config**

Config uses standard json, remove all comments to use.

```json5
[
  {
    "is_paused": false,
    "username": "<fill it>",
    "framerate": 30,
    "resolution": 720,
    /* Output path and file names*/
    "pattern": "out/{{.Username}}_{{.Year}}-{{.Month}}-{{.Day}}_{{.Hour}}-{{.Minute}}-{{.Second}}",
    "max_duration": 120,
    "max_filesize": 0,
    "created_at": 0
  }
]
```

headers example

```json5
{
  /* Optional overrides, like a browser session cookie. */
  "Cookie": "cf_clearance=..."
}
```

The required browser `User-Agent` is supplied automatically. An empty
`User-Agent` override is ignored so it cannot accidentally disable that
default. Room-page probes are paced across channels and temporarily pause after
an HTTP 403 to avoid amplifying an upstream anti-bot or rate-limit response.

`max_duration` is measured in minutes of collected media. On the separate
audio/video HLS path, playlist polling runs independently of four segment
downloaders per track. Timeouts, truncated or empty downloads, HTTP 404/408/429,
and server errors retry for up to 60 seconds, with delays increasing from 1 to
5 seconds. Complete segments are buffered in `TMPDIR` and written in sequence;
a failed request never advances the recording cursor. The pending queue is
bounded to 256 segments per track (each response is limited to 16 MiB).

Recovery keeps the originally selected rendition and copies the original media
without re-encoding. Known segment URLs remain queued after leaving the sliding
playlist. For this CDN's numbered segment paths, missed URLs can also be
reconstructed when both surrounding segments establish the same rendition,
encoder epoch, session, and initialization map. Estimated durations for those
reconstructed descriptors affect bookkeeping only; original fragment timestamps
and encoded media remain untouched. Opaque or incompatible URLs are never guessed.

If a missing URI returns in a later playlist, it is queued for recovery. Missing
URIs that cannot be reconstructed have a 60-second recovery window. Permanently
unavailable segments, exhausted retries, discontinuities, and changed
initialization segments end the session with an explicit error; the monitor
logs failed recording results at ERROR level and schedules a fresh session.
Recovery cannot restore footage already deleted by the upstream CDN.
Stale or unchanged playlists are tolerated for at least 60 seconds without
new media (or three target durations, whichever is longer). A backward sequence
with a newer media timestamp still triggers a fresh session. Initialization
maps are applied to the new segments they describe, including when earlier
segments are skipped during initial audio/video alignment.
Complete media collected before a failure is still merged and validated, and
published when validation succeeds. The original error remains in the logs
and drives retry scheduling. If merging or validation fails, raw tracks remain
in `TMPDIR` for recovery. Normal stops and configured limits also finalize.
