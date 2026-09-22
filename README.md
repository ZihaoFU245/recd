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
audio/video HLS path, transient network errors, HTTP 408/429, and server errors
are retried twice with 1s and 2s delays. Forward media sequence gaps log the
missing segment count and continue in the same recording, preserving fragment
timestamps; missing footage can leave playback gaps. Persistent request failures,
discontinuities, and changed initialization segments stop the session; the
monitor then probes for a fresh session with new temporary tracks.
Stale or unchanged playlists are tolerated for at least 60 seconds without
new media (or three target durations, whichever is longer). A backward sequence
with a newer media timestamp still triggers a fresh session. Initialization
maps are applied to the new segments they describe, including when earlier
segments are skipped during initial audio/video alignment.
Complete media collected before a failure is still merged and validated, and
published when validation succeeds. The original error remains in the logs
and drives retry scheduling. If merging or validation fails, raw tracks remain
in `TMPDIR` for recovery. Normal stops and configured limits also finalize.
