**Build and Run**

Install Go 1.26.3 or newer and put both ffmpeg and ffprobe on PATH.
Use an output filesystem that supports hard links for atomic publication.
If another recording claims the same name first, recd adds a numeric suffix.

```bash
make build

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
default. Other extra headers, including cookies, are scoped to room requests.
They are excluded from media requests and FFmpeg arguments. Room-page probes are paced across channels and temporarily pause after
an HTTP 403 to avoid amplifying an upstream anti-bot or rate-limit response.

**Process-wide resource limits**

The channel JSON is unchanged. Set these flags at startup. SIGHUP reloads
channel settings only.

| Flag | Default | Scope |
|---|---:|---|
| `--work-dir` | `videos/.working` | Raw tracks, recovery manifests and out-of-order fragments |
| `--workers-per-track` | 4 | Concurrent fragment workers on each separate track |
| `--max-downloads` | 64 | Shared active Go segment and initialization requests |
| `--max-finalizers` | 2 | Concurrent merge and validation jobs, including startup recovery |
| `--max-spool-mib` | 256 | Shared storage limit for out-of-order fragments |
| `--min-free-mib` | 1024 | Free space threshold for starting work and continuing capture |
| `--finalize-timeout` | 10m | Deadline per job after admission, including probes and decoding |
| `--shutdown-timeout` | 15m | Grace period for queued and active finalizations at shutdown |

Use a private disk-backed work directory owned by the daemon user. Only one
daemon may lock it. Group or other write access is rejected. Choose a directory
with enough space for every active recording, including overlapping rotations.
The free space check is a threshold, not a reservation. An in-progress write or
merge can cross it. A size or duration limit bounds the usual raw track size.

On startup the daemon snapshots existing `session-*` directories before new
recorders start. A background worker retries complete nonempty pairs with a
valid manifest using the usual merge and validation checks. Successful publication
removes the raw pair. If aligned tracks with saved timing end more than two
seconds apart but pass the other checks, both finalization and startup recovery
publish a `.partial.mkv` file. It keeps all available media, so the end has
only audio or only video. Incomplete or invalid recordings stay available for manual
inspection. The manifest contains the channel and absolute destination. Timing
metadata is saved before merging when available. A crash during capture can
leave a truncated fragment or missing timing metadata. Review stale
`recd-pending-*` directories and combined-stream partials manually with the daemon stopped.

Playlist and room requests run independently of segment slots. Combined-stream
FFmpeg capture processes also run separately from the Go download limit.
Once per minute the daemon logs active sessions, transfers, queued and active
finalizers, pending fragments, spool bytes, workspace free space, heap size and
goroutine count. Segment, retry and skip counts are cumulative for the Go
collector. Throughput and peak scheduling delay and track drift cover the last
interval. Drift measures the latest reported track endpoints and may include
one track reporting a fragment before the other. Room probes are paced at
most twice per second across all channels.

**Recording limits and buffering**

Set `max_duration` in minutes and `max_filesize` in bytes. Zero disables a
limit. Separate tracks rotate at aligned fragment boundaries, so limits are
approximate. The size counts raw track bytes before muxing. Capture continues
with the same playlists while the previous pair merges. Only one background
merge runs per channel. Combined streams use FFmpeg, elapsed time and output
file size, and start a new session after a limit.

On separate tracks the recorder uses blocking playlist reloads when advertised
and falls back to ordinary polling. It drains completed playlists at ENDLIST.
By default, four downloaders per track retry transport errors, malformed media playlists,
incomplete MP4 boxes, HTTP 404/408/429 and server errors for up to 60 seconds
during capture. For a missing segment with a verified successor, the recorder
stops after three HTTP 404 responses, or two if the segment has left the
playlist. A newer public source can still supply a replacement URL.
Initialization and playlist responses are capped at 2 MiB,
media fragments at 16 MiB.

In-order fragments go directly from a reusable buffer to the raw track.
Out-of-order fragments wait in the working directory with a 256-segment queue per track.
The recovery spool is capped at 64 MiB per track and, by default, 256 MiB across channels.
These caps exclude the raw tracks, output files and retained recovery files.
Allow enough space for both raw tracks and the merged recording.

A public room page missing its stream URL triggers another check. Confirmed
offline or restricted rooms stop capture. If a media URL expires, a newer
public probe can supply a replacement for the same rendition and timeline.
Incompatible changes require a new session.

Recovery keeps the originally selected rendition and copies the original media
without re-encoding. Known segment URLs remain queued after leaving the sliding
playlist. For this CDN's numbered segment paths, missed URLs can also be
reconstructed when both surrounding segments establish the same rendition,
encoder epoch, session, and initialization map. Estimated durations for those
reconstructed descriptors affect bookkeeping only; original fragment timestamps
and encoded media remain untouched. Opaque or incompatible URLs are never guessed.

If a missing URI returns in a later playlist, it is queued for recovery. Missing
URIs that cannot be reconstructed have a 60-second recovery window.

For separate fragmented MP4 tracks, an isolated 404 or 410 can be bridged
when the next advertised fragment has downloaded successfully, both program
times are consecutive, and the initialization map is unchanged. At startup
both tracks wait for a playable pair within one second of each other. During
capture a missing fragment leaves a gap on the original timeline. Each gap
is logged. Other unrecoverable failures end the session and trigger a fresh
probe. Minute-by-minute progress logs include queued and skipped fragments.
Recovery cannot restore footage already deleted by the upstream CDN.
Stale or unchanged playlists are tolerated for at least 60 seconds without
new media (or three target durations, whichever is longer). A backward sequence
with a newer media timestamp still triggers a fresh session. Initialization
maps are applied to the new segments they describe, including when earlier
segments are skipped during initial audio/video alignment.
Complete media collected before a failure is still merged and validated, and
published when validation succeeds. The original error remains in the logs
and drives retry scheduling. If merging or validation fails, raw tracks remain
in the working directory for recovery. Combined captures that fail validation retain nonempty
hidden `.part` files in the output directory. Review retained files periodically.

**Verification**

Run `go test ./recorder -run '^$' -bench ConcurrentChannels -benchmem -benchtime=30s`
for a synthetic load of 16 simultaneous track collectors with eight shared
download slots. This benchmark uses a simulated HTTP transport. Its allocation
counts cover a batch and its throughput excludes real network and mux costs.

For an opt-in live test, use a fresh directory containing a producer's
`master.m3u8`, `video.m3u8` and `audio.m3u8`. Start the test just before
the producer. Use separate fMP4 tracks with program date times, atomic playlist
updates, and an ENDLIST after 25–60 seconds. Use absolute paths.

```sh
RECD_LIVE_DIR=/path/to/hls RECD_LIVE_OUTPUT=/path/to/inspection \
  go test -race -count=1 -run '^TestLiveHLS$' -v ./recorder
```

The test serves the input directory on loopback. Two recorders start together.
One stops after ten seconds. The other saves a validated MKV to the inspection
directory. Ordinary tests do not require a live feed.


```sh
make test
make test TEST_FLAGS='-run TestMuxPreservesSignedOffset -v'
make check
make bench
```

Run `make` to build `./recd` or `make clean` to remove that binary.
Before committing, run `make check`. It checks for FFmpeg and FFprobe,
builds the binary, runs `go vet` and runs the full test suite with the race
detector and test caching disabled. These targets do not contact live rooms.

For each separate-track file, including rotated files, FFmpeg shifts both
tracks by the same amount to preserve their relative start times. If the
encoder clocks disagree with the signed playlist offset by more than one
second, the recorder uses the program times of the first committed fragments.
FFprobe rejects a merged offset differing from the intended offset by more
than 2 ms.

Before publication, FFprobe checks stream presence, duration and available
Matroska track end times. FFmpeg decodes both streams in full for recordings
up to 30 seconds. For longer recordings it checks the first and last two
seconds to keep verification cost bounded. Damage in the middle of a long
recording can escape these checks. To decode a whole file manually, run

```sh
ffmpeg -v error -xerror -err_detect explode -i recording.mkv -map 0:v:0 -map 0:a:0 -f null -
```
