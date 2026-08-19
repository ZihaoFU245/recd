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
  "User-Agent": "",
  /* Other headers, like cf_clearance */
}
```

`max_duration` is measured in minutes of collected media. On the normal
separate audio/video HLS path, transient CDN failures and expired signed
sessions are recovered inside the active recording so they do not create a new
short MKV. Unavailable segments are logged as lost and the recorder resumes at
the live edge. A recording can still end before the configured duration when
the room leaves public mode, the process is stopped, or media cannot be
recovered for 90 seconds.
