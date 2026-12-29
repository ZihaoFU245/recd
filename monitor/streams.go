package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"recd/config"
)

const statusRequestTimeout = 10 * time.Second

const (
	roomPageAccept  = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
	roomPageReferer = "https://chaturbate.com/"
)

// checkStreamStatus fetches the room dossier and returns the current HLS URL.
// The caller supplies the monitor's cancellable context so shutdown does not
// wait for the HTTP client's timeout.
func (m *Monitor) checkStreamStatus(parent context.Context, username string) (bool, string, error) {
	if err := m.waitForRoomRequest(parent); err != nil {
		return false, "", fmt.Errorf("wait to fetch room page: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(parent, statusRequestTimeout)
	defer cancel()

	url := fmt.Sprintf("https://chaturbate.com/%s/", username)
	resp, err := m.ctx.Resty.R().
		SetContext(reqCtx).
		SetResponseBodyLimit(4<<20).
		SetHeaders(m.ctx.Headers).
		SetHeader("User-Agent", m.ctx.Resty.Header.Get("User-Agent")).
		SetHeaders(map[string]string{
			"Accept":                    roomPageAccept,
			"Accept-Language":           "en-US,en;q=0.9",
			"Referer":                   roomPageReferer,
			"Sec-Fetch-Dest":            "document",
			"Sec-Fetch-Mode":            "navigate",
			"Sec-Fetch-Site":            "same-origin",
			"Upgrade-Insecure-Requests": "1",
		}).
		Get(url)
	if err != nil {
		// A canceled HTTP/2 stream can leave an otherwise undetectably dead
		// pooled connection available to every later room probe. Retire idle
		// connections after request failures so the scheduled retry dials a
		// fresh connection. Active HLS transfers are not interrupted.
		if parent.Err() == nil {
			m.ctx.CloseIdleConnections()
		}
		if reqCtx.Err() == context.DeadlineExceeded {
			return false, "", fmt.Errorf(
				"fetch room page timed out after %s: %w",
				statusRequestTimeout,
				reqCtx.Err(),
			)
		}
		return false, "", fmt.Errorf("fetch room page: %w", err)
	}
	m.ctx.Logger.Debug("room page fetched",
		"username", username,
		"status", resp.StatusCode(),
		"bytes", len(resp.Body()),
	)
	if resp.StatusCode() != 200 {
		if resp.StatusCode() == 403 {
			cooldown := m.noteRoomPageForbidden(resp.Header().Get("Retry-After"))
			if cfRay := resp.Header().Get("CF-Ray"); cfRay != "" {
				return false, "", fmt.Errorf(
					"room page HTTP 403; pausing all room probes for %s (cf-ray %s)",
					cooldown.Round(time.Second),
					cfRay,
				)
			}
			return false, "", fmt.Errorf(
				"room page HTTP 403; pausing all room probes for %s",
				cooldown.Round(time.Second),
			)
		}
		return false, "", fmt.Errorf("room page HTTP %d", resp.StatusCode())
	}
	m.noteRoomPageSuccess()

	dossier, err := parseRoomDossier(resp.String())
	if err != nil {
		// Password-protected rooms redirect anonymous requests through
		// /roomlogin/{username}/ to the sign-in page. Resty follows those
		// redirects, so the final response is HTTP 200 HTML without a dossier.
		// That is a valid inaccessible/offline state, not a malformed room page.
		if raw := resp.RawResponse; raw != nil && raw.Request != nil && raw.Request.URL != nil &&
			isRestrictedRoomURL(raw.Request.URL.Path, raw.Request.URL.Query().Get("next"), username) {
			m.ctx.Logger.Debug("room requires authentication", "username", username)
			return false, "", nil
		}
		return false, "", err
	}
	m.ctx.Logger.Debug("room dossier parsed",
		"username", username,
		"broadcaster", dossier.BroadcasterUsername,
		"status", dossier.RoomStatus,
		"viewers", dossier.NumViewers,
		"hls_source", dossier.HlsSource != "",
	)
	if !strings.EqualFold(dossier.BroadcasterUsername, username) {
		return false, "", fmt.Errorf(
			"room page broadcaster mismatch: requested %q, got %q",
			username,
			dossier.BroadcasterUsername,
		)
	}
	if dossier.RoomStatus == "public" && strings.TrimSpace(dossier.HlsSource) == "" {
		return false, "", fmt.Errorf("public room has no HLS source")
	}
	if dossier.RoomStatus != "public" {
		return false, "", nil
	}
	return true, dossier.HlsSource, nil
}

// waitForRoomRequest serializes only room-page request starts. Recorders and
// their CDN traffic remain independent. Waiting uses the monitor/request
// context so shutdown stays prompt.
func (m *Monitor) waitForRoomRequest(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.roomRequestMu.Lock()
		now := time.Now()
		readyAt := m.nextRoomRequest
		if m.room403Until.After(readyAt) {
			readyAt = m.room403Until
		}
		if !readyAt.After(now) {
			m.nextRoomRequest = now.Add(roomRequestInterval)
			m.roomRequestMu.Unlock()
			return nil
		}
		m.roomRequestMu.Unlock()

		timer := time.NewTimer(time.Until(readyAt))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (m *Monitor) noteRoomPageForbidden(retryAfter string) time.Duration {
	m.roomRequestMu.Lock()
	defer m.roomRequestMu.Unlock()

	now := time.Now()
	if m.room403Until.After(now) {
		return time.Until(m.room403Until)
	}
	m.room403Failures++
	cooldown := retryDelayCapped(m.room403Failures, initial403Cooldown, max403Cooldown)
	if serverDelay, ok := parseRetryAfter(retryAfter, now); ok && serverDelay > cooldown {
		cooldown = min(serverDelay, max403Cooldown)
	}
	m.room403Until = now.Add(cooldown)
	return cooldown
}

func (m *Monitor) noteRoomPageSuccess() {
	m.roomRequestMu.Lock()
	// A slower request that started before a 403 may finish successfully after
	// the 403 response. Do not let that stale success cancel the active shared
	// cooldown. The first successful probe after the cooldown clears the backoff.
	if !m.room403Until.After(time.Now()) {
		m.room403Failures = 0
		m.room403Until = time.Time{}
	}
	m.roomRequestMu.Unlock()
}

func retryDelayCapped(attempt int, initial, maximum time.Duration) time.Duration {
	delay := initial
	for attempt > 1 && delay < maximum {
		delay *= 2
		attempt--
	}
	return min(delay, maximum)
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
		if seconds > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(seconds) * time.Second, true
	}
	when, err := http.ParseTime(value)
	if err != nil || when.Before(now) {
		return 0, false
	}
	return when.Sub(now), true
}

func isRestrictedRoomURL(path, next, username string) bool {
	roomLoginPath := "/roomlogin/" + username + "/"
	return strings.EqualFold(path, roomLoginPath) ||
		(path == "/auth/login/" && strings.EqualFold(next, roomLoginPath))
}

func parseRoomDossier(body string) (config.RoomDossier, error) {
	const marker = `initialRoomDossier`
	searchFrom := 0
	for {
		relativeStart := strings.Index(body[searchFrom:], marker)
		if relativeStart < 0 {
			break
		}
		start := searchFrom + relativeStart
		searchFrom = start + len(marker)
		if start > 0 && isJSIdentifierByte(body[start-1]) {
			continue
		}
		if searchFrom < len(body) && isJSIdentifierByte(body[searchFrom]) {
			continue
		}

		assignment := strings.TrimLeft(body[searchFrom:], " \t\r\n")
		if assignment == "" || assignment[0] != '=' {
			continue
		}
		quoted := strings.TrimLeft(assignment[1:], " \t\r\n")
		if quoted == "" || quoted[0] != '"' {
			continue
		}

		end := 1
		for ; end < len(quoted); end++ {
			if quoted[end] == '\\' {
				end++
				continue
			}
			if quoted[end] == '"' {
				break
			}
		}
		if end == len(quoted) {
			return config.RoomDossier{}, fmt.Errorf("initialRoomDossier closing quote not found")
		}

		decoded, err := strconv.Unquote(quoted[:end+1])
		if err != nil {
			return config.RoomDossier{}, fmt.Errorf("unquote room dossier: %w", err)
		}
		var dossier config.RoomDossier
		if err := json.Unmarshal([]byte(decoded), &dossier); err != nil {
			return config.RoomDossier{}, fmt.Errorf("decode room dossier: %w", err)
		}
		return dossier, nil
	}
	return config.RoomDossier{}, fmt.Errorf("initialRoomDossier assignment not found")
}

func isJSIdentifierByte(value byte) bool {
	return value >= 'a' && value <= 'z' ||
		value >= 'A' && value <= 'Z' ||
		value >= '0' && value <= '9' ||
		value == '_' ||
		value == '$'
}
