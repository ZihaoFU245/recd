package config

import (
	"log/slog"
	"net/http"
	"os"
	"testing"

	"github.com/quic-go/quic-go/http3"
)

func TestAppContext(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	headers := map[string]string{
		"User-Agent": "TestAgent/1.0",
		"X-Custom":   "value",
	}
	ctx := NewAppContext(logger, headers, false)

	if ctx.Resty == nil {
		t.Error("expected non-nil resty client")
	}
	if ctx.Logger != logger {
		t.Error("expected logger to be the one passed in")
	}
	if len(ctx.Headers) != 2 {
		t.Errorf("expected 2 headers, got %d", len(ctx.Headers))
	}
	if ctx.Headers["User-Agent"] != "TestAgent/1.0" {
		t.Errorf("expected User-Agent header, got %q", ctx.Headers["User-Agent"])
	}
	if got := ctx.Resty.Header.Get("User-Agent"); got != "TestAgent/1.0" {
		t.Errorf("expected resty User-Agent override, got %q", got)
	}
}

func TestAppContext_NilHeaders(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx := NewAppContext(logger, nil, false)

	if ctx.Resty == nil {
		t.Error("expected non-nil resty client")
	}
	if ctx.Headers != nil {
		t.Error("expected nil headers when not provided")
	}
	if got := ctx.Resty.Header.Get("User-Agent"); got != DefaultUserAgent {
		t.Errorf("expected default User-Agent, got %q", got)
	}
	transport, ok := ctx.Resty.GetClient().Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected standard HTTP transport, got %T", ctx.Resty.GetClient().Transport)
	}
	if transport.HTTP2 == nil {
		t.Fatal("expected HTTP/2 health checks to be configured")
	}
	if transport.HTTP2.SendPingTimeout != http2SendPingTimeout {
		t.Errorf("HTTP/2 ping interval = %s, want %s", transport.HTTP2.SendPingTimeout, http2SendPingTimeout)
	}
	if transport.HTTP2.PingTimeout != http2PingTimeout {
		t.Errorf("HTTP/2 ping timeout = %s, want %s", transport.HTTP2.PingTimeout, http2PingTimeout)
	}
}

func TestAppContext_EmptyUserAgentUsesDefault(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx := NewAppContext(logger, map[string]string{"User-Agent": ""}, false)
	if got := ctx.Resty.Header.Get("User-Agent"); got != DefaultUserAgent {
		t.Errorf("expected default User-Agent, got %q", got)
	}
}

func TestAppContext_HTTP3(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx := NewAppContext(logger, nil, true)

	_, ok := ctx.Resty.GetClient().Transport.(*http3.Transport)
	if !ok {
		t.Fatalf("expected HTTP/3 transport, got %T", ctx.Resty.GetClient().Transport)
	}
	if err := ctx.Close(); err != nil {
		t.Fatalf("close HTTP/3 transport: %v", err)
	}
	if err := ctx.Close(); err != nil {
		t.Fatalf("close HTTP/3 transport a second time: %v", err)
	}
}

func TestExtraHeadersStayOnRoomOrigin(t *testing.T) {
	headers := map[string]string{"Cookie": "session=private", "Authorization": "secret", "X-Private": "private", "User-Agent": "browser"}
	app := NewAppContext(slog.Default(), headers, false)
	defer app.Close()
	req, err := http.NewRequest("GET", "https://cdn.test/media", nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		if k != "User-Agent" && app.Resty.Header.Get(k) != "" {
			t.Errorf("%s on media client", k)
		}
		req.Header.Set(k, v)
	}
	if err := app.Resty.GetClient().CheckRedirect(req, nil); err != nil {
		t.Fatal(err)
	}
	if len(req.Header) != 1 || req.UserAgent() != "browser" {
		t.Fatal("private headers survived redirect")
	}
}
