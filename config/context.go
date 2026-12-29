package config

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/quic-go/quic-go/http3"
)

const DefaultUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"

const (
	http2SendPingTimeout = 10 * time.Second
	http2PingTimeout     = 5 * time.Second
)

type AppContext struct {
	*Resources
	Resty   *resty.Client
	Logger  *slog.Logger
	Headers map[string]string

	http3Transport *http3.Transport
	closeOnce      sync.Once
	closeErr       error
}

func NewAppContext(logger *slog.Logger, headers map[string]string, enableHTTP3 bool) *AppContext {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Detect a silently dead HTTP/2 connection instead of repeatedly assigning
	// new requests to it until each request reaches its own deadline.
	transport.HTTP2 = &http.HTTP2Config{
		SendPingTimeout: http2SendPingTimeout,
		PingTimeout:     http2PingTimeout,
	}
	client := resty.New().
		SetHeader("User-Agent", DefaultUserAgent).
		SetTimeout(10 * time.Second).
		SetTransport(transport)
	var http3Transport *http3.Transport
	if enableHTTP3 {
		http3Transport = &http3.Transport{}
		client.SetTransport(http3Transport)
	}
	// Only the browser identity is shared with media hosts.
	for key, value := range headers {
		if http.CanonicalHeaderKey(key) == "User-Agent" {
			client.SetHeader("User-Agent", value)
		}
	}
	client.GetClient().CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		if req.URL.Scheme != "https" || req.URL.Host != "chaturbate.com" {
			for key := range headers {
				if http.CanonicalHeaderKey(key) != "User-Agent" {
					req.Header.Del(key)
				}
			}
		}
		return nil
	}
	// An empty User-Agent in an extra-headers file must not erase the project
	// default. Chaturbate can reject anonymous/non-browser probes, and the
	// example headers file historically made this easy to do accidentally.
	if client.Header.Get("User-Agent") == "" {
		client.SetHeader("User-Agent", DefaultUserAgent)
	}
	resources, _ := NewResources(DefaultLimits())
	return &AppContext{
		Resources:      resources,
		Resty:          client,
		Logger:         logger,
		Headers:        headers,
		http3Transport: http3Transport,
	}
}

// CloseIdleConnections retires pooled connections without interrupting
// requests that are currently transferring data.
func (c *AppContext) CloseIdleConnections() {
	c.Resty.GetClient().CloseIdleConnections()
}

// Close releases resources owned by the configured HTTP transport.
func (c *AppContext) Close() error {
	c.closeOnce.Do(func() {
		c.Abort()
		c.CloseIdleConnections()
		if c.http3Transport != nil {
			c.closeErr = c.http3Transport.Close()
		}
	})
	return c.closeErr
}
