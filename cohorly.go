// Package cohorly is the official server-side Go SDK for Cohorly, a
// self-hosted product analytics platform. Its API mirrors the official
// Mixpanel Go SDK: a synchronous, context-based Client for tracking events,
// updating user profiles and aliasing identities, plus an optional
// BufferedClient that queues events and flushes them in the background with
// the shared Cohorly SDK retry contract.
//
// Quickstart:
//
//	client := cohorly.NewClient("PROJECT_TOKEN",
//		cohorly.WithAPIHost("http://localhost:4000"))
//
//	err := client.Track(ctx, []*cohorly.Event{
//		client.NewEvent("signup", "user-1", map[string]any{"plan": "pro"}),
//	})
package cohorly

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Version is the SDK version, stamped on every event as $lib_version.
const Version = "0.1.0"

// DefaultAPIHost is the API host used when WithAPIHost is not provided.
const DefaultAPIHost = "http://localhost:4000"

// MaxTrackBatch is the maximum number of events the Cohorly server accepts in
// a single /track request. Track transparently chunks larger slices into
// sequential requests of at most this size.
const MaxTrackBatch = 500

// EmptyDistinctID can be passed to NewEvent when the event has no associated
// user. Note that Cohorly expects a distinct_id on every event; use this only
// when you set distinct_id yourself via the properties map.
const EmptyDistinctID = ""

// tokenHeader carries the project token for the whole request.
const tokenHeader = "X-Cohorly-Token"

// Reserved event property keys stamped by NewEvent.
const (
	propertyDistinctID = "distinct_id"
	propertyTime       = "time"
	propertyInsertID   = "$insert_id"
	propertyLib        = "$lib"
	propertyLibVersion = "$lib_version"
)

// Client is a synchronous Cohorly API client. It is safe for concurrent use.
type Client struct {
	token      string
	apiHost    string
	httpClient *http.Client
}

// Option configures a Client.
type Option func(*Client)

// WithAPIHost sets the base URL of the Cohorly server, e.g.
// "https://analytics.example.com". Defaults to DefaultAPIHost.
func WithAPIHost(host string) Option {
	return func(c *Client) { c.apiHost = strings.TrimRight(host, "/") }
}

// WithHTTPClient sets the *http.Client used for all requests. Defaults to
// http.DefaultClient.
func WithHTTPClient(httpClient *http.Client) Option {
	return func(c *Client) { c.httpClient = httpClient }
}

// NewClient creates a Cohorly API client authenticated by the given project
// token.
func NewClient(token string, opts ...Option) *Client {
	c := &Client{
		token:      token,
		apiHost:    DefaultAPIHost,
		httpClient: http.DefaultClient,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Track sends events to the Cohorly /track endpoint. Slices larger than
// MaxTrackBatch are chunked into sequential requests; if a chunk fails its
// error is returned and the remaining chunks are not sent. The server applies
// batches atomically, so a failed batch inserted nothing and is safe to retry
// as-is.
func (c *Client) Track(ctx context.Context, events []*Event) error {
	for start := 0; start < len(events); start += MaxTrackBatch {
		end := min(start+MaxTrackBatch, len(events))
		if err := c.post(ctx, "/track", events[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// post sends a JSON payload to path with the project token header and maps
// non-2xx responses to *HTTPError.
func (c *Client) post(ctx context.Context, path string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("cohorly: marshal payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiHost+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("cohorly: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(tokenHeader, c.token)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("cohorly: %w", err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return &HTTPError{
		Status:     resp.StatusCode,
		Body:       strings.TrimSpace(string(respBody)),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
}

// parseRetryAfter parses a Retry-After header expressed in seconds.
func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	secs, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
