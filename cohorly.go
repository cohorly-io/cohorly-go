// Package cohorly is the official server-side Go SDK for Cohorly, a
// hosted product analytics platform. Its API mirrors the official
// Mixpanel Go SDK: a synchronous, context-based Client for tracking events,
// updating user profiles and aliasing identities, plus an optional
// BufferedClient that queues events and flushes them in the background with
// the shared Cohorly SDK retry contract.
//
// Quickstart:
//
//	client := cohorly.NewClient("PROJECT_TOKEN",
//		cohorly.WithAPIHost("https://cohorly-service.velloalabs.com"))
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
	"sync"
	"time"
)

// Version is the SDK version, stamped on every event as $lib_version.
const Version = "0.2.0"

// DefaultAPIHost is the API host used when WithAPIHost is not provided.
const DefaultAPIHost = "https://cohorly-service.velloalabs.com"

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

	// Local flag evaluation (ADR-0011), active only when a flag secret is
	// configured.
	flagSecret       string
	flagPollInterval time.Duration
	mu               sync.RWMutex
	definitions      map[string]FlagDefinition
	stop             chan struct{}
	stopOnce         sync.Once
	pollerDone       chan struct{}
	exposureWG       sync.WaitGroup
	definitionsReady chan struct{}
	readyOnce        sync.Once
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

// WithFlagSecret enables local flag evaluation (ADR-0011). The flag secret is
// a per-project revocable credential, distinct from the project token, that
// authorizes exactly one endpoint: GET /flags/local-evaluation. When it is set
// the client polls flag definitions in the background and evaluates
// locally-evaluable flags in-process, at zero request latency. Flags whose
// rules reference a cohort are served with LocalEvaluable false and keep
// falling back to POST /flags/evaluate per call.
//
// A client created with this option starts a goroutine; call Close when done.
func WithFlagSecret(secret string) Option {
	return func(c *Client) { c.flagSecret = secret }
}

// WithFlagPollInterval sets how often flag definitions are refetched. Defaults
// to DefaultFlagPollInterval. A non-positive interval fetches once and never
// refreshes. A flag edit takes up to one interval to propagate; remote
// evaluation (no flag secret) is the option when immediacy matters.
func WithFlagPollInterval(d time.Duration) Option {
	return func(c *Client) { c.flagPollInterval = d }
}

// NewClient creates a Cohorly API client authenticated by the given project
// token.
//
// With WithFlagSecret the client owns a background definitions poller and must
// be closed with Close; without it, Close is a no-op and optional.
func NewClient(token string, opts ...Option) *Client {
	c := &Client{
		token:            token,
		apiHost:          DefaultAPIHost,
		httpClient:       http.DefaultClient,
		flagPollInterval: DefaultFlagPollInterval,
		stop:             make(chan struct{}),
		pollerDone:       make(chan struct{}),
		definitionsReady: make(chan struct{}),
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.flagSecret != "" {
		go c.pollDefinitions()
	} else {
		close(c.pollerDone)
		c.readyOnce.Do(func() { close(c.definitionsReady) })
	}
	return c
}

// Close stops the background flag-definitions poller and waits for it and any
// in-flight exposure sends to finish (both are bounded by contexts canceled
// here, so Close never blocks on an unresponsive host). It is idempotent and
// safe to call on a client that never started a poller. Close does not
// invalidate the client: flag reads fall back to remote evaluation afterwards.
func (c *Client) Close() error {
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.pollerDone
	c.exposureWG.Wait()
	return nil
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
// non-2xx responses to *HTTPError, discarding the response body.
func (c *Client) post(ctx context.Context, path string, payload any) error {
	_, err := c.postJSON(ctx, path, payload)
	return err
}

// postJSON sends a JSON payload to path with the project token header and
// returns the raw response body on success, mapping non-2xx responses to
// *HTTPError.
func (c *Client) postJSON(ctx context.Context, path string, payload any) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("cohorly: marshal payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiHost+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("cohorly: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(tokenHeader, c.token)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cohorly: %w", err)
	}
	defer resp.Body.Close()
	// 5 MB guards against a pathological upstream; a real flags response for a
	// project at the server's 100-flag cap fits comfortably (a 64 KiB limit
	// here once truncated large flag payloads into a JSON decode error).
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 5<<20))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return respBody, nil
	}
	return nil, &HTTPError{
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
