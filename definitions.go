package cohorly

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// definitionsPath is the flag-definitions endpoint. It is authorized by the
// flag secret only (ADR-0011), never by the project token.
const definitionsPath = "/flags/local-evaluation"

// DefaultFlagPollInterval is how often flag definitions are refetched when
// WithFlagPollInterval is not provided.
const DefaultFlagPollInterval = 30 * time.Second

// pollDefinitions runs the definitions poll loop: an immediate fetch, then one
// per interval until Close. A failed poll keeps the last definitions - stale
// targeting beats no targeting, and dropping to remote evaluation on a blip
// would stampede the API exactly when it is unhealthy.
func (c *Client) pollDefinitions() {
	defer close(c.pollerDone)
	// Every fetch runs under a context canceled by Close, so an in-flight
	// request against an unresponsive host never blocks Close indefinitely.
	ctx, cancel := c.pollCtx()
	defer cancel()
	c.refreshDefinitions(ctx)
	c.readyOnce.Do(func() { close(c.definitionsReady) })
	if c.flagPollInterval <= 0 {
		<-c.stop
		return
	}
	ticker := time.NewTicker(c.flagPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.refreshDefinitions(ctx)
		}
	}
}

// pollCtx returns a context canceled when Close is called (or when the
// returned cancel runs), bounding every poller fetch by the client lifetime.
func (c *Client) pollCtx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-c.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// refreshDefinitions fetches the definitions once. It never returns an error:
// a failure keeps whatever was last fetched.
func (c *Client) refreshDefinitions(ctx context.Context) {
	flags, err := c.fetchDefinitions(ctx)
	if err != nil {
		return
	}
	byKey := make(map[string]FlagDefinition, len(flags))
	for _, flag := range flags {
		byKey[flag.Key] = flag
	}
	c.mu.Lock()
	c.definitions = byKey
	c.mu.Unlock()
}

// fetchDefinitions GETs the definitions payload with the flag secret.
func (c *Client) fetchDefinitions(ctx context.Context) ([]FlagDefinition, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.apiHost+definitionsPath, nil)
	if err != nil {
		return nil, fmt.Errorf("cohorly: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.flagSecret)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cohorly: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 5<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &HTTPError{
			Status:     resp.StatusCode,
			Body:       strings.TrimSpace(string(body)),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}
	var parsed struct {
		Flags []FlagDefinition `json:"flags"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("cohorly: decode flag definitions: %w", err)
	}
	if parsed.Flags == nil {
		return nil, fmt.Errorf("cohorly: flag definitions response had no flags array")
	}
	return parsed.Flags, nil
}

// definition returns the polled definition for key, if definitions have been
// fetched at least once and the key is present.
func (c *Client) definition(key string) (FlagDefinition, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	flag, ok := c.definitions[key]
	return flag, ok
}

// allDefinitions returns a snapshot of the polled definitions, nil before the
// first successful poll.
func (c *Client) allDefinitions() map[string]FlagDefinition {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.definitions == nil {
		return nil
	}
	out := make(map[string]FlagDefinition, len(c.definitions))
	for k, v := range c.definitions {
		out[k] = v
	}
	return out
}
