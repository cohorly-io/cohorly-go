package cohorly

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// flagsServer records /flags/evaluate request bodies and replies with a fixed
// JSON body (default `{"flags":{}}`) and the queued status codes.
type flagsServer struct {
	mu       sync.Mutex
	requests []map[string]any
	tokens   []string
	body     string
	statuses []int
	headers  []http.Header
}

func (s *flagsServer) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/flags/evaluate" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		s.mu.Lock()
		s.requests = append(s.requests, body)
		s.tokens = append(s.tokens, r.Header.Get("X-Cohorly-Token"))
		status := http.StatusOK
		if len(s.statuses) > 0 {
			status = s.statuses[0]
			s.statuses = s.statuses[1:]
			if len(s.headers) > 0 {
				for k, vs := range s.headers[0] {
					for _, v := range vs {
						w.Header().Add(k, v)
					}
				}
				s.headers = s.headers[1:]
			}
		}
		respBody := s.body
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status != http.StatusOK {
			_, _ = w.Write([]byte(`{"status":0,"error":"nope"}`))
			return
		}
		if respBody == "" {
			respBody = `{"flags":{}}`
		}
		_, _ = w.Write([]byte(respBody))
	}
}

func newFlagsClient(t *testing.T, srv *flagsServer) *Client {
	t.Helper()
	ts := httptest.NewServer(srv.handler(t))
	t.Cleanup(ts.Close)
	return NewClient("my-token", WithAPIHost(ts.URL))
}

func TestIsFeatureEnabledSendsFlagKeysFilter(t *testing.T) {
	srv := &flagsServer{body: `{"flags":{"new-nav":{"enabled":true,"variant":null,"payload":null,"reason":"rollout"}}}`}
	c := newFlagsClient(t, srv)

	on, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1")
	if err != nil {
		t.Fatalf("IsFeatureEnabled: %v", err)
	}
	if !on {
		t.Error("enabled = false, want true")
	}
	req := srv.requests[0]
	if req["distinct_id"] != "u1" {
		t.Errorf("distinct_id = %v", req["distinct_id"])
	}
	if req["token"] != "my-token" {
		t.Errorf("body token = %v", req["token"])
	}
	if srv.tokens[0] != "my-token" {
		t.Errorf("token header = %q", srv.tokens[0])
	}
	keys, ok := req["flag_keys"].([]any)
	if !ok || len(keys) != 1 || keys[0] != "new-nav" {
		t.Errorf("flag_keys = %v", req["flag_keys"])
	}
}

func TestUnknownFlagIsDisabledWithoutError(t *testing.T) {
	c := newFlagsClient(t, &flagsServer{body: `{"flags":{}}`})
	ctx := context.Background()

	on, err := c.IsFeatureEnabled(ctx, "missing", "u1")
	if err != nil || on {
		t.Errorf("IsFeatureEnabled = %v, %v; want false, nil", on, err)
	}
	variant, enabled, err := c.GetFeatureFlag(ctx, "missing", "u1")
	if err != nil || variant != "" || enabled {
		t.Errorf("GetFeatureFlag = %q, %v, %v", variant, enabled, err)
	}
	payload, err := c.GetFeatureFlagPayload(ctx, "missing", "u1")
	if err != nil || payload != nil {
		t.Errorf("GetFeatureFlagPayload = %s, %v", payload, err)
	}
}

func TestGetFeatureFlagVariantWins(t *testing.T) {
	srv := &flagsServer{body: `{"flags":{"cta":{"enabled":true,"variant":"green","payload":null,"reason":"variant"}}}`}
	c := newFlagsClient(t, srv)

	variant, enabled, err := c.GetFeatureFlag(context.Background(), "cta", "u1")
	if err != nil {
		t.Fatalf("GetFeatureFlag: %v", err)
	}
	if variant != "green" || !enabled {
		t.Errorf("variant=%q enabled=%v", variant, enabled)
	}
}

func TestGetFeatureFlagPayload(t *testing.T) {
	srv := &flagsServer{body: `{"flags":{"copy":{"enabled":true,"variant":"b","payload":{"title":"Hi","max":3},"reason":"variant"}}}`}
	c := newFlagsClient(t, srv)

	raw, err := c.GetFeatureFlagPayload(context.Background(), "copy", "u1")
	if err != nil {
		t.Fatalf("GetFeatureFlagPayload: %v", err)
	}
	var payload struct {
		Title string `json:"title"`
		Max   int    `json:"max"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Title != "Hi" || payload.Max != 3 {
		t.Errorf("payload = %+v", payload)
	}
}

func TestGetAllFlagsOmitsFlagKeys(t *testing.T) {
	srv := &flagsServer{body: `{"flags":{"a":{"enabled":true,"variant":null,"payload":null,"reason":"rollout"},"b":{"enabled":false,"variant":null,"payload":null,"reason":"off"}}}`}
	c := newFlagsClient(t, srv)

	flags, err := c.GetAllFlags(context.Background(), "u1")
	if err != nil {
		t.Fatalf("GetAllFlags: %v", err)
	}
	if len(flags) != 2 || !flags["a"].Enabled || flags["b"].Enabled {
		t.Errorf("flags = %+v", flags)
	}
	if flags["a"].Reason != "rollout" {
		t.Errorf("reason = %q", flags["a"].Reason)
	}
	if _, ok := srv.requests[0]["flag_keys"]; ok {
		t.Errorf("flag_keys sent for GetAllFlags: %v", srv.requests[0])
	}
}

func TestFlagsInvalidToken(t *testing.T) {
	srv := &flagsServer{statuses: []int{401}, headers: []http.Header{{}}}
	c := newFlagsClient(t, srv)

	_, err := c.IsFeatureEnabled(context.Background(), "k", "u1")
	if !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("errors.Is(err, ErrInvalidToken) = false; err = %v", err)
	}
}

func TestFlagsRateLimited(t *testing.T) {
	srv := &flagsServer{
		statuses: []int{429},
		headers:  []http.Header{{"Retry-After": []string{"5"}}},
	}
	c := newFlagsClient(t, srv)

	_, err := c.GetAllFlags(context.Background(), "u1")
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("expected *HTTPError, got %v", err)
	}
	if httpErr.Status != 429 || httpErr.RetryAfter != 5*time.Second {
		t.Errorf("status=%d retryAfter=%v", httpErr.Status, httpErr.RetryAfter)
	}
}

func TestFlagsMalformedResponse(t *testing.T) {
	c := newFlagsClient(t, &flagsServer{body: `not json`})
	if _, err := c.GetAllFlags(context.Background(), "u1"); err == nil {
		t.Fatal("expected decode error, got nil")
	}
}
