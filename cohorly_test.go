package cohorly

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"
	"time"
)

// trackServer records /track request bodies and token headers, replying with
// the queued status codes (default 200).
type trackServer struct {
	mu       sync.Mutex
	batches  [][]map[string]any
	tokens   []string
	statuses []int         // consumed one per request; empty -> 200
	headers  []http.Header // extra response headers per queued status
}

func (s *trackServer) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var batch []map[string]any
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		s.mu.Lock()
		s.batches = append(s.batches, batch)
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
		s.mu.Unlock()
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"status":1,"inserted":` + "1" + `}`))
		} else {
			_, _ = w.Write([]byte(`{"status":0,"error":"nope"}`))
		}
	}
}

func (s *trackServer) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.batches)
}

var uuidV4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestNewEventDefaults(t *testing.T) {
	c := NewClient("tok")
	before := time.Now().UnixMilli()
	e := c.NewEvent("signup", "user-1", map[string]any{"plan": "pro"})
	after := time.Now().UnixMilli()

	if e.Name != "signup" {
		t.Errorf("name = %q", e.Name)
	}
	if got := e.Properties["distinct_id"]; got != "user-1" {
		t.Errorf("distinct_id = %v", got)
	}
	if got := e.Properties["plan"]; got != "pro" {
		t.Errorf("plan = %v", got)
	}
	ts, ok := e.Properties["time"].(int64)
	if !ok || ts < before || ts > after {
		t.Errorf("time = %v (want unix ms in [%d,%d])", e.Properties["time"], before, after)
	}
	id, ok := e.Properties["$insert_id"].(string)
	if !ok || !uuidV4Re.MatchString(id) {
		t.Errorf("$insert_id = %v (want uuid v4)", e.Properties["$insert_id"])
	}
	if got := e.Properties["$lib"]; got != "go" {
		t.Errorf("$lib = %v", got)
	}
	if got := e.Properties["$lib_version"]; got != Version {
		t.Errorf("$lib_version = %v", got)
	}
}

func TestNewEventOverridesAndEmptyDistinctID(t *testing.T) {
	c := NewClient("tok")
	e := c.NewEvent("e", EmptyDistinctID, nil)
	if _, ok := e.Properties["distinct_id"]; ok {
		t.Error("distinct_id set for EmptyDistinctID")
	}

	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	e.AddTime(ts)
	if got := e.Properties["time"]; got != ts.UnixMilli() {
		t.Errorf("AddTime: time = %v want %d", got, ts.UnixMilli())
	}
	e.AddInsertID("custom-id")
	if got := e.Properties["$insert_id"]; got != "custom-id" {
		t.Errorf("AddInsertID: $insert_id = %v", got)
	}

	// Caller-provided time is preserved by NewEvent.
	e2 := c.NewEvent("e", "u", map[string]any{"time": int64(42)})
	if got := e2.Properties["time"]; got != int64(42) {
		t.Errorf("caller time overridden: %v", got)
	}
	// Caller map is not mutated.
	src := map[string]any{"a": 1}
	_ = c.NewEvent("e", "u", src)
	if len(src) != 1 {
		t.Errorf("caller map mutated: %v", src)
	}
}

func TestTrackSendsTokenHeaderAndBody(t *testing.T) {
	srv := &trackServer{}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()

	c := NewClient("my-token", WithAPIHost(ts.URL))
	err := c.Track(context.Background(), []*Event{
		c.NewEvent("signup", "u1", map[string]any{"plan": "pro"}),
	})
	if err != nil {
		t.Fatalf("Track: %v", err)
	}
	if srv.tokens[0] != "my-token" {
		t.Errorf("token header = %q", srv.tokens[0])
	}
	got := srv.batches[0][0]
	if got["event"] != "signup" {
		t.Errorf("event = %v", got["event"])
	}
	props := got["properties"].(map[string]any)
	if props["distinct_id"] != "u1" || props["plan"] != "pro" {
		t.Errorf("properties = %v", props)
	}
}

func TestTrackChunksAt500(t *testing.T) {
	srv := &trackServer{}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()

	c := NewClient("tok", WithAPIHost(ts.URL))
	events := make([]*Event, 1200)
	for i := range events {
		events[i] = c.NewEvent("e", "u", nil)
	}
	if err := c.Track(context.Background(), events); err != nil {
		t.Fatalf("Track: %v", err)
	}
	sizes := []int{}
	for _, b := range srv.batches {
		sizes = append(sizes, len(b))
	}
	want := []int{500, 500, 200}
	if len(sizes) != len(want) {
		t.Fatalf("requests = %v want %v", sizes, want)
	}
	for i := range want {
		if sizes[i] != want[i] {
			t.Errorf("chunk %d size = %d want %d", i, sizes[i], want[i])
		}
	}
}

func TestTrackEmptyIsNoop(t *testing.T) {
	srv := &trackServer{}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))
	if err := c.Track(context.Background(), nil); err != nil {
		t.Fatalf("Track(nil): %v", err)
	}
	if srv.requestCount() != 0 {
		t.Errorf("requests = %d want 0", srv.requestCount())
	}
}

func TestTrackInvalidToken(t *testing.T) {
	srv := &trackServer{statuses: []int{401}, headers: []http.Header{{}}}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()

	c := NewClient("bad", WithAPIHost(ts.URL))
	err := c.Track(context.Background(), []*Event{c.NewEvent("e", "u", nil)})
	if !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("errors.Is(err, ErrInvalidToken) = false; err = %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.Status != 401 {
		t.Fatalf("expected *HTTPError with status 401, got %v", err)
	}
}

func TestTrackRetryAfterParsed(t *testing.T) {
	srv := &trackServer{
		statuses: []int{429},
		headers:  []http.Header{{"Retry-After": []string{"7"}}},
	}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()

	c := NewClient("tok", WithAPIHost(ts.URL))
	err := c.Track(context.Background(), []*Event{c.NewEvent("e", "u", nil)})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("expected *HTTPError, got %v", err)
	}
	if httpErr.Status != 429 || httpErr.RetryAfter != 7*time.Second {
		t.Errorf("status=%d retryAfter=%v", httpErr.Status, httpErr.RetryAfter)
	}
}
