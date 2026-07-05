package cohorly

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// jsonServer records raw request bodies and paths.
type jsonServer struct {
	mu     sync.Mutex
	paths  []string
	bodies []string
	tokens []string
}

func (s *jsonServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.paths = append(s.paths, r.URL.Path)
		s.bodies = append(s.bodies, string(body))
		s.tokens = append(s.tokens, r.Header.Get("X-Cohorly-Token"))
		s.mu.Unlock()
		_, _ = w.Write([]byte(`{"status":1}`))
	}
}

func decodeAny(t *testing.T, s string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("unmarshal %q: %v", s, err)
	}
	return v
}

func TestPeopleSetPayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	err := c.PeopleSet(context.Background(), []*PeopleProperties{
		NewPeopleProperties("u1", map[string]any{"name": "Ada"}),
		NewPeopleProperties("u2", map[string]any{"plan": "pro"}),
	})
	if err != nil {
		t.Fatalf("PeopleSet: %v", err)
	}
	if srv.paths[0] != "/engage" {
		t.Errorf("path = %q", srv.paths[0])
	}
	if srv.tokens[0] != "tok" {
		t.Errorf("token = %q", srv.tokens[0])
	}
	got := decodeAny(t, srv.bodies[0]).([]any)
	first := got[0].(map[string]any)
	if first["distinct_id"] != "u1" {
		t.Errorf("distinct_id = %v", first["distinct_id"])
	}
	if set := first["$set"].(map[string]any); set["name"] != "Ada" {
		t.Errorf("$set = %v", set)
	}
	second := got[1].(map[string]any)
	if set := second["$set"].(map[string]any); set["plan"] != "pro" {
		t.Errorf("$set = %v", set)
	}
}

func TestPeopleSetOncePayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	err := c.PeopleSetOnce(context.Background(), []*PeopleProperties{
		NewPeopleProperties("u1", map[string]any{"first_seen": "2026-07-04"}),
	})
	if err != nil {
		t.Fatalf("PeopleSetOnce: %v", err)
	}
	op := decodeAny(t, srv.bodies[0]).([]any)[0].(map[string]any)
	if _, ok := op["$set_once"]; !ok {
		t.Errorf("missing $set_once: %v", op)
	}
}

func TestPeopleIncrementPayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	if err := c.PeopleIncrement(context.Background(), "u1", map[string]float64{"logins": 1}); err != nil {
		t.Fatalf("PeopleIncrement: %v", err)
	}
	op := decodeAny(t, srv.bodies[0]).(map[string]any)
	if op["distinct_id"] != "u1" {
		t.Errorf("distinct_id = %v", op["distinct_id"])
	}
	if add := op["$add"].(map[string]any); add["logins"] != float64(1) {
		t.Errorf("$add = %v", add)
	}
}

func TestPeopleUnsetPayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	if err := c.PeopleUnset(context.Background(), "u1", []string{"plan", "beta"}); err != nil {
		t.Fatalf("PeopleUnset: %v", err)
	}
	op := decodeAny(t, srv.bodies[0]).(map[string]any)
	unset := op["$unset"].([]any)
	if len(unset) != 2 || unset[0] != "plan" || unset[1] != "beta" {
		t.Errorf("$unset = %v", unset)
	}
}

func TestPeopleDeletePayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	if err := c.PeopleDelete(context.Background(), "u1"); err != nil {
		t.Fatalf("PeopleDelete: %v", err)
	}
	op := decodeAny(t, srv.bodies[0]).(map[string]any)
	if op["distinct_id"] != "u1" || op["$delete"] != true {
		t.Errorf("payload = %v", op)
	}
}

func TestAliasPayload(t *testing.T) {
	srv := &jsonServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))

	if err := c.Alias(context.Background(), "new-id", "old-id"); err != nil {
		t.Fatalf("Alias: %v", err)
	}
	if srv.paths[0] != "/alias" {
		t.Errorf("path = %q", srv.paths[0])
	}
	op := decodeAny(t, srv.bodies[0]).(map[string]any)
	if op["alias"] != "new-id" || op["distinct_id"] != "old-id" {
		t.Errorf("payload = %v", op)
	}
}
