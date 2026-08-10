package cohorly

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// localServer serves the three endpoints a locally-evaluating client touches:
// GET /flags/local-evaluation, POST /flags/evaluate and POST /track.
type localServer struct {
	mu sync.Mutex

	defsBody   string
	defsStatus int
	defsCalls  int

	evalBody     string
	evalStatus   int
	evalRequests []map[string]any

	trackRequests [][]map[string]any
}

func (s *localServer) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/flags/local-evaluation":
			s.defsCalls++
			if got := r.Header.Get("Authorization"); got != "Bearer flag-secret" {
				t.Errorf("definitions Authorization = %q", got)
			}
			if s.defsStatus != 0 && s.defsStatus != http.StatusOK {
				w.WriteHeader(s.defsStatus)
				_, _ = w.Write([]byte(`{"error":"nope"}`))
				return
			}
			_, _ = w.Write([]byte(s.defsBody))
		case "/flags/evaluate":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode evaluate body: %v", err)
			}
			s.evalRequests = append(s.evalRequests, body)
			if s.evalStatus != 0 && s.evalStatus != http.StatusOK {
				w.WriteHeader(s.evalStatus)
				_, _ = w.Write([]byte(`{"status":0,"error":"nope"}`))
				return
			}
			body2 := s.evalBody
			if body2 == "" {
				body2 = `{"flags":{}}`
			}
			_, _ = w.Write([]byte(body2))
		case "/track":
			var events []map[string]any
			if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
				t.Errorf("decode track body: %v", err)
			}
			s.trackRequests = append(s.trackRequests, events)
			_, _ = w.Write([]byte(`{"status":1,"inserted":1}`))
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func (s *localServer) counts() (defs int, evals int, tracks int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.defsCalls, len(s.evalRequests), len(s.trackRequests)
}

// newLocalClient starts srv and returns a client with local evaluation on,
// after its first definitions poll has settled.
func newLocalClient(t *testing.T, srv *localServer, opts ...Option) *Client {
	t.Helper()
	ts := httptest.NewServer(srv.handler(t))
	t.Cleanup(ts.Close)
	opts = append([]Option{WithAPIHost(ts.URL), WithFlagSecret("flag-secret")}, opts...)
	c := NewClient("my-token", opts...)
	t.Cleanup(func() { _ = c.Close() })
	<-c.definitionsReady
	return c
}

// The definitions payload used by most tests: one locally-evaluable flag fully
// rolled out, one cohort-targeted flag that must fall back to the server.
const localDefsBody = `{"flags":[
	{"key":"new-nav","name":"New nav","active":true,"variants":[],"rules":[{"rolloutPct":100}],"localEvaluable":true},
	{"key":"pricing","name":"Pricing","active":true,"variants":[],"rules":[{"cohortId":7,"rolloutPct":100}],"localEvaluable":false}
]}`

// Hash vectors generated with a scratch Node script replicating
// apps/server/src/store.ts sha1Unit:
//
//	parseInt(createHash("sha1").update(input).digest("hex").slice(0, 15), 16) / 2 ** 60
//
// They are hardcoded on purpose: this is the parity contract with the server,
// so a change to the hash has to change these literals, deliberately.
func TestFlagHashVectorsMatchServer(t *testing.T) {
	cases := []struct {
		flagKey, distinctID string
		bucket, variantHash float64
	}{
		{"new-nav", "u1", 0.63240778852392365, 0.21817242189164729},
		{"cta", "user-42", 0.36173851806115792, 0.87530983684330632},
		{"beta", "device-abc", 0.77600246713635468, 0.47724837827526578},
	}
	for _, tc := range cases {
		if got := flagBucket(tc.flagKey, tc.distinctID); math.Abs(got-tc.bucket) > 1e-15 {
			t.Errorf("flagBucket(%q, %q) = %.17f, want %.17f", tc.flagKey, tc.distinctID, got, tc.bucket)
		}
		got := flagVariantHash(tc.flagKey, tc.distinctID)
		if math.Abs(got-tc.variantHash) > 1e-15 {
			t.Errorf("flagVariantHash(%q, %q) = %.17f, want %.17f", tc.flagKey, tc.distinctID, got, tc.variantHash)
		}
	}
}

func TestEvaluateFlagLocallyRules(t *testing.T) {
	cohort := 7
	flag := FlagDefinition{
		Key:      "new-nav",
		Active:   true,
		Variants: []FlagVariant{{Key: "a", RolloutPct: 50}, {Key: "b", RolloutPct: 50}},
		Rules: []FlagRule{
			{DistinctIDs: []string{"qa-1"}, RolloutPct: 100, Variant: "b"},
			{RolloutPct: 100},
		},
	}

	// Override rule wins and serves its named variant.
	got := evaluateFlagLocally(flag, "qa-1")
	if !got.Enabled || got.Variant != "b" || got.Reason != "rule:0" {
		t.Errorf("override = %+v", got)
	}
	// Someone not in the override falls through to the next rule, and the
	// variant comes from the variant hash (0.218 < 0.5 => "a").
	got = evaluateFlagLocally(flag, "u1")
	if !got.Enabled || got.Variant != "a" || got.Reason != "rule:1" {
		t.Errorf("hashed variant = %+v", got)
	}
	// Bucket 0.632 is outside a 50% rollout.
	half := FlagDefinition{Key: "new-nav", Active: true, Rules: []FlagRule{{RolloutPct: 50}}}
	if got = evaluateFlagLocally(half, "u1"); got.Enabled || got.Reason != "no_match" {
		t.Errorf("below rollout = %+v", got)
	}
	// Inactive short-circuits every rule.
	inactive := FlagDefinition{Key: "new-nav", Rules: []FlagRule{{RolloutPct: 100}}}
	if got = evaluateFlagLocally(inactive, "u1"); got.Enabled || got.Reason != "inactive" {
		t.Errorf("inactive = %+v", got)
	}
	// A cohort rule never matches locally (defence in depth: such a flag is
	// not locally evaluable and should never reach here).
	cohorted := FlagDefinition{Key: "new-nav", Active: true, Rules: []FlagRule{{CohortID: &cohort, RolloutPct: 100}}}
	if got = evaluateFlagLocally(cohorted, "u1"); got.Enabled {
		t.Errorf("cohort rule matched locally: %+v", got)
	}
}

func TestLocalEvaluationSkipsTheNetwork(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv)

	on, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1")
	if err != nil || !on {
		t.Fatalf("IsFeatureEnabled = %v, %v", on, err)
	}
	if _, evals, _ := srv.counts(); evals != 0 {
		t.Errorf("local read made %d /flags/evaluate requests", evals)
	}
}

func TestCohortFlagFallsBackToRemote(t *testing.T) {
	srv := &localServer{
		defsBody: localDefsBody,
		evalBody: `{"flags":{"pricing":{"enabled":true,"variant":"b","payload":null,"reason":"rule:0"}}}`,
	}
	c := newLocalClient(t, srv)

	variant, enabled, err := c.GetFeatureFlag(context.Background(), "pricing", "u1")
	if err != nil {
		t.Fatalf("GetFeatureFlag: %v", err)
	}
	if variant != "b" || !enabled {
		t.Errorf("variant=%q enabled=%v", variant, enabled)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.evalRequests) != 1 {
		t.Fatalf("evaluate requests = %d, want 1", len(srv.evalRequests))
	}
	keys, _ := srv.evalRequests[0]["flag_keys"].([]any)
	if len(keys) != 1 || keys[0] != "pricing" {
		t.Errorf("flag_keys = %v", srv.evalRequests[0]["flag_keys"])
	}
}

func TestUnknownFlagFallsBackToRemote(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv)

	on, err := c.IsFeatureEnabled(context.Background(), "not-in-definitions", "u1")
	if err != nil || on {
		t.Fatalf("IsFeatureEnabled = %v, %v; want false, nil", on, err)
	}
	if _, evals, _ := srv.counts(); evals != 1 {
		t.Errorf("evaluate requests = %d, want 1", evals)
	}
}

func TestPollFailureKeepsStaleDefinitions(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv, WithFlagPollInterval(5*time.Millisecond))

	srv.mu.Lock()
	srv.defsStatus = http.StatusInternalServerError
	srv.mu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if defs, _, _ := srv.counts(); defs >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("definitions were not re-polled")
		}
		time.Sleep(time.Millisecond)
	}

	if _, ok := c.definition("new-nav"); !ok {
		t.Fatal("failed poll dropped the definitions")
	}
	on, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1")
	if err != nil || !on {
		t.Fatalf("IsFeatureEnabled after failed polls = %v, %v", on, err)
	}
	if _, evals, _ := srv.counts(); evals != 0 {
		t.Errorf("fell back to the network after a failed poll (%d requests)", evals)
	}
}

func TestCloseStopsThePoller(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	c := NewClient("my-token", WithAPIHost(ts.URL), WithFlagSecret("flag-secret"),
		WithFlagPollInterval(2*time.Millisecond))
	<-c.definitionsReady

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-c.pollerDone:
	default:
		t.Fatal("Close returned before the poller finished")
	}
	// Close is idempotent.
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	before, _, _ := srv.counts()
	time.Sleep(30 * time.Millisecond)
	if after, _, _ := srv.counts(); after != before {
		t.Errorf("poller still running after Close: %d -> %d", before, after)
	}
}

func TestCloseWithoutFlagSecretIsANoop(t *testing.T) {
	c := NewClient("my-token")
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestExposureEventBody(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv)

	on, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1", WithExposureEvent())
	if err != nil || !on {
		t.Fatalf("IsFeatureEnabled = %v, %v", on, err)
	}
	// Exposure sends are asynchronous; Close waits for them.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.trackRequests) != 1 || len(srv.trackRequests[0]) != 1 {
		t.Fatalf("track requests = %+v", srv.trackRequests)
	}
	event := srv.trackRequests[0][0]
	if event["event"] != "$feature_flag_called" {
		t.Errorf("event = %v", event["event"])
	}
	props, _ := event["properties"].(map[string]any)
	if props["distinct_id"] != "u1" {
		t.Errorf("distinct_id = %v", props["distinct_id"])
	}
	if props["$feature_flag"] != "new-nav" {
		t.Errorf("$feature_flag = %v", props["$feature_flag"])
	}
	// Boolean flag: the response is the enabled state, not a variant.
	if props["$feature_flag_response"] != true {
		t.Errorf("$feature_flag_response = %v", props["$feature_flag_response"])
	}
	if props["$lib"] != "go" {
		t.Errorf("$lib = %v", props["$lib"])
	}
}

func TestExposureEventCarriesTheVariant(t *testing.T) {
	defs := `{"flags":[{"key":"cta","name":"CTA","active":true,
		"variants":[{"key":"green","rolloutPct":100}],
		"rules":[{"rolloutPct":100}],"localEvaluable":true}]}`
	srv := &localServer{defsBody: defs}
	c := newLocalClient(t, srv)

	variant, _, err := c.GetFeatureFlag(context.Background(), "cta", "user-42", WithExposureEvent())
	if err != nil || variant != "green" {
		t.Fatalf("GetFeatureFlag = %q, %v", variant, err)
	}
	// Exposure sends are asynchronous; Close waits for them.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	props, _ := srv.trackRequests[0][0]["properties"].(map[string]any)
	if props["$feature_flag_response"] != "green" {
		t.Errorf("$feature_flag_response = %v", props["$feature_flag_response"])
	}
}

func TestNoExposureEventWithoutTheOption(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv)

	if _, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1"); err != nil {
		t.Fatalf("IsFeatureEnabled: %v", err)
	}
	// Close drains any (erroneous) async exposure before the absence check.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, tracks := srv.counts(); tracks != 0 {
		t.Errorf("sent %d exposure events without the option", tracks)
	}
}

func TestNoExposureEventForAnUnknownFlag(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody}
	c := newLocalClient(t, srv)

	if _, err := c.IsFeatureEnabled(context.Background(), "missing", "u1", WithExposureEvent()); err != nil {
		t.Fatalf("IsFeatureEnabled: %v", err)
	}
	// Close drains any (erroneous) async exposure before the absence check.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, tracks := srv.counts(); tracks != 0 {
		t.Errorf("sent %d exposure events for an unknown flag", tracks)
	}
}

func TestGetAllFlagsMergesLocalAndRemote(t *testing.T) {
	srv := &localServer{
		defsBody: localDefsBody,
		evalBody: `{"flags":{"pricing":{"enabled":false,"variant":null,"payload":null,"reason":"no_match"}}}`,
	}
	c := newLocalClient(t, srv)

	flags, err := c.GetAllFlags(context.Background(), "u1")
	if err != nil {
		t.Fatalf("GetAllFlags: %v", err)
	}
	if len(flags) != 2 || !flags["new-nav"].Enabled || flags["pricing"].Enabled {
		t.Errorf("flags = %+v", flags)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.evalRequests) != 1 {
		t.Fatalf("evaluate requests = %d, want 1", len(srv.evalRequests))
	}
	keys, _ := srv.evalRequests[0]["flag_keys"].([]any)
	if len(keys) != 1 || keys[0] != "pricing" {
		t.Errorf("flag_keys = %v", srv.evalRequests[0]["flag_keys"])
	}
}

func TestGetAllFlagsPartialOnRemoteFailure(t *testing.T) {
	srv := &localServer{defsBody: localDefsBody, evalStatus: http.StatusInternalServerError}
	c := newLocalClient(t, srv)

	flags, err := c.GetAllFlags(context.Background(), "u1")
	if err == nil {
		t.Fatal("expected the remote failure to be reported")
	}
	if len(flags) != 1 || !flags["new-nav"].Enabled {
		t.Errorf("partial flags = %+v", flags)
	}
	if _, ok := flags["pricing"]; ok {
		t.Error("cohort flag reported despite the failed request")
	}
}

func TestGetAllFlagsSkipsTheRequestWhenEverythingIsLocal(t *testing.T) {
	defs := `{"flags":[{"key":"new-nav","name":"New nav","active":true,"variants":[],
		"rules":[{"rolloutPct":100}],"localEvaluable":true}]}`
	srv := &localServer{defsBody: defs}
	c := newLocalClient(t, srv)

	flags, err := c.GetAllFlags(context.Background(), "u1")
	if err != nil {
		t.Fatalf("GetAllFlags: %v", err)
	}
	if len(flags) != 1 || !flags["new-nav"].Enabled {
		t.Errorf("flags = %+v", flags)
	}
	if _, evals, _ := srv.counts(); evals != 0 {
		t.Errorf("made %d requests for an all-local project", evals)
	}
}

func TestDefinitionsAreNotFetchedWithoutASecret(t *testing.T) {
	srv := &flagsServer{body: `{"flags":{"new-nav":{"enabled":true,"variant":null,"payload":null,"reason":"rollout"}}}`}
	c := newFlagsClient(t, srv)

	if _, err := c.IsFeatureEnabled(context.Background(), "new-nav", "u1"); err != nil {
		t.Fatalf("IsFeatureEnabled: %v", err)
	}
	if c.allDefinitions() != nil {
		t.Error("definitions polled without a flag secret")
	}
}
