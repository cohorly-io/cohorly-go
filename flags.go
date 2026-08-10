package cohorly

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// FlagResult is the evaluation of one feature flag for a distinct id, as
// returned by POST /flags/evaluate.
type FlagResult struct {
	// Enabled reports whether the flag is on for this user.
	Enabled bool `json:"enabled"`
	// Variant is the multivariate value, empty when the flag is a simple
	// boolean rollout.
	Variant string `json:"variant"`
	// Payload is the raw JSON payload attached to the served variant, nil
	// when the flag has none.
	Payload json.RawMessage `json:"payload"`
	// Reason explains the decision (e.g. "rollout", "cohort", "override").
	Reason string `json:"reason"`
}

// flagsPath is the flag evaluation endpoint.
const flagsPath = "/flags/evaluate"

// evaluate POSTs a flag evaluation request. Server-side evaluation is never
// cached: every call is a direct request, so a flag flipped in the dashboard
// takes effect on the next call.
func (c *Client) evaluate(ctx context.Context, distinctID string, flagKeys []string) (map[string]FlagResult, error) {
	payload := map[string]any{
		"distinct_id": distinctID,
		"token":       c.token,
	}
	if flagKeys != nil {
		payload["flag_keys"] = flagKeys
	}
	body, err := c.postJSON(ctx, flagsPath, payload)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Flags map[string]FlagResult `json:"flags"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("cohorly: decode flags response: %w", err)
	}
	if parsed.Flags == nil {
		parsed.Flags = map[string]FlagResult{}
	}
	return parsed.Flags, nil
}

// FlagOption customizes a single flag read.
type FlagOption func(*flagCallOptions)

type flagCallOptions struct {
	sendExposureEvent bool
}

// WithExposureEvent tracks a "$feature_flag_called" event for this read, so the
// flag exposure shows up in analysis (funnels, retention) alongside the rest of
// the project's events. It is opt-in per call: flag reads are often in hot
// paths where an extra event per call is not wanted.
//
// The event goes through the normal Track path and is best effort - a failure
// to send it never fails the flag read, and never changes the value returned.
// GetAllFlags never sends exposure events.
func WithExposureEvent() FlagOption {
	return func(o *flagCallOptions) { o.sendExposureEvent = true }
}

func newFlagCallOptions(opts []FlagOption) flagCallOptions {
	var o flagCallOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// exposureEvent is the event name tracked by WithExposureEvent.
const exposureEvent = "$feature_flag_called"

// exposureSendTimeout bounds each background exposure send, and therefore how
// long Close can block draining them.
const exposureSendTimeout = 10 * time.Second

// trackExposure sends the exposure event for a resolved flag read on a
// background goroutine, so a locally evaluated read never pays network
// latency for its analytics write. Errors are swallowed by design (an
// analytics write must never break the branch the caller is about to take on
// the flag value); the send is bounded by the client lifetime and awaited by
// Close. The caller's ctx is deliberately not used - it may be canceled the
// moment the request handler returns, which would drop the event.
func (c *Client) trackExposure(_ context.Context, key, distinctID string, flag FlagResult) {
	var response any = flag.Enabled
	if flag.Variant != "" {
		response = flag.Variant
	}
	event := c.NewEvent(exposureEvent, distinctID, map[string]any{
		"$feature_flag":          key,
		"$feature_flag_response": response,
	})
	c.exposureWG.Add(1)
	go func() {
		defer c.exposureWG.Done()
		// A fixed timeout, not the client stop channel: Close must WAIT for an
		// in-flight exposure (canceling it would drop the event Close is
		// draining), and the timeout keeps that wait bounded.
		ctx, cancel := context.WithTimeout(context.Background(), exposureSendTimeout)
		defer cancel()
		_ = c.Track(ctx, []*Event{event})
	}()
}

// evaluateOne evaluates a single flag key, locally when the polled definitions
// cover it (ADR-0011) and remotely otherwise. The bool reports whether the flag
// exists; an unknown flag is not an error, the zero FlagResult is returned.
func (c *Client) evaluateOne(ctx context.Context, key string, distinctID string) (FlagResult, bool, error) {
	if flag, ok := c.definition(key); ok && flag.LocalEvaluable {
		return evaluateFlagLocally(flag, distinctID), true, nil
	}
	flags, err := c.evaluate(ctx, distinctID, []string{key})
	if err != nil {
		return FlagResult{}, false, err
	}
	flag, ok := flags[key]
	return flag, ok, nil
}

// readFlag evaluates one flag and applies the per-call options.
func (c *Client) readFlag(ctx context.Context, key string, distinctID string, opts []FlagOption) (FlagResult, error) {
	flag, found, err := c.evaluateOne(ctx, key, distinctID)
	if err != nil {
		return FlagResult{}, err
	}
	if found && newFlagCallOptions(opts).sendExposureEvent {
		c.trackExposure(ctx, key, distinctID, flag)
	}
	return flag, nil
}

// IsFeatureEnabled reports whether the flag is enabled for distinctID. An
// unknown flag is reported as disabled with no error; only transport and HTTP
// failures return an error.
func (c *Client) IsFeatureEnabled(ctx context.Context, key string, distinctID string, opts ...FlagOption) (bool, error) {
	flag, err := c.readFlag(ctx, key, distinctID, opts)
	if err != nil {
		return false, err
	}
	return flag.Enabled, nil
}

// GetFeatureFlag returns the served variant and enabled state of a flag for
// distinctID. The variant wins when set: a non-empty variant is the value to
// branch on, and enabled is only meaningful for boolean flags (variant ""). An
// unknown flag yields ("", false, nil).
func (c *Client) GetFeatureFlag(ctx context.Context, key string, distinctID string, opts ...FlagOption) (variant string, enabled bool, err error) {
	flag, err := c.readFlag(ctx, key, distinctID, opts)
	if err != nil {
		return "", false, err
	}
	return flag.Variant, flag.Enabled, nil
}

// GetFeatureFlagPayload returns the raw JSON payload attached to the flag's
// served variant, or nil when the flag is unknown or carries no payload.
// Unmarshal it into whatever shape the payload was authored as.
func (c *Client) GetFeatureFlagPayload(ctx context.Context, key string, distinctID string, opts ...FlagOption) (json.RawMessage, error) {
	flag, err := c.readFlag(ctx, key, distinctID, opts)
	if err != nil {
		return nil, err
	}
	if len(flag.Payload) == 0 || string(flag.Payload) == "null" {
		return nil, nil
	}
	return flag.Payload, nil
}

// GetAllFlags evaluates every flag in the project for distinctID, keyed by flag
// key. Without a flag secret this is a single /flags/evaluate request. With one
// it evaluates every locally-evaluable flag in-process and makes at most one
// request, for the cohort-targeted flags that cannot be evaluated locally.
//
// A failure of that one request is reported as a partial result: the locally
// evaluated flags are returned along with a non-nil error, and the flags that
// needed the server are absent from the map rather than reported disabled.
// Check the error before treating a missing key as "off".
//
// Exposure events are never sent by GetAllFlags.
func (c *Client) GetAllFlags(ctx context.Context, distinctID string) (map[string]FlagResult, error) {
	definitions := c.allDefinitions()
	if definitions == nil {
		return c.evaluate(ctx, distinctID, nil)
	}
	out := make(map[string]FlagResult, len(definitions))
	var remoteKeys []string
	for key, flag := range definitions {
		if flag.LocalEvaluable {
			out[key] = evaluateFlagLocally(flag, distinctID)
			continue
		}
		remoteKeys = append(remoteKeys, key)
	}
	if len(remoteKeys) == 0 {
		return out, nil
	}
	// Sorted so the request body is deterministic.
	sort.Strings(remoteKeys)
	remote, err := c.evaluate(ctx, distinctID, remoteKeys)
	if err != nil {
		return out, err
	}
	for key, flag := range remote {
		out[key] = flag
	}
	return out, nil
}
