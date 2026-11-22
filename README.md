# Cohorly Go SDK

<!-- cohorly-mirror-notice:start -->
> **This repository is a read-only mirror** of a private monorepo. Its
> contents are generated on every release, so changes made here would be
> overwritten.
>
> - Pull requests are not accepted for now.
> - Bugs and questions: open an issue in this repository.
> - Security vulnerabilities: follow [SECURITY.md](./SECURITY.md). Do not open
>   a public issue.
<!-- cohorly-mirror-notice:end -->


The official server-side Go SDK for [Cohorly](https://github.com/cohorly/cohorly),
a hosted product analytics platform. The API mirrors the official Mixpanel
Go SDK, so migrating code is mostly a matter of swapping the import.

**Documentation:** [Go SDK reference](https://cohorly-docs.velloalabs.com/sdks/go) · [Quickstart](https://cohorly-docs.velloalabs.com/quickstart) · [HTTP API](https://cohorly-docs.velloalabs.com/api/ingestion)

- Zero dependencies (stdlib only), Go 1.25+.
- Synchronous, context-based `Client` for tracking, profiles and aliasing.
- Optional `BufferedClient` with a background flush loop and the shared
  Cohorly SDK retry contract.

## Installation

```shell
go get github.com/cohorly-io/cohorly-go
```

## Quickstart

```go
package main

import (
	"context"

	cohorly "github.com/cohorly-io/cohorly-go"
)

func main() {
	client := cohorly.NewClient("YOUR_PROJECT_TOKEN",
		cohorly.WithAPIHost("https://cohorly-service.velloalabs.com"))

	ctx := context.Background()
	err := client.Track(ctx, []*cohorly.Event{
		client.NewEvent("signup", "user-1", map[string]any{
			"plan": "premium",
		}),
	})
	if err != nil {
		// handle error
	}
}
```

The project token comes from your Cohorly dashboard (each project has one).
Authentication is sent as the `X-Cohorly-Token` header on every request.

## Sending events

`NewEvent` stamps the Cohorly default properties on every event:

| Property | Value |
| --- | --- |
| `distinct_id` | the `distinctID` argument (skipped for `cohorly.EmptyDistinctID`) |
| `time` | current unix time in milliseconds |
| `$insert_id` | random UUID v4, used by the server for deduplication |
| `$lib` | `"go"` |
| `$lib_version` | SDK version |

Override the timestamp or insert id when backfilling:

```go
e := client.NewEvent("purchase", "user-1", map[string]any{"amount": 9.99})
e.AddTime(orderTime)
e.AddInsertID("order-1234") // retries of the same order dedupe server-side
err := client.Track(ctx, []*cohorly.Event{e})
```

`Track` accepts any number of events and transparently chunks them into
requests of at most 500 events (the server's batch cap). Batches are applied
atomically by the server: a rejected batch inserted nothing and is safe to
retry as-is.

## Buffered (background) mode

For high-throughput services, wrap the client in a `BufferedClient`. `Enqueue`
is non-blocking; a background goroutine flushes batches on an interval (or as
soon as a full batch is queued) and implements the Cohorly SDK retry contract:

- 429 / 5xx / network error: queue kept, exponential backoff (base 2s,
  doubling, cap 10 min, +/-20% jitter), `Retry-After` honored (capped).
- 413: flush batch size halved (floor 1); a single event that alone exceeds
  the 1 MB body cap is dropped.
- 400: batch dropped permanently.
- 401 (invalid token): queue kept, maximum backoff.
- Queue capped at 1000 events; the oldest events are dropped first.

```go
buffered := cohorly.NewBufferedClient(client,
	cohorly.WithFlushInterval(10*time.Second), // default
	cohorly.WithFlushBatchSize(50),            // default, max 500
	cohorly.WithQueueCapacity(1000),           // default
)

buffered.Enqueue(buffered.NewEvent("page_view", "user-1", nil))

// On shutdown: stop the loop and flush whatever is left.
if err := buffered.Close(ctx); err != nil {
	// remaining events could not be delivered
}
```

`BufferedClient` embeds `*Client`, so the synchronous methods (`Track`,
`PeopleSet`, `Alias`, ...) remain available on it.

## Managing user identity

Link an anonymous id to a known user id:

```go
err := client.Alias(ctx, "user-1", "anon-af3c...") // alias, existing distinct_id
```

## Storing user profiles

```go
user := cohorly.NewPeopleProperties("user-1", map[string]any{
	"name": "Ada",
	"plan": "premium",
})
err := client.PeopleSet(ctx, []*cohorly.PeopleProperties{user})
```

Other profile operations:

```go
client.PeopleSetOnce(ctx, []*cohorly.PeopleProperties{user}) // only if unset
client.PeopleIncrement(ctx, "user-1", map[string]float64{"logins": 1})
client.PeopleUnset(ctx, "user-1", []string{"plan"})
client.PeopleDelete(ctx, "user-1") // deletes the profile, keeps events
```

> Note: `PeopleUnset`/`PeopleDelete` are destructive and gated server-side:
> the server refuses them on the project token alone (they need an org-owner
> or superadmin `Authorization` credential this SDK does not send) and
> answers HTTP 200 with `{"status": 0, ..., "refused"}`. Use the dashboard or
> the admin privacy API for profile removal.

## Feature flags

Server-side evaluation is never cached: every call is a direct request to
`POST /flags/evaluate`, so a flag flipped in the dashboard takes effect on the
next call.

```go
if on, err := client.IsFeatureEnabled(ctx, "new-nav", "user-1"); err == nil && on {
	// ...
}

// Variant wins when set: branch on it for multivariate flags, and use
// `enabled` only for boolean flags (variant "").
variant, enabled, err := client.GetFeatureFlag(ctx, "cta-color", "user-1")

// Raw JSON payload of the served variant, nil when there is none.
raw, err := client.GetFeatureFlagPayload(ctx, "cta-color", "user-1")

// Every flag in the project, keyed by flag key.
flags, err := client.GetAllFlags(ctx, "user-1") // map[string]cohorly.FlagResult
```

An unknown flag is not an error: it evaluates to disabled, no variant, no
payload. Only transport and non-2xx responses return an error.

### Local evaluation

With a flag secret the client polls `GET /flags/local-evaluation` in the
background (default every 30s) and evaluates flags in-process, at zero request
latency. The flag secret is minted in the dashboard, is per-project and
revocable, and is distinct from the project token - it authorizes that one
endpoint and nothing else.

```go
client := cohorly.NewClient("PROJECT_TOKEN",
	cohorly.WithFlagSecret("FLAG_SECRET"),
	cohorly.WithFlagPollInterval(30*time.Second))
defer client.Close() // stops the background poller
```

Two things to know (ADR-0011):

- Local evaluation buckets on the **raw** distinct id - the identity graph
  lives on the server. Pass the identified user id, as you would anyway for a
  server-side SDK.
- A flag whose rules reference a cohort cannot be evaluated in-process and
  keeps falling back to `POST /flags/evaluate` per call. `GetAllFlags` makes at
  most one request for those, and on failure returns the locally evaluated
  flags plus a non-nil error - the remote flags are absent from the map rather
  than reported disabled, so check the error before reading a missing key as
  "off".

A failed poll keeps the last definitions: stale targeting beats no targeting.
A flag edit takes up to one poll interval to propagate; drop the flag secret
when immediacy matters more than latency.

### Exposure events

Pass `cohorly.WithExposureEvent()` to a single-flag read to track a
`$feature_flag_called` event with `$feature_flag` and `$feature_flag_response`
(the variant, or the enabled state for boolean flags):

```go
on, err := client.IsFeatureEnabled(ctx, "new-nav", "user-1", cohorly.WithExposureEvent())
```

It is opt-in per call, best effort (a failed send never fails the flag read),
and never emitted by `GetAllFlags`.

## Error handling

Non-2xx responses are returned as `*cohorly.HTTPError` with the status code,
response body and parsed `Retry-After`:

```go
err := client.Track(ctx, events)
if errors.Is(err, cohorly.ErrInvalidToken) {
	// bad project token (HTTP 401)
}
var httpErr *cohorly.HTTPError
if errors.As(err, &httpErr) && httpErr.Status == 429 {
	time.Sleep(httpErr.RetryAfter)
	// safe to retry the same payload
}
```

## Differences from mixpanel-go

- `NewClient` instead of `NewApiClient`; `WithAPIHost`/`WithHTTPClient`
  options instead of `EuResidency`/`ProxyApiLocation`/`HttpClient`.
- `Track` chunks batches larger than 500 instead of erroring (Mixpanel caps at
  2000).
- `PeopleUnset`/`PeopleDelete` instead of `PeopleDeleteProperty`/
  `PeopleDeleteProfile` (Cohorly has no `ignoreAlias`); `PeopleIncrement`
  takes `map[string]float64`.
- No `Import`, groups, or export APIs (not part of the Cohorly server).
- Adds `BufferedClient` (mixpanel-go is synchronous only).
