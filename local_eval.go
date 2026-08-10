package cohorly

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
)

// Local flag evaluation (ADR-0011). This is a deliberate re-implementation of
// the server's evaluator (apps/server/src/store.ts) rather than a shared
// dependency - SDK packages stay standalone (repo CLAUDE.md "Ownership"). The
// hash must stay byte-identical to the server's: any change here is a
// bucketing change for every user of every flag.
//
// Two documented divergences from the server, both from ADR-0011:
//   - the RAW distinct_id is hashed (no identity-cluster resolution is possible
//     in-process), so Override lists are matched on the raw id only;
//   - a flag whose rules reference a Cohort is served with LocalEvaluable
//     false and never reaches this file - the caller falls back to
//     POST /flags/evaluate for it.

// FlagVariant is one variant of a multivariate flag. RolloutPct values across a
// flag's variants sum to exactly 100 when the list is non-empty.
type FlagVariant struct {
	Key string `json:"key"`
	// Payload is the raw JSON payload attached to the variant, nil when it
	// has none.
	Payload    json.RawMessage `json:"payload,omitempty"`
	RolloutPct float64         `json:"rolloutPct"`
}

// FlagRule is one targeting rule. Rules are ordered within a flag and the first
// match wins. DistinctIDs is the Override, an explicit allow-list.
type FlagRule struct {
	// CohortID references a cohort. Its presence makes the whole flag
	// non-locally-evaluable, so a rule carrying it is never evaluated here.
	CohortID *int `json:"cohortId,omitempty"`
	// DistinctIDs is the Override allow-list; nil means the rule applies to
	// everyone.
	DistinctIDs []string `json:"distinctIds,omitempty"`
	RolloutPct  float64  `json:"rolloutPct"`
	// Variant names an existing variant key to serve; empty means the
	// variant is picked by hash.
	Variant string `json:"variant,omitempty"`
}

// FlagDefinition is one flag as served by GET /flags/local-evaluation: the
// fields an SDK needs to evaluate in-process, and nothing else. LocalEvaluable
// is false when any rule references a cohort; the SDK must fall back to
// POST /flags/evaluate for such a flag rather than silently not matching.
type FlagDefinition struct {
	Key            string        `json:"key"`
	Name           string        `json:"name"`
	Active         bool          `json:"active"`
	Variants       []FlagVariant `json:"variants"`
	Rules          []FlagRule    `json:"rules"`
	LocalEvaluable bool          `json:"localEvaluable"`
}

// flagHashDenominator is parseInt("fffffffffffffff", 16) + 1: the denominator
// every implementation of the scheme divides the 15-hex-digit prefix by. The
// server's JavaScript uses the same value (2 ** 60), which is what the 15-f
// integer rounds to as a double.
const flagHashDenominator = float64(uint64(1) << 60)

// sha1Unit hashes input and normalizes its first 15 hex digits into [0,1).
func sha1Unit(input string) float64 {
	sum := sha1.Sum([]byte(input))
	digits := hex.EncodeToString(sum[:])[:15]
	// 15 hex digits always parse: the alphabet and the width are both fixed.
	n, err := strconv.ParseUint(digits, 16, 64)
	if err != nil {
		return 0
	}
	return float64(n) / flagHashDenominator
}

// flagBucket is the rollout bucket for a (flag, user) pair, in [0,1).
func flagBucket(flagKey, distinctID string) float64 {
	return sha1Unit(flagKey + "." + distinctID)
}

// flagVariantHash is the variant-selection hash for a (flag, user) pair, in
// [0,1). It salts with a "variant" suffix so variant assignment is independent
// of the enable/disable bucket.
func flagVariantHash(flagKey, distinctID string) float64 {
	return sha1Unit(flagKey + "." + distinctID + "variant")
}

// selectVariant walks the variants in stored order over cumulative
// rolloutPct/100 ranges and picks the one whose range contains the hash.
func selectVariant(flag FlagDefinition, distinctID string) *FlagVariant {
	if len(flag.Variants) == 0 {
		return nil
	}
	vhash := flagVariantHash(flag.Key, distinctID)
	cumulative := 0.0
	for i := range flag.Variants {
		cumulative += flag.Variants[i].RolloutPct / 100
		if vhash < cumulative {
			return &flag.Variants[i]
		}
	}
	// Guard against float drift on the last range boundary (sums are
	// validated to exactly 100 at write time).
	return &flag.Variants[len(flag.Variants)-1]
}

// evaluateFlagLocally evaluates one flag definition for a distinct id,
// in-process. Rules are walked in stored order and the first match wins,
// exactly as the server does. Callers must not pass a definition whose
// LocalEvaluable is false.
func evaluateFlagLocally(flag FlagDefinition, distinctID string) FlagResult {
	if !flag.Active {
		return FlagResult{Reason: "inactive"}
	}
	for i, rule := range flag.Rules {
		// ADR-0011: raw id only, no canonical resolution locally.
		if rule.DistinctIDs != nil && !contains(rule.DistinctIDs, distinctID) {
			continue
		}
		if rule.CohortID != nil {
			// Unreachable: a cohort rule makes the flag non-locally-evaluable.
			continue
		}
		if flagBucket(flag.Key, distinctID) >= rule.RolloutPct/100 {
			continue
		}
		variant := namedVariant(flag, rule.Variant)
		if variant == nil {
			variant = selectVariant(flag, distinctID)
		}
		result := FlagResult{Enabled: true, Reason: fmt.Sprintf("rule:%d", i)}
		if variant != nil {
			result.Variant = variant.Key
			result.Payload = variant.Payload
		}
		return result
	}
	return FlagResult{Reason: "no_match"}
}

// namedVariant looks up a variant by key, returning nil when key is empty or
// names no existing variant.
func namedVariant(flag FlagDefinition, key string) *FlagVariant {
	if key == "" {
		return nil
	}
	for i := range flag.Variants {
		if flag.Variants[i].Key == key {
			return &flag.Variants[i]
		}
	}
	return nil
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}
