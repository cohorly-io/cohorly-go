package cohorly

import "context"

// PeopleProperties is a profile update for a single user, used by PeopleSet
// and PeopleSetOnce.
type PeopleProperties struct {
	// DistinctID identifies the user profile.
	DistinctID string
	// Properties are the profile properties to write.
	Properties map[string]any
}

// NewPeopleProperties creates a profile update for distinctID.
func NewPeopleProperties(distinctID string, properties map[string]any) *PeopleProperties {
	return &PeopleProperties{DistinctID: distinctID, Properties: properties}
}

// PeopleSet sets profile properties on the given users ($set), overwriting
// existing values.
func (c *Client) PeopleSet(ctx context.Context, people []*PeopleProperties) error {
	return c.engage(ctx, people, "$set")
}

// PeopleSetOnce sets profile properties on the given users only if they are
// not already set ($set_once).
func (c *Client) PeopleSetOnce(ctx context.Context, people []*PeopleProperties) error {
	return c.engage(ctx, people, "$set_once")
}

func (c *Client) engage(ctx context.Context, people []*PeopleProperties, op string) error {
	if len(people) == 0 {
		return nil
	}
	ops := make([]map[string]any, len(people))
	for i, p := range people {
		ops[i] = map[string]any{
			"distinct_id": p.DistinctID,
			op:            p.Properties,
		}
	}
	return c.post(ctx, "/engage", ops)
}

// PeopleIncrement adds the given numeric deltas to profile properties ($add).
func (c *Client) PeopleIncrement(ctx context.Context, distinctID string, add map[string]float64) error {
	return c.post(ctx, "/engage", map[string]any{
		"distinct_id": distinctID,
		"$add":        add,
	})
}

// PeopleUnset removes the given properties from a profile ($unset).
func (c *Client) PeopleUnset(ctx context.Context, distinctID string, unset []string) error {
	return c.post(ctx, "/engage", map[string]any{
		"distinct_id": distinctID,
		"$unset":      unset,
	})
}

// PeopleDelete deletes the user profile ($delete). Event history is kept.
func (c *Client) PeopleDelete(ctx context.Context, distinctID string) error {
	return c.post(ctx, "/engage", map[string]any{
		"distinct_id": distinctID,
		"$delete":     true,
	})
}

// Alias links a new identifier to an existing distinct_id so events tracked
// under either resolve to the same user.
func (c *Client) Alias(ctx context.Context, alias string, distinctID string) error {
	return c.post(ctx, "/alias", map[string]any{
		"alias":       alias,
		"distinct_id": distinctID,
	})
}
