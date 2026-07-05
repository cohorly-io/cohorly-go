package cohorly

import "time"

// Event is a single analytics event sent to the /track endpoint.
type Event struct {
	// Name is the event name.
	Name string `json:"event"`
	// Properties holds the event properties, including the reserved keys
	// stamped by NewEvent (distinct_id, time, $insert_id, $lib,
	// $lib_version).
	Properties map[string]any `json:"properties"`
}

// NewEvent creates an event with the Cohorly default properties stamped:
//
//   - distinct_id: distinctID (skipped when EmptyDistinctID is passed)
//   - time: current unix time in milliseconds (unless already present in
//     properties; override with AddTime)
//   - $insert_id: a random UUID v4 for server-side deduplication (unless
//     already present; override with AddInsertID)
//   - $lib: "go"
//   - $lib_version: Version
//
// The properties map is copied; the caller's map is not mutated.
func (c *Client) NewEvent(name string, distinctID string, properties map[string]any) *Event {
	props := make(map[string]any, len(properties)+5)
	for k, v := range properties {
		props[k] = v
	}
	if distinctID != EmptyDistinctID {
		props[propertyDistinctID] = distinctID
	}
	if _, ok := props[propertyTime]; !ok {
		props[propertyTime] = time.Now().UnixMilli()
	}
	if _, ok := props[propertyInsertID]; !ok {
		props[propertyInsertID] = newInsertID()
	}
	props[propertyLib] = "go"
	props[propertyLibVersion] = Version
	return &Event{Name: name, Properties: props}
}

// AddTime overrides the event timestamp (stored as unix milliseconds).
func (e *Event) AddTime(t time.Time) {
	e.Properties[propertyTime] = t.UnixMilli()
}

// AddInsertID overrides the $insert_id used for server-side deduplication.
func (e *Event) AddInsertID(insertID string) {
	e.Properties[propertyInsertID] = insertID
}
