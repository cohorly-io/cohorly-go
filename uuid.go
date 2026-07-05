package cohorly

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"
)

// newInsertID returns a random UUID v4 string used as the $insert_id default,
// implemented with crypto/rand to keep the module dependency-free.
func newInsertID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand should never fail; fall back to a time-derived value
		// rather than panicking in a telemetry path.
		binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))
		binary.BigEndian.PutUint64(b[8:], uint64(time.Now().UnixNano()>>1))
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
