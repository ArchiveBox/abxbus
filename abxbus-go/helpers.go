package abxbus

import (
	"fmt"
	"time"
)

var monotonic_anchor = time.Now()
var fixedRFC3339Nano = "2006-01-02T15:04:05.000000000Z07:00"

func monotonicDatetime(isoString ...string) string {
	if len(isoString) > 0 {
		if len(isoString[0]) == 30 {
			wasmMemory.Lock()
			transferEventID(isoString[0])
			canonical := lockCall("abxbus_canonical_utc") != 0
			wasmMemory.Unlock()
			if canonical {
				return isoString[0]
			}
		}
		t, err := time.Parse(time.RFC3339Nano, isoString[0])
		if err != nil {
			panic(fmt.Errorf("invalid ISO datetime: %w", err))
		}
		return t.UTC().Format(fixedRFC3339Nano)
	}
	epoch := monotonic_anchor.UnixNano() + time.Since(monotonic_anchor).Nanoseconds()
	wasmMemory.Lock()
	addr := lockCall("abxbus_now_iso", uint64(epoch))
	return readTimestamp(addr)
}

// WASM owns the timestamp buffer until the next call. Copy it while the
// caller still holds wasmMemory, including for handler transitions.
func readTimestamp(addr uint64) string {
	buf, ok := dispatchMemory.Read(uint32(addr), 30)
	stamp := string(buf)
	wasmMemory.Unlock()
	if !ok {
		panic("invalid timestamp address")
	}
	return stamp
}

func ptr[T any](v T) *T { return &v }
