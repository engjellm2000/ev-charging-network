package app

import (
	"testing"
	"time"

	"evcharge/internal/telemetry"
)

// A big batch is split into notifications under the 8000-byte limit, and
// every reading survives the trip.
func TestReadingsChunkedUnderNotifyLimit(t *testing.T) {
	ts := time.UnixMilli(1_800_000_000_123)
	var batch []telemetry.Reading
	for i := 0; i < 1000; i++ {
		batch = append(batch, telemetry.Reading{ChargerID: i, TS: ts, PowerKW: 149.94, TempC: 61.26, Status: 1})
	}
	chunks := encodeReadings("node-1", batch)
	if len(chunks) < 2 {
		t.Fatalf("expected several chunks, got %d", len(chunks))
	}
	var back []telemetry.Reading
	for _, c := range chunks {
		if len(c) >= 8000 {
			t.Fatalf("chunk of %d bytes exceeds NOTIFY's limit", len(c))
		}
		from, rs, err := decodeReadings(c)
		if err != nil || from != "node-1" {
			t.Fatalf("decode: %q %v", from, err)
		}
		back = append(back, rs...)
	}
	if len(back) != len(batch) {
		t.Fatalf("got %d readings back, want %d", len(back), len(batch))
	}
	r := back[999]
	if r.ChargerID != 999 || !r.TS.Equal(ts) || r.PowerKW != 149.9 || r.TempC != 61.3 || r.Status != 1 {
		t.Fatalf("reading changed on the way: %+v", r)
	}
}
