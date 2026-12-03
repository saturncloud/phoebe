// Package emit provides a durable metering.Emitter that ships events via a
// three-level durability ladder:
//
//  1. Valkey/Redis Streams (hot buffer, async, low-latency)
//  2. Local-disk WAL (fsync'd sequential log via tidwall/wal, for when Valkey is down)
//  3. Structured log (last resort if even the WAL fails)
//
// Emit is always non-blocking from the caller's perspective; background workers
// handle I/O. Graceful shutdown is available via Close.
package emit

import "time"

// Config holds all tunable knobs for the durable emitter.
// It is intentionally separate from config.Settings — emit is an independent
// subsystem and its config should be wired at the call site, not bloat the
// global settings struct.
type Config struct {
	// Valkey / Redis settings
	ValkeyAddr string // e.g. "localhost:6379"
	StreamName string // XADD target key, e.g. "phoebe:metering"

	// Worker pool
	WorkerCount int // number of goroutines draining the event channel
	ChanBuf     int // buffered channel capacity before falling to WAL

	// XADDBatchSize is the most queued events a worker sends to Valkey in one
	// pipelined round trip. Defaults to defaultXADDBatchSize if zero.
	XADDBatchSize int

	// XADDTimeout is the per-XADD context deadline. Defaults to 2s if zero.
	// Set lower in tests to avoid slow retries when Valkey is down.
	XADDTimeout time.Duration

	// WAL settings.
	// WALPath is the WAL DIRECTORY (tidwall/wal is directory-based). A legacy
	// single-file JSONL WAL found at this exact path is imported into the new
	// log on startup and renamed aside to "<path>.imported".
	WALPath       string
	ShipInterval  time.Duration // how often the shipper retries draining the WAL
	ShipBatchSize int           // max events per ship batch during a drain
}

// defaultXADDBatchSize bounds one pipelined XADD round trip: large enough that
// four workers keep far ahead of the request rate, small enough that a batch
// stays well under the 2 s XADD deadline.
const defaultXADDBatchSize = 128

// DefaultConfig returns a Config with safe, production-ready defaults.
func DefaultConfig() Config {
	return Config{
		ValkeyAddr:  "localhost:6379",
		StreamName:  "phoebe:metering",
		WorkerCount: 4,
		ChanBuf:     8192,
		// Kept at the historical file path on purpose: it is now the WAL
		// directory, and a pre-upgrade JSONL file found here is auto-imported.
		WALPath:       "/tmp/phoebe-metering-wal.jsonl",
		ShipInterval:  5 * time.Second,
		ShipBatchSize: 256,
	}
}
