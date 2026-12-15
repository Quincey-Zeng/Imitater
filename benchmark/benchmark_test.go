package benchmark

import (
	"errors"
	"sync"
	"testing"
)

type benchmarkTestDB struct {
	mu           sync.Mutex
	writes       int
	writesAtStop int
	writeErr     error
}

func (*benchmarkTestDB) Init() error { return nil }

func (db *benchmarkTestDB) Stop() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.writesAtStop = db.writes
	return nil
}

func (db *benchmarkTestDB) Write(_ int, _ []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.writes++
	return db.writeErr
}

func TestBenchmark(t *testing.T) {
	for _, test := range []struct {
		name      string
		writeErr  error
		confirmed int
	}{
		{name: "successful writes", confirmed: 100},
		{name: "no successful writes", writeErr: errors.New("write failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := &benchmarkTestDB{writeErr: test.writeErr}
			b := NewBenchmark(db)
			b.Bconfig = DefaultBConfig()
			b.Distribution = "uniform"
			b.T = 0
			b.N = 100
			b.Concurrency = 4

			b.Run()

			if db.writesAtStop != b.N {
				t.Fatalf("database stopped after %d writes, want %d", db.writesAtStop, b.N)
			}
			if len(b.latency) != test.confirmed {
				t.Fatalf("recorded %d latencies, want %d", len(b.latency), test.confirmed)
			}
		})
	}
}
