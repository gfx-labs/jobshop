package sqlite_test

import (
	"testing"

	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// BenchmarkStore runs the hot-path benchmarks (JOB-43) on a file-backed
// database, as a host runs it. Not part of CI: go test -run '^$' -bench .
func BenchmarkStore(b *testing.B) {
	s := openTest(b, sqlite.Options{})
	b.Cleanup(func() { _ = s.Close() })
	storetest.Bench(b, s, storetest.DefaultBenchSize())
}
