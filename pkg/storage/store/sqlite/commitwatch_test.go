package sqlite_test

import (
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

func commitWhere(t *testing.T, s *sqlite.Store, step string) []string {
	t.Helper()
	for _, c := range s.WriterCalls() {
		if c.Step == step {
			return c.CommitWhere
		}
	}
	return nil
}

// TestCommitWhereSamples (#1535): a commit that outlasts the sample timer
// records where the committing goroutine was, once per sample, up to the
// bound; a commit that ends first records nothing.
func TestCommitWhereSamples(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	// Fast commit: the timer is cancelled without firing.
	cancelled := 0
	sqlite.SetCommitSampler(s,
		func(time.Duration, func()) func() { return func() { cancelled++ } },
		func() string { t.Error("sampled a fast commit"); return "" })
	var tick atomic.Int64 // every clock read is a second later, so each hold is long enough to be kept
	sqlite.SetWriterClock(s, func() time.Time { return time.Unix(tick.Add(1), 0) })
	write := func(step string) error {
		return s.WriteTx(store.WithStep(ctx, step), func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
			return err
		})
	}
	require.NoError(t, write("fast"))
	assert.Equal(t, 1, cancelled)
	assert.Empty(t, commitWhere(t, s, "fast"))

	// Slow commit: the fake fires each timer as it is set, as if the commit
	// had run on for ever. The bound stops it.
	n := 0
	sqlite.SetCommitSampler(s,
		func(_ time.Duration, f func()) func() { f(); return func() {} },
		func() string { n++; return fmt.Sprintf("lib.write%d < sqlite.(*tx).Commit", n) })
	require.NoError(t, write("slow"))
	got := commitWhere(t, s, "slow")
	require.Len(t, got, 6)
	assert.Equal(t, "lib.write1 < sqlite.(*tx).Commit", got[0])
	assert.Equal(t, 6, n)
}

// TestParseCommitStack (#1535): picks the goroutine in a commit, cuts
// arguments and import paths, stops at database/sql.
func TestParseCommitStack(t *testing.T) {
	t.Parallel()
	dump := `goroutine 1 [running]:
main.main()
	/x/main.go:5 +0x1

goroutine 7 [syscall]:
modernc.org/libc.Xpwrite(0x1, 0x2, 0x3)
	/x/libc.go:1 +0x1
modernc.org/sqlite/lib.Xsqlite3WalFrames(...)
	/x/lib.go:2 +0x2
modernc.org/sqlite.(*conn).exec(0xc0001)
	/x/sqlite.go:3 +0x3
database/sql.(*Tx).Commit(0xc0002)
	/x/sql.go:4 +0x4
github.com/gfx-labs/jobshop/pkg/storage/store/sqlite.(*Store).txOnce(0xc0003)
	/x/tickets.go:5 +0x5
created by main.start in goroutine 1
	/x/main.go:9 +0x9

goroutine 8 [select]:
database/sql.(*Tx).Commit(0xc0002)
`
	// The goroutine in the commit has database/sql.(*Tx).Commit and txOnce.
	assert.Equal(t, "libc.Xpwrite < lib.Xsqlite3WalFrames < sqlite.(*conn).exec", sqlite.ParseCommitStack(dump))
	assert.Empty(t, sqlite.ParseCommitStack("goroutine 1 [running]:\nmain.main()\n"))
}
