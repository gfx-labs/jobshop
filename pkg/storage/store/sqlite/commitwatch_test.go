package sqlite_test

import (
	"database/sql"
	"fmt"
	"io/fs"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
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

// ioSeqFS is a /proc whose self/io changes between reads: the n-th read
// gets ios[n], the last one repeating.
type ioSeqFS struct {
	fstest.MapFS
	mu  sync.Mutex
	n   int
	ios []string
}

func (f *ioSeqFS) ReadFile(name string) ([]byte, error) {
	if name != "self/io" {
		return f.MapFS.ReadFile(name)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.ios[min(f.n, len(f.ios)-1)]
	f.n++
	return []byte(s), nil
}

func slowCall(t *testing.T, s *sqlite.Store, step string) sqlite.WriterCall {
	t.Helper()
	ctx := t.Context()
	var tick atomic.Int64
	sqlite.SetWriterClock(s, func() time.Time { return time.Unix(tick.Add(1), 0) })
	require.NoError(t, s.WriteTx(store.WithStep(ctx, step), func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
		return err
	}))
	for _, c := range s.WriterCalls() {
		if c.Step == step {
			return c
		}
	}
	t.Fatal("no writer call for " + step)
	return sqlite.WriterCall{}
}

// TestCommitProcEvidence (#1542): a commit that outlasts the first sample
// records the process's threads in D state with their kernel wait, the
// process's write growth since the first sample, and the host's load and
// io pressure; a fast commit, an unreadable /proc and no /proc record none.
func TestCommitProcEvidence(t *testing.T) {
	t.Parallel()
	fires := func(_ time.Duration, f func()) func() { f(); return func() {} }
	never := func(time.Duration, func()) func() { return func() {} }
	stack := func() string { return "lib.Xpwrite < sqlite.(*tx).Commit" }

	t.Run("slow", func(t *testing.T) {
		t.Parallel()
		s := newBlobStore(t)
		sqlite.SetCommitSampler(s, fires, stack)
		sqlite.SetCommitProc(s, &ioSeqFS{
			MapFS: fstest.MapFS{
				// The command holds spaces and parentheses.
				"self/task/100/stat":  {Data: []byte("100 (jobshop (w) 1) D 1 2 3\n")},
				"self/task/100/wchan": {Data: []byte("btrfs_start_ordered_extent\n")},
				"self/task/100/stack": {Data: []byte("[<0>] btrfs_start_ordered_extent+0x1a/0x90\n[<0>] btrfs_buffered_write+0x2b/0x400\n[<0>] do_syscall_64+0x58/0x120\n")},
				"self/task/101/stat":  {Data: []byte("101 (jobshop) S 1 2 3\n")},
				// In D state with nothing readable but the state.
				"self/task/102/stat": {Data: []byte("102 (jobshop) D 1 2 3\n")},
				"loadavg":            {Data: []byte("98.10 90.00 80.00 5/900 1234\n")},
				"pressure/io":        {Data: []byte("some avg10=41.00 avg60=30.00 avg300=9.00 total=5\nfull avg10=38.00 avg60=2.00 avg300=1.00 total=4\n")},
			},
			ios: []string{
				"rchar: 1\nwchar: 5000\nwrite_bytes: 1000\n",
				"rchar: 1\nwchar: 7500\nwrite_bytes: 1000\n",
			},
		})
		c := slowCall(t, s, "slow")
		assert.True(t, c.Sampled)
		require.Len(t, c.CommitBlocked, 2*6)
		assert.Equal(t, "t+1: tid=100 wchan=btrfs_start_ordered_extent stack=btrfs_start_ordered_extent < btrfs_buffered_write < do_syscall_64", c.CommitBlocked[0])
		assert.Equal(t, "t+1: tid=102", c.CommitBlocked[1])
		assert.Equal(t, int64(2500), c.CommitWchar)
		assert.Equal(t, int64(0), c.CommitWriteBytes)
		assert.Equal(t, "98.10 90.00 80.00 5/900 1234", c.HostLoad)
		assert.Equal(t, "some avg10=41.00 avg60=30.00 avg300=9.00 total=5; full avg10=38.00 avg60=2.00 avg300=1.00 total=4", c.HostIOPressure)
	})

	t.Run("fast", func(t *testing.T) {
		t.Parallel()
		s := newBlobStore(t)
		sqlite.SetCommitSampler(s, never, func() string { t.Error("sampled a fast commit"); return "" })
		sqlite.SetCommitProc(s, fstest.MapFS{"loadavg": {Data: []byte("1.00 1.00 1.00 1/1 1\n")}})
		c := slowCall(t, s, "fast")
		assert.False(t, c.Sampled)
		assert.Empty(t, c.CommitBlocked)
		assert.Empty(t, c.HostLoad)
		assert.Zero(t, c.CommitWchar)
	})

	t.Run("unreadable", func(t *testing.T) {
		t.Parallel()
		for name, fsys := range map[string]fs.FS{
			"none":  nil,
			"empty": fstest.MapFS{},
			// A task directory and a malformed io file, no state letter.
			"garbage": fstest.MapFS{
				"self/task/100/stat": {Data: []byte("garbage")},
				"self/io":            {Data: []byte("wchar: x\nwrite_bytes\n")},
				"loadavg":            {Data: []byte("")},
			},
		} {
			s := newBlobStore(t)
			sqlite.SetCommitSampler(s, fires, stack)
			sqlite.SetCommitProc(s, fsys)
			c := slowCall(t, s, "unreadable")
			assert.True(t, c.Sampled, name)
			assert.Len(t, c.CommitWhere, 6, name)
			assert.Empty(t, c.CommitBlocked, name)
			assert.Zero(t, c.CommitWriteBytes, name)
			assert.Zero(t, c.CommitWchar, name)
			assert.Empty(t, c.HostLoad, name)
			assert.Empty(t, c.HostIOPressure, name)
		}
	})
}
