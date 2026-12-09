package store

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCollectMetricsEstimatesKeys counts keys from the tables' index and
// the writes still in memory tables: within 10 percent of the keys a reader
// sees, with overwrites and deletes still held, before the store is closed
// (with every key in memory tables, or with Badger writing tables as the
// writes go on) and after it is opened again.
func TestCollectMetricsEstimatesKeys(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		options Options
		size    int
		flushes bool // Badger writes tables while the writes go on
	}{
		{name: "defaults", size: 200},
		{name: "1 KiB threshold", options: Options{ValueThreshold: 1024}, size: 2000},
		{name: "small memory tables", options: Options{ValueThreshold: 1024, MemTableSize: 1 << 20, NumMemtables: 2}, size: 200, flushes: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			options := c.options
			options.Location = dir
			options.Logger = quietLogger{}
			store, err := NewStore(&options)
			require.NoError(t, err)

			const n, batch, churn = 20000, 250, 400
			for i := 0; i < n-1000; i += batch {
				require.NoError(t, store.Update(func(tx *Tx) error {
					for j := i; j < i+batch; j++ {
						if err := tx.Put(fmt.Sprintf("doc:%06d", j), randomBytes(int64(j), c.size)); err != nil {
							return err
						}
					}
					return nil
				}))
			}
			type doc struct {
				ID   string `json:"id"`
				Body []byte `json:"body"`
			}
			docs := make([]doc, 1000)
			for j := range docs {
				docs[j] = doc{ID: fmt.Sprintf("%06d", n-1000+j), Body: randomBytes(int64(j), c.size/2)}
			}
			require.NoError(t, store.PutSlice("doc", "id", docs))
			var gone [][]byte
			for j := 0; j < churn; j++ {
				gone = append(gone, []byte(fmt.Sprintf("doc:%06d", j)))
			}
			require.NoError(t, store.DeleteKeys(gone))
			require.NoError(t, store.Update(func(tx *Tx) error {
				for j := 0; j < churn; j++ {
					if err := tx.Put(fmt.Sprintf("doc:%06d", n-1-j), []byte("again")); err != nil {
						return err
					}
				}
				return nil
			}))
			require.NoError(t, store.PutOneRaw("one", "more"))

			exact, _ := liveKeys(t, store)
			require.Equal(t, int64(n-churn+1), exact)
			if c.flushes {
				require.NotEmpty(t, store.DB.Tables(), "Badger wrote tables")
			} else {
				require.Empty(t, store.DB.Tables(), "every key is in memory tables")
			}
			before := store.CollectMetrics().NumKeys
			require.NoError(t, store.Close())

			store, err = NewStore(&options)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.NotEmpty(t, store.DB.Tables())
			after := store.CollectMetrics().NumKeys
			t.Logf("exact %d, estimate %d before a reopen and %d after", exact, before, after)
			assert.InEpsilon(t, exact, before, 0.10, "before a reopen")
			assert.InEpsilon(t, exact, after, 0.10, "after a reopen")
			assert.InEpsilon(t, after, before, 0.10, "the same count before and after")
			assert.GreaterOrEqual(t, after, exact, "superseded versions and deletes count")
		})
	}
}

// TestCollectMetricsReportsAllocatedBytes checks the sizes against Badger's
// sparse files: an open empty store has a value log file of 2 GiB that
// takes a few KiB, and reports the KiB.
func TestCollectMetricsReportsAllocatedBytes(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("the sizes are apparent sizes on Windows")
	}
	dir := t.TempDir()
	options := &Options{Location: dir, Logger: quietLogger{}, ValueThreshold: 1024}
	store, err := NewStore(options)
	require.NoError(t, err)

	apparent := func(pattern string) int64 {
		files, err := filepath.Glob(filepath.Join(dir, pattern))
		require.NoError(t, err)
		var n int64
		for _, f := range files {
			info, err := os.Stat(f)
			require.NoError(t, err)
			n += info.Size()
		}
		return n
	}
	require.GreaterOrEqual(t, apparent("*.vlog"), int64(1<<30), "Badger's value log file is sparse")

	m := store.CollectMetrics()
	assert.Less(t, m.SizeVLog, int64(1<<20), "an empty value log")
	assert.Less(t, m.SizeTotal, int64(8<<20), "an empty store")
	assert.GreaterOrEqual(t, m.SizeTotal, m.SizeLsm+m.SizeVLog)

	// 8 MiB of values of 4 KiB go to the value log, and to the tables
	// once the store is closed.
	for i := 0; i < 2048; i += 256 {
		require.NoError(t, store.Update(func(tx *Tx) error {
			for j := i; j < i+256; j++ {
				if err := tx.Put(fmt.Sprintf("v:%05d", j), randomBytes(int64(j), 4096)); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	// Badger writes the value log through a memory map: some file
	// systems allocate its blocks only once the pages are written back, so
	// the sizes are read once it is closed.
	require.NoError(t, store.Close())

	store = openAt(t, dir)
	m = store.CollectMetrics()
	assert.Positive(t, m.SizeLsm)
	assert.GreaterOrEqual(t, m.SizeVLog, int64(8<<20))
	assert.Less(t, m.SizeVLog, int64(10<<20))
	assert.Less(t, m.SizeTotal, int64(16<<20))
	assert.GreaterOrEqual(t, m.SizeTotal, m.SizeLsm+m.SizeVLog)
}

// TestMemWritesAreBounded checks the marks behind the count of the memory
// tables: they stay within memMarksMax however many writes there are, keep
// every entry, and drop those at or below the version written to a table.
func TestMemWritesAreBounded(t *testing.T) {
	t.Parallel()
	store := openAt(t, t.TempDir())
	var m memWrites
	const writes = 3 * memMarksMax
	for v := uint64(1); v <= writes; v++ {
		m.note(store, v, memMarkEntries)
		require.LessOrEqual(t, len(m.marks), memMarksMax)
	}
	m.note(store, 7, 5) // a version below the last mark's joins it
	assert.Equal(t, int64(writes*memMarkEntries+5), m.pending(0))
	assert.Equal(t, int64(memMarkEntries+5), m.pending(writes-1), "only the newest mark is above")
	assert.Zero(t, m.pending(writes))
	m.note(store, writes+1, 0)
	assert.Zero(t, m.pending(0), "nothing written, nothing noted")
}

// estimateAround writes with write, then reads the estimate before and
// after a reopen, and the keys a reader sees.
func estimateAround(t *testing.T, options Options, write func(store *Store)) (exact, before, after int64) {
	t.Helper()
	options.Location = t.TempDir()
	options.Logger = quietLogger{}
	store, err := NewStore(&options)
	require.NoError(t, err)
	write(store)
	exact, _ = liveKeys(t, store)
	before = store.CollectMetrics().NumKeys
	require.NoError(t, store.Close())
	store, err = NewStore(&options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	after = store.CollectMetrics().NumKeys
	t.Logf("exact %d, estimate %d before a reopen and %d after", exact, before, after)
	return exact, before, after
}

// TestCollectMetricsCountsAKeyWrittenTwiceOnce writes a key many times in
// one transaction, through Update and through DeleteKeys: Badger commits
// its last write alone, and so the estimate counts one.
func TestCollectMetricsCountsAKeyWrittenTwiceOnce(t *testing.T) {
	t.Parallel()
	exact, before, after := estimateAround(t, Options{}, func(store *Store) {
		for round := 0; round < 20; round++ {
			require.NoError(t, store.Update(func(tx *Tx) error {
				for i := 0; i < 100; i++ {
					if err := tx.Put(fmt.Sprintf("doc:%02d:%03d", round, i), []byte("v")); err != nil {
						return err
					}
					if err := tx.Put("count", []byte(fmt.Sprint(i))); err != nil {
						return err
					}
				}
				return nil
			}))
		}
		var gone [][]byte
		for i := 0; i < 50; i++ {
			gone = append(gone, []byte("doc:00:000"), []byte(fmt.Sprintf("doc:01:%03d", i)))
		}
		require.NoError(t, store.DeleteKeys(gone))
	})
	require.Equal(t, int64(2000+1-51), exact)
	assert.Equal(t, int64(20*101+51), before, "one entry per key a transaction wrote")
	assert.InEpsilon(t, after, before, 0.10, "the same count before and after a reopen")
	assert.InEpsilon(t, exact, before, 0.10, "before a reopen")
}

// TestCollectMetricsForgetsADroppedMemoryTable drops, through Badger, keys
// that were all in memory tables: Badger writes no table for them, and the
// estimate no longer counts them.
func TestCollectMetricsForgetsADroppedMemoryTableAtTheReopen(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		drop func(store *Store) error
	}{
		{"prefix", func(store *Store) error { return store.DB.DropPrefix([]byte("seal_started:")) }},
		{"all", func(store *Store) error { return store.DB.DropAll() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store := openAt(t, t.TempDir())
			for i := 0; i < 2000; i++ {
				require.NoError(t, store.PutOneRaw(fmt.Sprintf("seal_started:%06d", i), "x"))
			}
			require.Positive(t, store.CollectMetrics().NumKeys)
			require.NoError(t, c.drop(store))
			exact, _ := liveKeys(t, store)
			require.Zero(t, exact)
			// The drop's keys may still count until a flush; a reopen
			// forgets them.
			dir := store.Location
			require.NoError(t, store.Close())
			store = openAt(t, dir)
			m := store.CollectMetrics()
			t.Logf("estimate %d, tables %d", m.NumKeys, len(store.DB.Tables()))
			assert.Zero(t, m.NumKeys, "a dropped key is still counted after a reopen")
		})
	}
}

// TestCollectMetricsRunsBesideWrites collects while writers commit, so that
// the race detector sees every read CollectMetrics makes of Badger's state.
func TestCollectMetricsRunsBesideWrites(t *testing.T) {
	t.Parallel()
	store := openAt(t, t.TempDir())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 3000; i++ {
			if err := store.PutOneRaw(fmt.Sprintf("k:%06d", i), "v"); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for {
		select {
		case <-done:
			assert.Positive(t, store.CollectMetrics().NumKeys)
			return
		default:
			store.CollectMetrics()
		}
	}
}
