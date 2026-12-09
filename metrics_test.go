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

// TestCollectMetricsEstimatesKeys counts keys from the tables' index:
// within 10 percent of the keys a reader sees, with overwrites and deletes
// still in the tables.
func TestCollectMetricsEstimatesKeys(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store := openAt(t, dir)
	const n = 20000
	for i := 0; i < n; i += 1000 {
		require.NoError(t, store.Update(func(tx *Tx) error {
			for j := i; j < i+1000; j++ {
				if err := tx.Put(fmt.Sprintf("doc:%06d", j), randomBytes(int64(j), 200)); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	require.NoError(t, store.Update(func(tx *Tx) error {
		for j := 0; j < n/40; j++ {
			if err := tx.Delete(fmt.Sprintf("doc:%06d", j)); err != nil {
				return err
			}
			if err := tx.Put(fmt.Sprintf("doc:%06d", n-1-j), []byte("again")); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, store.Close())
	store = openAt(t, dir)

	exact, _ := liveKeys(t, store)
	require.Equal(t, int64(n-n/40), exact)
	m := store.CollectMetrics()
	t.Logf("estimate %d, exact %d", m.NumKeys, exact)
	assert.InEpsilon(t, exact, m.NumKeys, 0.10)
	assert.GreaterOrEqual(t, m.NumKeys, exact, "superseded versions and deletes count")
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
