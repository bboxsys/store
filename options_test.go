package store

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// valueLogBytes is the apparent size of the store's value-log files.
func valueLogBytes(t testing.TB, dir string) int64 {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.vlog"))
	require.NoError(t, err)
	var n int64
	for _, f := range files {
		fi, err := os.Stat(f)
		require.NoError(t, err)
		n += fi.Size()
	}
	return n
}

func TestSyncWritesSyncsEachCommit(t *testing.T) {
	t.Parallel()
	for _, sync := range []bool{false, true} {
		dir := t.TempDir()
		store, err := NewStore(&Options{Location: dir, Logger: quietLogger{}, SyncWrites: sync})
		require.NoError(t, err)
		assert.Equal(t, sync, store.DB.Opts().SyncWrites, "Badger syncs each commit only when asked")

		require.NoError(t, store.Update(func(tx *Tx) error {
			return tx.Put("k", []byte("v"))
		}))
		require.NoError(t, store.PutOne("j", "w"))
		require.NoError(t, store.Close())

		store = openAt(t, dir)
		var got string
		require.NoError(t, store.GetOne("j", &got))
		assert.Equal(t, "w", got)
		ok, err := hasKey(store, "k")
		require.NoError(t, err)
		assert.True(t, ok)
	}
}

func TestValueThresholdMovesLargeValues(t *testing.T) {
	t.Parallel()
	const n, large, small = 200, 4096, 100

	// write fills a store opened with threshold and returns the bytes of
	// its value log and the threshold Badger runs with.
	write := func(threshold int64, size int) (int64, int64) {
		dir := t.TempDir()
		store, err := NewStore(&Options{Location: dir, Logger: quietLogger{}, ValueThreshold: threshold})
		require.NoError(t, err)
		threshold = store.DB.Opts().ValueThreshold
		value := []byte(strings.Repeat("v", size))
		require.NoError(t, store.Update(func(tx *Tx) error {
			for i := 0; i < n; i++ {
				if err := tx.Put(fmt.Sprintf("k:%04d", i), value); err != nil {
					return err
				}
			}
			return nil
		}))
		require.NoError(t, store.Close())
		vlog := valueLogBytes(t, dir)

		store = openAt(t, dir)
		require.NoError(t, store.View(func(tx *Tx) error {
			got, err := tx.Get("k:0007")
			if err != nil {
				return err
			}
			assert.Equal(t, value, got)
			return nil
		}))
		return vlog, threshold
	}

	vlog, threshold := write(0, large)
	assert.Less(t, vlog, int64(large), "by default a 4 KiB value stays in the tables")
	assert.Equal(t, int64(1<<20), threshold)

	vlog, threshold = write(1024, large)
	assert.GreaterOrEqual(t, vlog, int64(n*large), "at 1024 bytes a 4 KiB value goes to the value log")
	assert.Equal(t, int64(1024), threshold)

	vlog, _ = write(1024, small)
	assert.Less(t, vlog, int64(n*small), "a value under the threshold stays in the tables")

	// A store written under one threshold opens under another, with its
	// values where they were written.
	dir := t.TempDir()
	first, err := NewStore(&Options{Location: dir, Logger: quietLogger{}, ValueThreshold: 1024})
	require.NoError(t, err)
	require.NoError(t, first.PutOneRaw("big", strings.Repeat("b", large)))
	require.NoError(t, first.Close())
	second := openAt(t, dir)
	require.NoError(t, second.PutOneRaw("big2", strings.Repeat("c", large)))
	got, err := second.GetOneRaw("big")
	require.NoError(t, err)
	assert.Equal(t, strings.Repeat("b", large), got)

	_, err = NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, ValueThreshold: 2 << 20})
	assert.Error(t, err, "Badger refuses a threshold above 1 MiB")
}

func TestOptionsKeepBadgerDefaults(t *testing.T) {
	t.Parallel()
	opts := badgerOptions(&Options{Location: "dir"}, quietLogger{})
	def := badger.DefaultOptions("dir")
	assert.Equal(t, def.SyncWrites, opts.SyncWrites)
	assert.Equal(t, def.ValueThreshold, opts.ValueThreshold)
	assert.Equal(t, def.IndexCacheSize, opts.IndexCacheSize)
	assert.Equal(t, def.BlockCacheSize, opts.BlockCacheSize)

	opts = badgerOptions(&Options{Location: "dir", SyncWrites: true, ValueThreshold: 1024, BlockCacheSize: 16 << 20}, quietLogger{})
	assert.True(t, opts.SyncWrites)
	assert.Equal(t, int64(1024), opts.ValueThreshold)
	assert.Equal(t, int64(16<<20), opts.BlockCacheSize)
}

