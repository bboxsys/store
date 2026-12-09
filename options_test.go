package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		if errors.Is(err, os.ErrNotExist) {
			continue // removed by a collection since the glob
		}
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

// TestStartGCReclaimsTheValueLog overwrites every value of a store whose
// values are in the value log and checks that the GC loop gives the space
// back once compaction has found the old versions.
func TestStartGCReclaimsTheValueLog(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	options := &Options{Location: dir, Logger: quietLogger{}, ValueThreshold: 1024}
	opts := badgerOptions(options, quietLogger{})
	opts.ValueLogFileSize = 1 << 20 // the smallest Badger allows, so that the log has many files
	// A close then flushes the memory table and compacts it into the
	// tables, which is what tells the value log which values are gone.
	opts.CompactL0OnClose = true
	store, err := openStore(options, quietLogger{}, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	const keys, size = 1000, 4096
	write := func(fill byte) {
		value := []byte(strings.Repeat(string(fill), size))
		for from := 0; from < keys; from += 100 {
			require.NoError(t, store.Update(func(tx *Tx) error {
				for i := from; i < from+100; i++ {
					if err := tx.Put(fmt.Sprintf("k:%04d", i), value); err != nil {
						return err
					}
				}
				return nil
			}))
		}
	}
	write('a')
	write('b')
	write('c')
	live := int64(keys * size)
	before := valueLogBytes(t, dir)
	require.Greater(t, before, 2*live, "three generations of every value are in the log")

	require.NoError(t, store.Close())
	store, err = openStore(options, quietLogger{}, opts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.StartGC(ctx, 10*time.Millisecond)
	deadline := time.Now().Add(30 * time.Second)
	for valueLogBytes(t, dir) > 2*live && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	after := valueLogBytes(t, dir)
	assert.LessOrEqual(t, after, 2*live, "the GC loop gave back the overwritten values (from %d bytes)", before)

	var got []byte
	require.NoError(t, store.View(func(tx *Tx) error {
		got, err = tx.Get("k:0500")
		return err
	}))
	assert.Equal(t, []byte(strings.Repeat("c", size)), got)
}

// TestStartGCStopsWithTheStore checks that the loop ends when the store is
// closed under it, without a warning for each tick.
func TestStartGCStopsWithTheStore(t *testing.T) {
	t.Parallel()
	logger := &countingLogger{}
	store, err := NewStore(&Options{Location: t.TempDir(), Logger: logger, ValueThreshold: 1024})
	require.NoError(t, err)
	store.StartGC(context.Background(), time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, store.Close())
	time.Sleep(50 * time.Millisecond)
	assert.Zero(t, logger.warnings.Load(), "a closed store is not a GC error")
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

// TestOptionsReachBadger opens a store with each of the memory and
// value-log options set and reads them back from the options Badger runs
// with; unset, Badger keeps its defaults.
func TestOptionsReachBadger(t *testing.T) {
	t.Parallel()
	def := badger.DefaultOptions("")

	store, err := NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}})
	require.NoError(t, err)
	got := store.DB.Opts()
	assert.Equal(t, def.ValueLogFileSize, got.ValueLogFileSize)
	assert.Equal(t, def.MemTableSize, got.MemTableSize)
	assert.Equal(t, def.NumMemtables, got.NumMemtables)
	require.NoError(t, store.Close())

	dir := t.TempDir()
	options := &Options{
		Location:         dir,
		Logger:           quietLogger{},
		ValueThreshold:   1024,
		ValueLogFileSize: 64 << 20,
		MemTableSize:     16 << 20,
		NumMemtables:     2,
	}
	store, err = NewStore(options)
	require.NoError(t, err)
	got = store.DB.Opts()
	assert.Equal(t, int64(64<<20), got.ValueLogFileSize)
	assert.Equal(t, int64(16<<20), got.MemTableSize)
	assert.Equal(t, 2, got.NumMemtables)
	assert.Equal(t, int64(1024), got.ValueThreshold)
	// Badger sizes a transaction from the memory table; Tx.Fits follows it.
	assert.Equal(t, int64(15*(16<<20)/100), store.DB.MaxBatchSize())
	require.NoError(t, store.PutOneRaw("k", "v"))
	require.NoError(t, store.Close())

	store, err = NewStore(options)
	require.NoError(t, err, "a store reopens under the same options")
	v, err := store.GetOneRaw("k")
	require.NoError(t, err)
	assert.Equal(t, "v", v)
	require.NoError(t, store.Close())

	_, err = NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, ValueLogFileSize: 1 << 10})
	assert.Error(t, err, "Badger refuses a value-log file under 1 MiB")
}

// countingLogger counts the warnings and errors the store logs.
type countingLogger struct {
	warnings atomic.Int64
}

func (*countingLogger) Debug(string)   {}
func (*countingLogger) Info(string)    {}
func (l *countingLogger) Warn(string)  { l.warnings.Add(1) }
func (l *countingLogger) Error(string) { l.warnings.Add(1) }
