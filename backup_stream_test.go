package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// streamEntry is one pb.KV of Badger's backup stream, decoded.
type streamEntry struct {
	Key, Value string
	UserMeta   string // absent and empty both decode to ""
	HasUser    bool
	Version    uint64
	ExpiresAt  uint64
	Meta       string
	StreamID   uint64
}

// decodeStream decodes Badger's backup stream into its entries and the
// sizes of its lists.
func decodeStream(t testing.TB, raw []byte) (entries []streamEntry, lists []int) {
	t.Helper()
	for len(raw) > 0 {
		require.GreaterOrEqual(t, len(raw), 8, "a list's length")
		n := binary.LittleEndian.Uint64(raw)
		raw = raw[8:]
		require.LessOrEqual(t, n, uint64(len(raw)), "a list's bytes")
		list := raw[:n]
		raw = raw[n:]
		lists = append(lists, int(n))
		for len(list) > 0 {
			field, wire, val, _, rest := protoField(t, list)
			list = rest
			if field != 1 {
				continue
			}
			require.Equal(t, uint64(2), wire)
			var e streamEntry
			for kv := val; len(kv) > 0; {
				f, _, v, x, r := protoField(t, kv)
				kv = r
				switch f {
				case 1:
					e.Key = string(v)
				case 2:
					e.Value = string(v)
				case 3:
					e.UserMeta, e.HasUser = string(v), true
				case 4:
					e.Version = x
				case 5:
					e.ExpiresAt = x
				case 6:
					e.Meta = string(v)
				case 10:
					e.StreamID = x
				}
			}
			entries = append(entries, e)
		}
	}
	return entries, lists
}

// protoField reads one protobuf field: varints and bytes are all a
// backup's lists hold.
func protoField(t testing.TB, b []byte) (field, wire uint64, val []byte, num uint64, rest []byte) {
	t.Helper()
	tag, n := binary.Uvarint(b)
	require.Positive(t, n)
	b = b[n:]
	field, wire = tag>>3, tag&7
	switch wire {
	case 0:
		num, n = binary.Uvarint(b)
		require.Positive(t, n)
		return field, wire, nil, num, b[n:]
	case 2:
		l, n := binary.Uvarint(b)
		require.Positive(t, n)
		b = b[n:]
		require.LessOrEqual(t, l, uint64(len(b)))
		return field, wire, b[:l], 0, b[l:]
	}
	t.Fatalf("wire type %d", wire)
	return
}

// unframe returns the stream bytes inside a backup.
func unframe(t testing.TB, backup []byte) []byte {
	t.Helper()
	br := newBackupReader(bytes.NewReader(backup))
	require.NoError(t, br.begin())
	raw, err := io.ReadAll(br)
	require.NoError(t, err)
	return raw
}

// frame puts stream bytes inside a backup's frame, as v0.5.0 framed
// Badger's own stream.
func frame(t testing.TB, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	bw := newBackupWriter(&out)
	require.NoError(t, bw.begin())
	_, err := bw.Write(raw)
	require.NoError(t, err)
	require.NoError(t, bw.end())
	return out.Bytes()
}

// badgerStream is what Badger's own Stream.Backup writes of store, as
// store v0.5.0 wrote it.
func badgerStream(t testing.TB, store *Store) []byte {
	t.Helper()
	stream := store.DB.NewStream()
	stream.NumGo = 1
	var raw bytes.Buffer
	_, err := stream.Backup(&raw, 0)
	require.NoError(t, err)
	return raw.Bytes()
}

// putEveryKindOfVersion writes the versions a backup has to tell apart:
// values in the tables and in the value log, empty values, user meta,
// TTLs in the future and in the past, overwrites, deletes, a key written
// again after its delete, and versions that discard the ones below them.
func putEveryKindOfVersion(t testing.TB, store *Store) {
	t.Helper()
	set := func(key string, value []byte, edit func(*badger.Entry) *badger.Entry) {
		require.NoError(t, store.DB.Update(func(txn *badger.Txn) error {
			e := badger.NewEntry([]byte(key), value)
			if edit != nil {
				e = edit(e)
			}
			return txn.SetEntry(e)
		}))
	}
	del := func(key string) {
		require.NoError(t, store.DB.Update(func(txn *badger.Txn) error { return txn.Delete([]byte(key)) }))
	}
	for i := 0; i < 200; i++ {
		set(fmt.Sprintf("small:%04d", i), randomBytes(int64(i), 40), nil)
		set(fmt.Sprintf("large:%04d", i), randomBytes(int64(i), 3000), nil)
	}
	set("empty", nil, nil)
	set("meta", []byte("m"), func(e *badger.Entry) *badger.Entry { return e.WithMeta(7) })
	set("ttl:future", []byte("f"), func(e *badger.Entry) *badger.Entry { return e.WithTTL(time.Hour).WithMeta(3) })
	set("ttl:past", []byte("p"), func(e *badger.Entry) *badger.Entry {
		e.ExpiresAt = uint64(time.Now().Add(-time.Hour).Unix())
		return e
	})
	for i := 0; i < 4; i++ {
		set("over", []byte(fmt.Sprint(i)), nil)
		set("over:large", randomBytes(int64(i), 2000), nil)
	}
	set("deleted", []byte("d"), nil)
	del("deleted")
	set("again", []byte("1"), nil)
	del("again")
	set("again", []byte("2"), nil)
	set("discard", []byte("1"), nil)
	set("discard", []byte("2"), nil)
	set("discard", []byte("3"), func(e *badger.Entry) *badger.Entry { return e.WithDiscard() })
	set("discard", []byte("4"), nil)
	set("discard:top", randomBytes(9, 2000), nil)
	set("discard:top", randomBytes(10, 2000), func(e *badger.Entry) *badger.Entry { return e.WithDiscard().WithMeta(5) })
}

// newestLive keeps, of Badger's backup stream, what a backup holds: the
// newest version of each key, unless it is deleted or expired.
func newestLive(entries []streamEntry) []streamEntry {
	var out []streamEntry
	now := uint64(time.Now().Unix())
	for i, e := range entries {
		if i > 0 && entries[i-1].Key == e.Key {
			continue
		}
		deleted := e.Meta != "" && e.Meta[0]&1 != 0
		if deleted || (e.ExpiresAt != 0 && e.ExpiresAt <= now) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// TestBackupWritesTheNewestOfBadgersStream holds the backup's own read to
// Badger's Stream.Backup, which v0.5.0 used, kept to the newest version of
// each live key: the same entries in the same order, versions, meta and
// all. The value-pointer bit, which Badger's stream copies from the source
// and its load clears, is left out.
func TestBackupWritesTheNewestOfBadgersStream(t *testing.T) {
	t.Parallel()
	store, err := NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, ValueThreshold: 1024})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	putEveryKindOfVersion(t, store)

	all, _ := decodeStream(t, badgerStream(t, store))
	want := newestLive(all)
	require.Less(t, len(want), len(all), "Badger's stream holds older versions and deletes")
	counts, err := store.BackupCounted(io.Discard)
	require.NoError(t, err)
	got, lists := decodeStream(t, unframe(t, backupBytes(t, store)))

	normalize := func(entries []streamEntry) {
		for i := range entries {
			entries[i].StreamID = 0
			if entries[i].Meta != "" {
				entries[i].Meta = string([]byte{entries[i].Meta[0] &^ 2})
			}
		}
	}
	normalize(want)
	normalize(got)
	require.Equal(t, len(want), len(got))
	for i := range want {
		require.Equal(t, want[i], got[i], "entry %d", i)
	}
	assert.Len(t, lists, 1, "a small store is one list")

	// Every kind is there.
	seen := map[string]int{}
	for _, e := range got {
		seen[e.Key]++
	}
	assert.Equal(t, 1, seen["discard"], "the newest version alone")
	assert.Equal(t, 1, seen["discard:top"])
	assert.Zero(t, seen["deleted"], "nothing of a deleted key")
	assert.Zero(t, seen["ttl:past"], "nothing of an expired key")
	assert.Equal(t, 1, seen["over"])
	assert.Equal(t, 1, seen["again"])
	assert.Equal(t, int64(400+8), counts.Keys, "small, large, empty, meta, ttl:future, over, over:large, again, discard, discard:top")
	assert.Equal(t, counts.Keys-1, counts.Durable)
}

// TestLoadReadsABackupOfBadgersStream loads a backup as v0.5.0 wrote it,
// Badger's own stream in the frame, whose lists are as long as Badger's
// batches.
func TestLoadReadsABackupOfBadgersStream(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	putEveryKindOfVersion(t, source)
	require.NoError(t, source.Update(func(tx *Tx) error {
		for i := 0; i < 1500; i++ {
			if err := tx.Put(fmt.Sprintf("bulk:%05d", i), randomBytes(int64(i), 2048)); err != nil {
				return err
			}
		}
		return nil
	}))
	raw := badgerStream(t, source)
	_, lists := decodeStream(t, raw)
	require.Greater(t, slices.Max(lists), 2*backupListBytes, "a list longer than Load hands Badger")

	// Badger's stream carries older versions and deletes; the backups of
	// the two stores, the newest live versions alone, are the same.
	restored, _ := restore(t, frame(t, raw))
	assert.Equal(t, unframe(t, backupBytes(t, source)), unframe(t, backupBytes(t, restored)))
	assert.Equal(t, badgerEntries(t, source, false), badgerEntries(t, restored, false))
}

// TestLoadInPartsKeepsTheStoreAhead loads a backup in many parts and
// checks that what Badger counts across them is right: every key is
// there, and a write after the load is newer than every loaded one.
func TestLoadInPartsKeepsTheStoreAhead(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	putEveryKindOfVersion(t, source)
	seq, err := source.Sequence("seq:ids", 10)
	require.NoError(t, err)
	var last uint64
	for i := 0; i < 25; i++ {
		last, err = seq.Next()
		require.NoError(t, err)
	}
	require.NoError(t, seq.Release())
	for i := 0; i < 5; i++ {
		require.NoError(t, source.PutOneRaw("over:last", fmt.Sprint(i)))
	}
	backup := backupBytes(t, source)

	dir := t.TempDir()
	restored := openAt(t, dir)
	// About 4 KiB a part: every entry of a large value is a part.
	require.NoError(t, restored.load(bytes.NewReader(backup), 4096))
	assert.Equal(t, unframe(t, backup), unframe(t, backupBytes(t, restored)))
	assert.Equal(t, badgerEntries(t, source, false), badgerEntries(t, restored, false))

	// The newest loaded version is the last part's; a write after the load
	// must still be newer.
	require.NoError(t, restored.PutOneRaw("over:last", "after"))
	raw, err := restored.GetOneRaw("over:last")
	require.NoError(t, err)
	assert.Equal(t, "after", raw)
	require.NoError(t, restored.PutOneRaw("small:0000", "after"))
	raw, err = restored.GetOneRaw("small:0000")
	require.NoError(t, err)
	assert.Equal(t, "after", raw)
	next, err := restored.Sequence("seq:ids", 10)
	require.NoError(t, err)
	n, err := next.Next()
	require.NoError(t, err)
	assert.Greater(t, n, last)
	require.NoError(t, next.Release())

	// And after a restart.
	require.NoError(t, restored.Close())
	restored = openAt(t, dir)
	raw, err = restored.GetOneRaw("over:last")
	require.NoError(t, err)
	assert.Equal(t, "after", raw)
}

// TestListReaderBoundsListsAndParts reads a stream of one long list and
// checks what Badger's load is handed: lists of about backupListBytes, the
// same entries in the same order, and an end of each part at its weight.
func TestListReaderBoundsListsAndParts(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	var biggest int
	require.NoError(t, source.Update(func(tx *Tx) error {
		for i := 0; i < 2000; i++ {
			v := randomBytes(int64(i), 1000+i%3000)
			biggest = max(biggest, len(v))
			if err := tx.Put(fmt.Sprintf("k:%05d", i), v); err != nil {
				return err
			}
		}
		return nil
	}))
	raw := badgerStream(t, source)
	want, lists := decodeStream(t, raw)
	require.Greater(t, slices.Max(lists), 2*backupListBytes)

	const limit = 1 << 20
	br := newBackupReader(bytes.NewReader(frame(t, raw)))
	require.NoError(t, br.begin())
	lr := newListReader(br, limit)
	var got []streamEntry
	parts := 0
	for !lr.done {
		lr.group = 0
		part, err := io.ReadAll(lr)
		require.NoError(t, err)
		entries, sizes := decodeStream(t, part)
		if len(entries) == 0 {
			continue
		}
		parts++
		weight := 0
		for _, e := range entries {
			weight += len(e.Key) + len(e.Value) + 16 + loadEntryBytes
		}
		assert.Less(t, weight, limit+biggest+64+loadEntryBytes, "a part ends at its weight")
		for _, size := range sizes {
			assert.Less(t, size, backupListBytes+biggest+64, "a list ends at backupListBytes")
		}
		got = append(got, entries...)
	}
	assert.True(t, br.done, "read to the end marker")
	assert.Greater(t, parts, 4, "the stream came in parts")
	require.Equal(t, len(want), len(got))
	for i := range want {
		require.Equal(t, want[i], got[i], "entry %d", i)
	}
}

// TestLoadRefusesADamagedStreamInAGoodFrame frames streams that a backup
// never holds: Load refuses them as invalid, and allocates nothing for a
// length the stream does not back.
func TestLoadRefusesADamagedStreamInAGoodFrame(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	putUsers(t, source)
	raw := unframe(t, backupBytes(t, source))

	huge := binary.LittleEndian.AppendUint64(nil, 1<<40)
	huge = append(huge, 1<<3|2)
	huge = binary.AppendUvarint(huge, 1<<39)
	huge = append(huge, "short"...)

	for name, stream := range map[string][]byte{
		"cut inside a list":             raw[:len(raw)-3],
		"cut inside a length":           append(append([]byte{}, raw...), 1, 2, 3),
		"an entry longer than its list": huge,
		"a wire type no list has":       append(binary.LittleEndian.AppendUint64(nil, 2), 1<<3|3, 0),
	} {
		t.Run(name, func(t *testing.T) {
			restored := openAt(t, t.TempDir())
			err := restored.Load(bytes.NewReader(frame(t, stream)))
			assert.ErrorIs(t, err, ErrInvalidBackup)
		})
	}
}

// TestBackupFailsOnAValueItCannotRead moves a value log file away: Badger
// logs the values it cannot read and hands them out empty, and Badger's
// own stream backed them up so. The backup fails.
func TestBackupFailsOnAValueItCannotRead(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	options := &Options{Location: dir, Logger: quietLogger{}, ValueThreshold: 64}
	store, err := NewStore(options)
	require.NoError(t, err)
	require.NoError(t, store.Update(func(tx *Tx) error {
		require.NoError(t, tx.Put("inline", []byte("x")))
		return tx.Put("logged", randomBytes(1, 1024))
	}))
	require.NoError(t, store.Close())
	logs, err := filepath.Glob(filepath.Join(dir, "*.vlog"))
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NoError(t, os.Rename(logs[0], filepath.Join(dir, "000009.vlog")))

	store, err = NewStore(options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	var out bytes.Buffer
	_, err = store.BackupCounted(&out)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "a value could not be read")
	assert.Error(t, openAt(t, t.TempDir()).Load(&out), "what was written is not a backup")
}

// fillLarge writes n values of size bytes in transactions of 500, closes
// the store and opens it again, so that what it holds is in its tables
// and value log and its memory tables are empty.
func fillLarge(t testing.TB, options *Options, n, size int) *Store {
	t.Helper()
	store, err := NewStore(options)
	require.NoError(t, err)
	for i := 0; i < n; i += 500 {
		require.NoError(t, store.Update(func(tx *Tx) error {
			for j := i; j < min(i+500, n); j++ {
				if err := tx.Put(fmt.Sprintf("v:%07d", j), randomBytes(int64(j), size)); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	require.NoError(t, store.Close())
	store, err = NewStore(options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// liveHeap is the heap in use after a collection.
func liveHeap() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// The memory a backup or a load may hold, by the contract, beyond what the
// store holds without them.
const boundedBytes = 64 << 20

// stallingWriter stalls on its second write, the first block of the
// stream, until the heap stops growing, and records the live heap then:
// what the read has queued ahead of a writer that does not move.
type stallingWriter struct {
	writes  int
	written int64
	stalled int64
}

func (w *stallingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == 2 {
		// The heap stops reaching new highs once the read has queued all
		// it will.
		var m runtime.MemStats
		high, steady := uint64(0), 0
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline) && steady < 10; {
			time.Sleep(50 * time.Millisecond)
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > high+1<<20 {
				high, steady = m.HeapAlloc, 0
			} else {
				steady++
			}
		}
		w.stalled = liveHeap()
	}
	w.written += int64(len(p))
	return len(p), nil
}

// TestBackupMemoryIsBounded backs up a store of 96 MiB to a writer that
// stalls: the read waits for it instead of queueing the store.
func TestBackupMemoryIsBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a store of 96 MiB")
	}
	const n, size = 24576, 4096
	store := fillLarge(t, &Options{Location: t.TempDir(), Logger: quietLogger{}, BlockCacheSize: 1 << 20}, n, size)

	base := liveHeap()
	var w stallingWriter
	counts, err := store.BackupCounted(&w)
	require.NoError(t, err)
	require.Equal(t, int64(n), counts.Keys)
	require.Greater(t, w.written, int64(n*size))
	grew := w.stalled - base
	t.Logf("live heap while the writer stalled: %d MiB above the store's own", grew>>20)
	assert.Less(t, grew, int64(boundedBytes), "what the backup holds ahead of its writer")
}

// TestLoadMemoryIsBounded loads a backup of 96 MiB into a store that keeps
// its values in the value log, where Badger's own load would batch up to
// 100 MiB of values a write, and samples the live heap all along.
func TestLoadMemoryIsBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a store of 96 MiB")
	}
	const n, size = 24576, 4096
	source := fillLarge(t, &Options{Location: t.TempDir(), Logger: quietLogger{}, BlockCacheSize: 1 << 20}, n, size)
	file, err := os.Create(filepath.Join(t.TempDir(), "backup"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	require.NoError(t, source.Backup(file))
	require.NoError(t, source.Close())
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)

	target, err := NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, BlockCacheSize: 1 << 20, ValueThreshold: 1024})
	require.NoError(t, err)
	t.Cleanup(func() { _ = target.Close() })

	base := liveHeap()
	var peak atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if h := liveHeap(); h > peak.Load() {
				peak.Store(h)
			}
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()
	err = target.Load(file)
	close(stop)
	wg.Wait()
	require.NoError(t, err)

	keys, _ := liveKeys(t, target)
	require.Equal(t, int64(n), keys)
	grew := peak.Load() - base
	t.Logf("peak live heap during the load: %d MiB above the empty store's", grew>>20)
	assert.Less(t, grew, int64(boundedBytes), "what the load holds in writes")

	var v []byte
	require.NoError(t, target.View(func(tx *Tx) error {
		v, err = tx.Get(fmt.Sprintf("v:%07d", n-1))
		return err
	}))
	assert.Equal(t, randomBytes(int64(n-1), size), v)
}

// TestBackupMemoryIsBoundedWithLargeValues backs up a store of values
// larger than a list to a writer that stalls: each list holds one value,
// and the read keeps bytes, not lists, ahead of the writer, so it holds
// about two values and not eight.
func TestBackupMemoryIsBoundedWithLargeValues(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a store of 144 MiB")
	}
	const n, size = 12, 12 << 20
	options := &Options{Location: t.TempDir(), Logger: quietLogger{}, BlockCacheSize: 1 << 20}
	store, err := NewStore(options)
	require.NoError(t, err)
	for i := 0; i < n; i++ {
		require.NoError(t, store.Update(func(tx *Tx) error {
			return tx.Put(fmt.Sprintf("big:%02d", i), randomBytes(int64(i), size))
		}))
	}
	require.NoError(t, store.Close())
	store, err = NewStore(options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	base := liveHeap()
	var w stallingWriter
	counts, err := store.BackupCounted(&w)
	require.NoError(t, err)
	require.Equal(t, int64(n), counts.Keys)
	grew := w.stalled - base
	t.Logf("live heap while the writer stalled: %d MiB above the store's own", grew>>20)
	assert.Less(t, grew, int64(boundedBytes), "what the backup holds ahead of its writer")
}
