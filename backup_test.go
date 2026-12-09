package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openAt(t testing.TB, dir string) *Store {
	t.Helper()
	store, err := NewStore(&Options{Location: dir, Logger: quietLogger{}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func backupBytes(t testing.TB, store *Store) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, store.Backup(&buf))
	return buf.Bytes()
}

// restore loads backup into a store on a new directory.
func restore(t testing.TB, backup []byte) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	store := openAt(t, dir)
	require.NoError(t, store.Load(bytes.NewReader(backup)))
	return store, dir
}

// badgerEntry is one version of one key as Badger holds it. Gone is a
// deleted or expired version, which has no value to compare.
type badgerEntry struct {
	Key       string
	Version   uint64
	UserMeta  byte
	ExpiresAt uint64
	Gone      bool
	Size      int
	Sum       [sha256.Size]byte
}

// badgerEntries reads the store below the package: every key Badger shows
// a reader, or with allVersions each key's versions from the newest down
// to the first deleted or expired one.
func badgerEntries(t testing.TB, store *Store, allVersions bool) []badgerEntry {
	t.Helper()
	var entries []badgerEntry
	require.NoError(t, store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.AllVersions = allVersions
		it := txn.NewIterator(opts)
		defer it.Close()
		ended := "" // the key whose remaining versions lie under a gone one
		hasEnded := false
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := string(item.Key())
			if hasEnded && key == ended {
				continue
			}
			e := badgerEntry{
				Key:       key,
				Version:   item.Version(),
				UserMeta:  item.UserMeta(),
				ExpiresAt: item.ExpiresAt(),
				Gone:      item.IsDeletedOrExpired(),
			}
			hasEnded = e.Gone
			ended = key
			if !e.Gone {
				if err := item.Value(func(val []byte) error {
					e.Size = len(val)
					e.Sum = sha256.Sum256(val)
					return nil
				}); err != nil {
					return err
				}
			}
			entries = append(entries, e)
		}
		return nil
	}))
	return entries
}

// requireSameStore fails unless got, loaded from a backup of want, holds
// exactly what a reader of want sees: every live key at its newest
// version, and no other version, deleted key or expired key.
func requireSameStore(t testing.TB, want, got *Store) {
	t.Helper()
	w := badgerEntries(t, want, false)
	for _, allVersions := range []bool{false, true} {
		g := badgerEntries(t, got, allVersions)
		require.Equal(t, len(w), len(g), "number of entries (all versions: %v)", allVersions)
		for i := range w {
			if w[i] != g[i] {
				require.Equal(t, w[i], g[i], "entry %d (all versions: %v)", i, allVersions)
			}
		}
	}
}

func randomBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func TestBackupAndLoadEveryKindOfData(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	const account = "acct-1"

	// JSON documents, one at a time, scoped, as a slice and from a stream.
	users := putUsers(t, source)
	scoped := putScopedUsers(t, source, account)
	require.NoError(t, source.PutSlice("slice", "email", users))
	require.NoError(t, source.PutStream("stream", strings.NewReader(usersStream)))

	// Raw strings, user meta bytes and TTLs.
	require.NoError(t, source.PutOneRaw("config:version", "1.2.3"))
	require.NoError(t, source.PutOneRaw("flag:on", "true"))
	require.NoError(t, source.PutOneWithTTL("ttl:json", &users[0], time.Hour))
	require.NoError(t, source.PutOneWithTTLAndMeta("ttl:meta", &users[1], time.Hour, 7))
	require.NoError(t, source.PutOneRawWithTTL("ttl:raw", "soon", time.Hour))
	require.NoError(t, source.PutOneRawWithTTLAndMeta("ttl:rawmeta", "soon", time.Hour, 9))
	require.NoError(t, source.PutScopedWithTTL(account, "session", "s1", &users[2], time.Hour))
	expires := !testing.Short()
	if expires {
		require.NoError(t, source.PutOneRawWithTTL("ttl:gone", "already expired", time.Second))
	}

	// A transaction: JSON beside binary values, an empty value, a TTL, and
	// keys with bytes that are not text.
	vector := []byte{0x00, 0x01, 0x7f, 0x80, 0xff, 0x00}
	require.NoError(t, source.Update(func(tx *Tx) error {
		require.NoError(t, tx.PutJSON(account+":doc:d1", map[string]string{"title": "one"}))
		require.NoError(t, tx.Put(account+":vec:d1:000000", vector))
		require.NoError(t, tx.Put(account+":tag:go:d1", nil))
		require.NoError(t, tx.PutWithTTL(account+":lock:d1", []byte("held"), time.Hour))
		require.NoError(t, tx.Put("\x00first", []byte("zero byte")))
		require.NoError(t, tx.Put("\xff\xfflast", []byte("ff bytes")))
		return tx.Put("bin:\x00\xff:key", []byte{0xff})
	}))

	// Escaped key segments.
	escaped := JoinKey(account, "tag", "a:b%c", "file:name.md")
	require.NoError(t, source.PutOneRaw(escaped, "escaped"))
	require.NoError(t, source.PutScoped(account, "ext", EscapeKeySegment("urn:x:1"), &users[3]))

	// Values large enough for the value log, and for several backup blocks.
	large := map[string][]byte{}
	for i := 0; i < 3; i++ {
		key := fmt.Sprintf("%s:blob:%d", account, i)
		large[key] = randomBytes(int64(i+1), 2<<20+i*4099)
		require.NoError(t, source.Update(func(tx *Tx) error {
			return tx.Put(key, large[key])
		}))
	}
	require.Less(t, source.DB.Opts().ValueThreshold, int64(2<<20), "values of this size go to the value log")

	// Overwritten keys: several versions of one key.
	for i := 0; i < 4; i++ {
		require.NoError(t, source.PutOneRaw("counter:hits", strconv.Itoa(i)))
	}

	// Deleted keys: one key, a prefix, in a transaction, and a key written
	// again after its delete.
	for i := 0; i < 5; i++ {
		require.NoError(t, source.PutOneRaw(fmt.Sprintf("tmp:%d", i), "x"))
	}
	require.NoError(t, source.PutOneRaw("gone:one", "x"))
	require.NoError(t, source.PutOneRaw("gone:tx", "x"))
	require.NoError(t, source.PutOneRaw("back:again", "first"))
	require.NoError(t, source.DeleteOneByKey("gone:one"))
	require.NoError(t, source.DeleteByPrefix("tmp:"))
	require.NoError(t, source.Update(func(tx *Tx) error { return tx.Delete("gone:tx") }))
	require.NoError(t, source.DeleteOneByKey("back:again"))
	require.NoError(t, source.PutOneRaw("back:again", "second"))
	require.NoError(t, source.DeleteScoped(account, "user", scoped[0].UUID.String()))

	// Sequences: one released, one still open when the backup is made.
	released, err := source.Sequence(account+":seq:released", 100)
	require.NoError(t, err)
	for i := 0; i < 7; i++ {
		_, err := released.Next()
		require.NoError(t, err)
	}
	require.NoError(t, released.Release())
	open, err := source.Sequence(account+":seq:open", 10)
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		_, err := open.Next()
		require.NoError(t, err)
	}

	if expires {
		time.Sleep(2 * time.Second)
		_, err := source.GetOneRaw("ttl:gone")
		require.ErrorIs(t, err, badger.ErrKeyNotFound)
	}

	backup := backupBytes(t, source)
	assert.Greater(t, len(backup), 3*backupBlockSize, "the large values span several blocks")
	restored, dir := restore(t, backup)

	// Every live key at its newest version, key by key, and nothing else.
	requireSameStore(t, source, restored)
	held := map[string]int{}
	for _, e := range badgerEntries(t, restored, true) {
		held[e.Key]++
	}
	for _, key := range []string{"gone:one", "gone:tx", "tmp:0", "tmp:4", "ttl:gone"} {
		assert.Zero(t, held[key], "nothing of %q is in the backup", key)
	}
	assert.Equal(t, 1, held["counter:hits"], "the newest of four versions")
	assert.Equal(t, 1, held["back:again"], "the write after the delete")

	// And the same through the package.
	var u User
	require.NoError(t, restored.GetOne(fmt.Sprintf("users:%s", users[0].UUID), &u))
	assert.Equal(t, users[0], u)
	var list []User
	require.NoError(t, restored.Get("users:", &list))
	assert.Len(t, list, len(users))
	list = nil
	require.NoError(t, restored.Get("slice:", &list))
	assert.Len(t, list, len(users))
	n, err := restored.GetCount(&Query{Prefix: "stream"})
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	list = nil
	require.NoError(t, restored.ListScoped(account, "user", &list))
	assert.Len(t, list, len(scoped)-1)
	require.NoError(t, restored.GetScoped(account, "ext", EscapeKeySegment("urn:x:1"), &u))
	assert.Equal(t, users[3], u)

	raw, err := restored.GetOneRaw("config:version")
	require.NoError(t, err)
	assert.Equal(t, "1.2.3", raw)
	ok, err := restored.GetKeyExists("flag:on")
	require.NoError(t, err)
	assert.True(t, ok)
	raw, err = restored.GetOneRaw(escaped)
	require.NoError(t, err)
	assert.Equal(t, "escaped", raw)
	raw, err = restored.GetOneRaw("counter:hits")
	require.NoError(t, err)
	assert.Equal(t, "3", raw)
	raw, err = restored.GetOneRaw("back:again")
	require.NoError(t, err)
	assert.Equal(t, "second", raw)

	list = nil
	require.NoError(t, restored.GetByMeta(7, &list))
	require.Len(t, list, 1)
	assert.Equal(t, users[1], list[0])
	require.NoError(t, restored.GetOne("ttl:json", &u))
	assert.Equal(t, users[0], u)

	require.NoError(t, restored.View(func(tx *Tx) error {
		v, err := tx.Get(account + ":vec:d1:000000")
		require.NoError(t, err)
		assert.Equal(t, vector, v)
		ok, err := tx.Has(account + ":tag:go:d1")
		require.NoError(t, err)
		assert.True(t, ok, "an empty value is still a key")
		v, err = tx.Get("\x00first")
		require.NoError(t, err)
		assert.Equal(t, "zero byte", string(v))
		v, err = tx.Get("\xff\xfflast")
		require.NoError(t, err)
		assert.Equal(t, "ff bytes", string(v))
		for key, want := range large {
			v, err := tx.Get(key)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(want, v), "large value %q", key)
		}
		return nil
	}))

	for _, key := range []string{"gone:one", "gone:tx", "tmp:0", "tmp:4", "ttl:gone",
		ScopedKey(account, "user", scoped[0].UUID.String())} {
		_, err := restored.GetOneRaw(key)
		assert.ErrorIs(t, err, badger.ErrKeyNotFound, "%q stays deleted", key)
	}

	// The restored store is a store like any other: it takes writes, and
	// what it was loaded with is still there after a restart.
	require.NoError(t, restored.Close())
	restored = openAt(t, dir)
	requireSameStore(t, source, restored)
	require.NoError(t, restored.PutOneRaw("counter:hits", "4"))
	require.NoError(t, restored.DeleteOneByKey("config:version"))
	raw, err = restored.GetOneRaw("counter:hits")
	require.NoError(t, err)
	assert.Equal(t, "4", raw)
	_, err = restored.GetOneRaw("config:version")
	assert.ErrorIs(t, err, badger.ErrKeyNotFound)
}

// TestBackupAndLoadCountLikeTheirSiblings pins the operation metrics: a
// load is one put, as PutSlice is, and a backup is not counted, as the
// prefix reads are not.
func TestBackupAndLoadCountLikeTheirSiblings(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	require.NoError(t, source.PutOneRaw("config:version", "1"))
	before := source.CollectMetrics()
	backup := backupBytes(t, source)
	after := source.CollectMetrics()
	assert.Equal(t, before.PutOps, after.PutOps)
	assert.Equal(t, before.GetOps, after.GetOps)
	assert.Equal(t, before.DeleteOps, after.DeleteOps)

	restored, _ := restore(t, backup)
	m := restored.CollectMetrics()
	assert.Equal(t, int64(1), m.PutOps)
	assert.Zero(t, m.GetOps)
	assert.Zero(t, m.DeleteOps)
	keys, _ := liveKeys(t, restored)
	assert.Equal(t, int64(1), keys)
}

func TestBackupOfEmptyStore(t *testing.T) {
	t.Parallel()
	backup := backupBytes(t, testOpen(t))
	assert.Len(t, backup, len(backupMagic)+backupEndBytes)
	restored, _ := restore(t, backup)
	assert.Empty(t, badgerEntries(t, restored, true))
	require.NoError(t, restored.Load(bytes.NewReader(backup)), "an empty backup leaves the store empty")
}

// TestBackupUnderConcurrentWrites backs up while transactions run that each
// change three keys far apart in key order and add one numbered record, and
// checks that every backup holds whole transactions only.
func TestBackupUnderConcurrentWrites(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	const groups = 4000
	groupKeys := func(i int) [3]string {
		return [3]string{
			fmt.Sprintf("a:grp:%05d", i),
			fmt.Sprintf("m:grp:%05d", i),
			fmt.Sprintf("z:grp:%05d", i),
		}
	}
	for from := 0; from < groups; from += 500 {
		require.NoError(t, source.Update(func(tx *Tx) error {
			for i := from; i < from+500; i++ {
				for _, key := range groupKeys(i) {
					if err := tx.Put(key, []byte("0")); err != nil {
						return err
					}
				}
			}
			return nil
		}))
	}
	seq, err := source.Sequence("seq:log", 50)
	require.NoError(t, err)

	stop := make(chan struct{})
	var committed atomic.Int64
	var wg sync.WaitGroup
	stopWriters := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
	})
	defer stopWriters()
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				keys := groupKeys(rng.Intn(groups))
				err := source.Update(func(tx *Tx) error {
					v, err := tx.Get(keys[0])
					if err != nil {
						return err
					}
					gen, err := strconv.Atoi(string(v))
					if err != nil {
						return err
					}
					next := []byte(strconv.Itoa(gen + 1))
					for _, key := range keys {
						if err := tx.Put(key, next); err != nil {
							return err
						}
					}
					n, err := seq.Next()
					if err != nil {
						return err
					}
					return tx.Put(fmt.Sprintf("log:%020d", n), []byte(keys[0]))
				})
				if errors.Is(err, badger.ErrConflict) {
					continue
				}
				if !assert.NoError(t, err) {
					return
				}
				committed.Add(1)
			}
		}(g)
	}

	var backups [][]byte
	deadline := time.Now().Add(time.Minute)
	for i := 0; i < 5; i++ {
		for before := committed.Load(); committed.Load() < before+50; {
			require.True(t, time.Now().Before(deadline), "the writers stopped writing")
			time.Sleep(time.Millisecond)
		}
		backups = append(backups, backupBytes(t, source))
	}
	stopWriters()

	records := -1
	for i, backup := range backups {
		restored, _ := restore(t, backup)
		generations, logged := 0, 0
		var lastNumber uint64
		require.NoError(t, restored.View(func(tx *Tx) error {
			var err error
			for g := 0; g < groups; g++ {
				keys := groupKeys(g)
				a, err := tx.Get(keys[0])
				if err != nil {
					return err
				}
				for _, key := range keys[1:] {
					v, err := tx.Get(key)
					if err != nil {
						return err
					}
					if !bytes.Equal(a, v) {
						return fmt.Errorf("%q is %s and %q is %s: they were written together", keys[0], a, key, v)
					}
				}
				gen, err := strconv.Atoi(string(a))
				if err != nil {
					return err
				}
				generations += gen
			}
			return tx.Scan(ScanOptions{Prefix: "log:", KeysOnly: true}, func(key string, _ []byte) error {
				logged++
				lastNumber, err = strconv.ParseUint(strings.TrimPrefix(key, "log:"), 10, 64)
				return err
			})
		}))
		assert.Equal(t, generations, logged, "backup %d: one record for every change", i)
		assert.Greater(t, logged, records, "backup %d holds more than the one before", i)
		records = logged

		// The restored sequence goes on above every number in the backup.
		restoredSeq, err := restored.Sequence("seq:log", 50)
		require.NoError(t, err)
		n, err := restoredSeq.Next()
		require.NoError(t, err)
		assert.Greater(t, n, lastNumber, "backup %d", i)
	}

	// With the writers stopped, a backup is the store exactly.
	restored, _ := restore(t, backupBytes(t, source))
	requireSameStore(t, source, restored)
}

func TestSequenceContinuesAfterRestore(t *testing.T) {
	t.Parallel()
	source := testOpen(t)

	released, err := source.Sequence("seq:released", 100)
	require.NoError(t, err)
	for i := 0; i < 7; i++ {
		_, err := released.Next()
		require.NoError(t, err)
	}
	require.NoError(t, released.Release())

	// Left open over the backup, 150 numbers into leases of 100.
	open, err := source.Sequence("seq:open", 100)
	require.NoError(t, err)
	var last uint64
	for i := 0; i < 150; i++ {
		last, err = open.Next()
		require.NoError(t, err)
	}
	require.Equal(t, uint64(150), last)

	backup := backupBytes(t, source)

	// The source goes on, past the lease that is in the backup.
	for i := 0; i < 100; i++ {
		last, err = open.Next()
		require.NoError(t, err)
	}
	require.Equal(t, uint64(250), last)

	restored, _ := restore(t, backup)
	seq, err := restored.Sequence("seq:released", 100)
	require.NoError(t, err)
	n, err := seq.Next()
	require.NoError(t, err)
	assert.Equal(t, uint64(8), n, "a released sequence continues without a gap")

	// An open one continues at the end of the lease it held: above every
	// number handed out before the backup, with the rest of that lease as a
	// gap. The restored store knows nothing of 201 to 250, which the source
	// handed out after the backup, and hands them out again.
	seq, err = restored.Sequence("seq:open", 100)
	require.NoError(t, err)
	n, err = seq.Next()
	require.NoError(t, err)
	assert.Equal(t, uint64(201), n)
}

func TestLoadNeedsEmptyStore(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	require.NoError(t, source.PutOneRaw("config:version", "from the backup"))
	backup := backupBytes(t, source)

	t.Run("a key", func(t *testing.T) {
		store := testOpen(t)
		require.NoError(t, store.PutOneRaw("config:version", "already here"))
		require.ErrorIs(t, store.Load(bytes.NewReader(backup)), ErrNotEmpty)
		raw, err := store.GetOneRaw("config:version")
		require.NoError(t, err)
		assert.Equal(t, "already here", raw)
	})
	t.Run("a deleted key", func(t *testing.T) {
		store := testOpen(t)
		require.NoError(t, store.PutOneRaw("other:key", "x"))
		require.NoError(t, store.DeleteOneByKey("other:key"))
		require.ErrorIs(t, store.Load(bytes.NewReader(backup)), ErrNotEmpty)
	})
	t.Run("an open sequence", func(t *testing.T) {
		store := testOpen(t)
		_, err := store.Sequence("seq:a", 10)
		require.NoError(t, err)
		require.ErrorIs(t, store.Load(bytes.NewReader(backup)), ErrNotEmpty)
	})
	t.Run("a second load", func(t *testing.T) {
		store, _ := restore(t, backup)
		require.ErrorIs(t, store.Load(bytes.NewReader(backup)), ErrNotEmpty)
	})
	t.Run("the reader is left alone", func(t *testing.T) {
		store := testOpen(t)
		require.NoError(t, store.PutOneRaw("other:key", "x"))
		r := bytes.NewReader(backup)
		require.ErrorIs(t, store.Load(r), ErrNotEmpty)
		assert.Equal(t, len(backup), r.Len())
	})
	t.Run("a directory opened before", func(t *testing.T) {
		dir := t.TempDir()
		store, err := NewStore(&Options{Location: dir, Logger: quietLogger{}})
		require.NoError(t, err)
		require.NoError(t, store.Close())
		store = openAt(t, dir)
		require.NoError(t, store.Load(bytes.NewReader(backup)))
		raw, err := store.GetOneRaw("config:version")
		require.NoError(t, err)
		assert.Equal(t, "from the backup", raw)
	})
}

func TestLoadRefusesDamagedBackup(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	putUsers(t, source)
	for i := 0; i < 2; i++ {
		require.NoError(t, source.Update(func(tx *Tx) error {
			return tx.Put(fmt.Sprintf("blob:%d", i), randomBytes(int64(i+10), 3<<19))
		}))
	}
	good := backupBytes(t, source)
	header := len(backupMagic)
	secondBlock := header + backupBlockSize + backupFrameBytes
	require.Greater(t, len(good), secondBlock+backupBlockSize, "the backup has several blocks")

	var badgerStream bytes.Buffer
	_, err := source.DB.Backup(&badgerStream, 0)
	require.NoError(t, err)

	flip := func(at int) []byte {
		b := append([]byte(nil), good...)
		b[at] ^= 0x10
		return b
	}
	cases := []struct {
		name   string
		backup []byte
	}{
		{"nothing", nil},
		{"not a backup", []byte(strings.Repeat("this is not a backup. ", 20))},
		{"Badger's own stream", badgerStream.Bytes()},
		{"cut inside the header", good[:header-5]},
		{"the header alone", good[:header]},
		{"cut inside a block", good[:secondBlock+1000]},
		{"cut between two blocks", good[:secondBlock]},
		{"cut before the end marker", good[:len(good)-backupEndBytes]},
		{"cut inside the end marker", good[:len(good)-1]},
		{"a block left out", append(append([]byte(nil), good[:header]...), good[secondBlock:]...)},
		{"a bit flipped in the header", flip(3)},
		{"a bit flipped in a length", flip(header + 1)},
		{"a bit flipped in the first block", flip(header + 5000)},
		{"a bit flipped in a later block", flip(secondBlock + 5000)},
		{"a bit flipped in a checksum", flip(secondBlock - 2)},
		{"a bit flipped in the end marker", flip(len(good) - 9)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store := testOpen(t)
			err := store.Load(bytes.NewReader(c.backup))
			require.ErrorIs(t, err, ErrInvalidBackup)
		})
	}

	t.Run("the reader fails", func(t *testing.T) {
		t.Parallel()
		store := testOpen(t)
		reset := errors.New("connection reset")
		r := io.MultiReader(bytes.NewReader(good[:secondBlock+1000]), errReader{reset})
		err := store.Load(r)
		require.ErrorIs(t, err, reset)
		assert.NotErrorIs(t, err, ErrInvalidBackup)
	})
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

// failingWriter accepts room bytes and then fails.
type failingWriter struct {
	buf  bytes.Buffer
	room int
	err  error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if len(p) > w.room {
		n, _ := w.buf.Write(p[:w.room])
		w.room = 0
		return n, w.err
	}
	w.room -= len(p)
	return w.buf.Write(p)
}

func TestBackupReturnsTheWritersError(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	for i := 0; i < 2; i++ {
		require.NoError(t, source.Update(func(tx *Tx) error {
			return tx.Put(fmt.Sprintf("blob:%d", i), randomBytes(int64(i+20), 3<<19))
		}))
	}
	whole := len(backupBytes(t, source))
	full := errors.New("no space left on device")
	for _, room := range []int{0, 10, len(backupMagic), backupBlockSize, whole - backupEndBytes, whole - 1} {
		w := &failingWriter{room: room, err: full}
		require.ErrorIs(t, source.Backup(w), full, "room for %d bytes", room)
		// What the writer did receive is not a backup.
		err := testOpen(t).Load(bytes.NewReader(w.buf.Bytes()))
		require.ErrorIs(t, err, ErrInvalidBackup, "room for %d bytes", room)
	}
}

func TestBackupAndLoadOnClosedStore(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	require.NoError(t, source.PutOneRaw("config:version", "1"))
	backup := backupBytes(t, source)

	store := testOpen(t)
	require.NoError(t, store.Close())
	var buf bytes.Buffer
	assert.ErrorIs(t, store.Backup(&buf), badger.ErrDBClosed)
	assert.Zero(t, buf.Len())
	assert.ErrorIs(t, store.Load(bytes.NewReader(backup)), badger.ErrDBClosed)
}

// TestBackupFailsOnAKeyBadgerSkips makes every key unreadable to Badger's
// backup (it refuses versions below the one it is asked to start from, and
// the stream's own filter is not set) and checks that the store hears of
// it. Badger itself logs each key, leaves it out and reports success.
func TestBackupFrameRoundTrip(t *testing.T) {
	t.Parallel()
	for _, size := range []int{0, 1, backupBlockSize - 1, backupBlockSize, backupBlockSize + 1, 5<<19 + 17} {
		payload := randomBytes(int64(size), size)
		var framed bytes.Buffer
		bw := newBackupWriter(&framed)
		require.NoError(t, bw.begin())
		rng := rand.New(rand.NewSource(1))
		for rest := payload; len(rest) > 0; {
			n := 1 + rng.Intn(300_000)
			if n > len(rest) {
				n = len(rest)
			}
			written, err := bw.Write(rest[:n])
			require.NoError(t, err)
			require.Equal(t, n, written)
			rest = rest[n:]
		}
		require.NoError(t, bw.end())
		assert.Equal(t, int64(framed.Len()), bw.written)
		blocks := (size + backupBlockSize - 1) / backupBlockSize
		assert.Equal(t, len(backupMagic)+size+blocks*backupFrameBytes+backupEndBytes, framed.Len())

		// Bytes after the end marker are not the backup's to read.
		src := bytes.NewReader(append(framed.Bytes(), "what follows"...))
		br := newBackupReader(src)
		require.NoError(t, br.begin())
		got, err := io.ReadAll(br)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(payload, got), "%d bytes", size)
		assert.True(t, br.done)
		assert.Equal(t, int64(framed.Len()), br.read)
		assert.Equal(t, len("what follows"), src.Len())
	}
}

// TestBackupFrameCatchesEveryCutAndEveryFlippedBit reads a small backup of
// three blocks cut at every length and with every single bit flipped.
func TestBackupFrameCatchesEveryCutAndEveryFlippedBit(t *testing.T) {
	t.Parallel()
	payload := randomBytes(7, 300)
	var framed bytes.Buffer
	bw := newBackupWriter(&framed)
	require.NoError(t, bw.begin())
	for _, part := range [][]byte{payload[:128], payload[128:250], payload[250:]} {
		_, err := bw.Write(part)
		require.NoError(t, err)
		require.NoError(t, bw.flush())
	}
	require.NoError(t, bw.end())
	good := framed.Bytes()

	read := func(b []byte) ([]byte, error) {
		br := newBackupReader(bytes.NewReader(b))
		if err := br.begin(); err != nil {
			return nil, err
		}
		return io.ReadAll(br)
	}
	got, err := read(good)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	for cut := 0; cut < len(good); cut++ {
		_, err := read(good[:cut])
		require.ErrorIs(t, err, ErrInvalidBackup, "cut to %d bytes", cut)
	}
	damaged := make([]byte, len(good))
	for i := range good {
		for bit := 0; bit < 8; bit++ {
			copy(damaged, good)
			damaged[i] ^= 1 << bit
			got, err := read(damaged)
			require.ErrorIs(t, err, ErrInvalidBackup, "bit %d of byte %d", bit, i)
			// What was handed out before the damage is from the backup.
			require.True(t, bytes.HasPrefix(payload, got), "bit %d of byte %d", bit, i)
		}
	}
}

// liveKeys counts the keys a reader of store sees, and those of them with
// no expiry, as a backup's check counts them in a loaded store.
func liveKeys(t testing.TB, store *Store) (keys, durable int64) {
	t.Helper()
	require.NoError(t, store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			keys++
			if it.Item().ExpiresAt() == 0 {
				durable++
			}
		}
		return nil
	}))
	return keys, durable
}

// gatedWriter runs a function on its first two writes: the first is the
// frame's header, written before the snapshot is taken, the second the
// first block, written after.
type gatedWriter struct {
	bytes.Buffer
	writes int
	before func()
	after  func()
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	w.writes++
	switch w.writes {
	case 1:
		w.before()
	case 2:
		w.after()
	}
	return w.Buffer.Write(p)
}

// TestBackupCountedMatchesTheLoadedStore adds keys and removes others
// while a backup runs, on both sides of its snapshot and all along it, and
// checks that the counts are those of the store loaded from the backup and
// not those of the source before or after.
func TestBackupCountedMatchesTheLoadedStore(t *testing.T) {
	t.Parallel()
	source := testOpen(t)
	require.NoError(t, source.Update(func(tx *Tx) error {
		for i := 0; i < 3000; i++ {
			if err := tx.Put(fmt.Sprintf("durable:%05d", i), randomBytes(int64(i), 64)); err != nil {
				return err
			}
		}
		for i := 0; i < 200; i++ {
			if err := tx.PutWithTTL(fmt.Sprintf("ttl:%05d", i), []byte("t"), time.Hour); err != nil {
				return err
			}
		}
		for i := 0; i < 100; i++ {
			if err := tx.Put(fmt.Sprintf("gone:%05d", i), []byte("g")); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, source.Update(func(tx *Tx) error {
		for i := 0; i < 100; i++ {
			if err := tx.Delete(fmt.Sprintf("gone:%05d", i)); err != nil {
				return err
			}
		}
		return nil
	}))
	// Keys already expired: Badger still holds them, a reader does not.
	require.NoError(t, source.DB.Update(func(txn *badger.Txn) error {
		for i := 0; i < 50; i++ {
			e := badger.NewEntry([]byte(fmt.Sprintf("expired:%05d", i)), []byte("e"))
			e.ExpiresAt = uint64(time.Now().Add(-time.Hour).Unix())
			if err := txn.SetEntry(e); err != nil {
				return err
			}
		}
		return nil
	}))
	keys, durable := liveKeys(t, source)
	require.Equal(t, int64(3200), keys)
	require.Equal(t, int64(3000), durable)

	added, removed := 0, 0
	// churn runs inside the backup's writes, off the test's goroutine.
	churn := func(adds, removes int) {
		assert.NoError(t, source.Update(func(tx *Tx) error {
			for i := 0; i < adds; i++ {
				if err := tx.Put(fmt.Sprintf("added:%05d", added), []byte("a")); err != nil {
					return err
				}
				added++
			}
			for i := 0; i < removes; i++ {
				if err := tx.Delete(fmt.Sprintf("durable:%05d", removed)); err != nil {
					return err
				}
				removed++
			}
			return nil
		}))
	}

	// A writer that runs all along the backup, in both directions.
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := fmt.Sprintf("along:%05d", i%500)
			err := source.Update(func(tx *Tx) error {
				if i%3 == 2 {
					return tx.Delete(key)
				}
				return tx.Put(key, []byte("l"))
			})
			if !assert.NoError(t, err) {
				return
			}
		}
	}()

	var w gatedWriter
	w.before = func() { churn(40, 10) }
	w.after = func() { churn(70, 300) }
	counts, err := source.BackupCounted(&w)
	close(stop)
	<-done
	require.NoError(t, err)
	require.GreaterOrEqual(t, w.writes, 2, "the backup wrote its header and a block")

	restored, _ := restore(t, w.Bytes())
	keys, durable = liveKeys(t, restored)
	assert.Equal(t, keys, counts.Keys, "live keys")
	assert.Equal(t, durable, counts.Durable, "keys with no expiry")
	assert.Equal(t, int64(200), counts.Keys-counts.Durable, "the keys with a TTL")

	// The writes before the snapshot are in it and those after are not.
	assert.Equal(t, int64(3000+40-10), counts.Durable-countPrefix(t, restored, "along:"))
	_, now := liveKeys(t, source)
	assert.NotEqual(t, now, counts.Durable, "the source moved on after the snapshot")

	// Bytes is the frame's own count of stream bytes, in its end marker.
	raw := w.Bytes()
	assert.Equal(t, int64(binary.BigEndian.Uint64(raw[len(raw)-12:len(raw)-4])), counts.Bytes)

	// Backup writes the same backup, without the counts.
	var plain bytes.Buffer
	require.NoError(t, restored.Backup(&plain))
	again, err := restored.BackupCounted(io.Discard)
	require.NoError(t, err)
	assert.Equal(t, counts.Keys, again.Keys)
	assert.Equal(t, counts.Durable, again.Durable)
	assert.Equal(t, int64(binary.BigEndian.Uint64(plain.Bytes()[plain.Len()-12:plain.Len()-4])), again.Bytes)
}

func countPrefix(t testing.TB, store *Store, prefix string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, store.View(func(tx *Tx) error {
		return tx.Scan(ScanOptions{Prefix: prefix, KeysOnly: true}, func(string, []byte) error {
			n++
			return nil
		})
	}))
	return n
}

func TestBackupCountsAreZeroOnAFailure(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	putUsers(t, store)
	counts, err := store.BackupCounted(&failingWriter{room: 10, err: errors.New("full")})
	require.Error(t, err)
	assert.Zero(t, counts)

	require.NoError(t, store.Close())
	counts, err = store.BackupCounted(io.Discard)
	assert.ErrorIs(t, err, badger.ErrDBClosed)
	assert.Zero(t, counts)
}

// TestFullBackupHoldsTheNewestVersionOnly writes values, overwrites or
// deletes them, and finds the first values nowhere in the backup's bytes,
// while Badger still holds them: in the memory tables, and in the tables
// after a reopen; beside their keys, and in the value log.
func TestFullBackupHoldsTheNewestVersionOnly(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name      string
		threshold int64
		size      int
	}{
		{name: "beside the keys", size: 64},
		{name: "in the value log", threshold: 1024, size: 4096},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			options := &Options{Location: dir, Logger: quietLogger{}, ValueThreshold: c.threshold}
			store, err := NewStore(options)
			require.NoError(t, err)

			old := map[string][]byte{}
			newest := map[string][]byte{}
			put := func(key string, seed int64) []byte {
				v := randomBytes(seed, c.size)
				require.NoError(t, store.Update(func(tx *Tx) error { return tx.Put(key, v) }))
				return v
			}
			for i := 0; i < 20; i++ {
				key := fmt.Sprintf("seed:%02d", i)
				old[key] = put(key, int64(1000+i))
				newest[key] = put(key, int64(2000+i))
			}
			old["deleted"] = put("deleted", 3000)
			require.NoError(t, store.DeleteOneByKey("deleted"))
			old["expired"] = randomBytes(3001, c.size)
			require.NoError(t, store.DB.Update(func(txn *badger.Txn) error {
				e := badger.NewEntry([]byte("expired"), old["expired"])
				e.ExpiresAt = uint64(time.Now().Add(-time.Hour).Unix())
				return txn.SetEntry(e)
			}))
			old["discard"] = put("discard", 3002)
			require.NoError(t, store.DB.Update(func(txn *badger.Txn) error {
				return txn.SetEntry(badger.NewEntry([]byte("discard"), randomBytes(3003, c.size)).WithDiscard())
			}))
			newest["discard"] = put("discard", 3004)

			check := func(when string) {
				versions := map[string]int{}
				for _, e := range badgerEntries(t, store, true) {
					versions[e.Key]++
				}
				require.Equal(t, 2, versions["seed:00"], "Badger still holds the first value %s", when)

				var buf bytes.Buffer
				counts, err := store.BackupCounted(&buf)
				require.NoError(t, err)
				backup := buf.Bytes()
				assert.Equal(t, int64(len(newest)), counts.Keys, when)
				assert.Equal(t, backup, backupBytes(t, store), "Backup writes what BackupCounted writes %s", when)
				for key, v := range old {
					assert.False(t, bytes.Contains(backup, v), "an earlier value of %q is in the backup %s", key, when)
				}
				for key, v := range newest {
					assert.True(t, bytes.Contains(backup, v), "the value of %q is in the backup %s", key, when)
				}

				restored, _ := restore(t, backup)
				requireSameStore(t, store, restored)
			}
			check("in the memory tables")
			require.NoError(t, store.Close())
			store, err = NewStore(options)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.NotEmpty(t, store.DB.Tables())
			check("in the tables")
		})
	}
}
