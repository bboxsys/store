package store

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdateCommitsAllOrNothing(t *testing.T) {
	t.Parallel()
	store := testOpen(t)

	require.NoError(t, store.Update(func(tx *Tx) error {
		if err := tx.PutJSON("doc:1", map[string]string{"title": "one"}); err != nil {
			return err
		}
		if err := tx.Put("vec:1", []byte{0, 1, 2, 255}); err != nil {
			return err
		}
		return tx.Put("tag:go:1", nil)
	}))

	failure := errors.New("abandon")
	err := store.Update(func(tx *Tx) error {
		require.NoError(t, tx.Put("doc:2", []byte(`{"title":"two"}`)))
		require.NoError(t, tx.Delete("doc:1"))
		return failure
	})
	require.ErrorIs(t, err, failure)

	require.NoError(t, store.View(func(tx *Tx) error {
		var doc map[string]string
		require.NoError(t, tx.GetJSON("doc:1", &doc))
		assert.Equal(t, "one", doc["title"])

		v, err := tx.Get("vec:1")
		require.NoError(t, err)
		assert.Equal(t, []byte{0, 1, 2, 255}, v)

		ok, err := tx.Has("tag:go:1")
		require.NoError(t, err)
		assert.True(t, ok, "an empty value is still a key")

		_, err = tx.Get("doc:2")
		assert.ErrorIs(t, err, badger.ErrKeyNotFound)
		ok, err = tx.Has("doc:2")
		require.NoError(t, err)
		assert.False(t, ok)
		return nil
	}))

	// The existing single-key helpers see what a transaction wrote.
	var doc map[string]string
	require.NoError(t, store.GetOne("doc:1", &doc))
	assert.Equal(t, "one", doc["title"])
}

func TestUpdateReadsItsOwnWrites(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.Update(func(tx *Tx) error {
		require.NoError(t, tx.Put("k:a", []byte("1")))
		require.NoError(t, tx.Put("k:b", []byte("2")))
		v, err := tx.Get("k:a")
		require.NoError(t, err)
		assert.Equal(t, "1", string(v))

		require.NoError(t, tx.Delete("k:a"))
		_, err = tx.Get("k:a")
		assert.ErrorIs(t, err, badger.ErrKeyNotFound)

		var keys []string
		require.NoError(t, tx.Scan(ScanOptions{Prefix: "k:"}, func(key string, _ []byte) error {
			keys = append(keys, key)
			return nil
		}))
		assert.Equal(t, []string{"k:b"}, keys)
		return nil
	}))
}

func TestViewRejectsWrites(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	err := store.View(func(tx *Tx) error {
		return tx.Put("k", []byte("v"))
	})
	assert.ErrorIs(t, err, badger.ErrReadOnlyTxn)
}

func TestViewIsASnapshot(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.PutOneRaw("k:1", "before"))

	inView := make(chan struct{})
	written := make(chan struct{})
	var got string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = store.View(func(tx *Tx) error {
			close(inView)
			<-written
			v, err := tx.Get("k:1")
			if err == nil {
				got = string(v)
			}
			return err
		})
	}()
	<-inView
	require.NoError(t, store.PutOneRaw("k:1", "after"))
	close(written)
	wg.Wait()
	assert.Equal(t, "before", got)
}

func TestUpdateConflict(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.PutOneRaw("counter", "0"))

	read := make(chan struct{})
	proceed := make(chan struct{})
	errc := make(chan error, 1)
	go func() {
		errc <- store.Update(func(tx *Tx) error {
			if _, err := tx.Get("counter"); err != nil {
				return err
			}
			close(read)
			<-proceed
			return tx.Put("counter", []byte("1"))
		})
	}()
	<-read
	require.NoError(t, store.Update(func(tx *Tx) error {
		return tx.Put("counter", []byte("2"))
	}))
	close(proceed)
	assert.ErrorIs(t, <-errc, badger.ErrConflict)

	v, err := store.GetOneRaw("counter")
	require.NoError(t, err)
	assert.Equal(t, "2", v)
}

func TestPutWithTTL(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for an expiry")
	}
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.Update(func(tx *Tx) error {
		return tx.PutWithTTL("lease:1", []byte("x"), time.Second)
	}))
	ok, err := hasKey(store, "lease:1")
	require.NoError(t, err)
	assert.True(t, ok)
	time.Sleep(1100 * time.Millisecond)
	ok, err = hasKey(store, "lease:1")
	require.NoError(t, err)
	assert.False(t, ok)
}

func hasKey(store *Store, key string) (ok bool, err error) {
	err = store.View(func(tx *Tx) error {
		ok, err = tx.Has(key)
		return err
	})
	return ok, err
}

func scanKeys(t *testing.T, store *Store, opts ScanOptions) []string {
	t.Helper()
	keys := []string{}
	require.NoError(t, store.View(func(tx *Tx) error {
		return tx.Scan(opts, func(key string, _ []byte) error {
			keys = append(keys, key)
			return nil
		})
	}))
	return keys
}

func TestScanRangesAndReverse(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.Update(func(tx *Tx) error {
		for _, k := range []string{"a:0", "t:1", "t:2", "t:3", "t:4", "t:5", "u:0"} {
			if err := tx.Put(k, []byte(`"`+k+`"`)); err != nil {
				return err
			}
		}
		return nil
	}))

	assert.Equal(t, []string{"t:1", "t:2", "t:3", "t:4", "t:5"}, scanKeys(t, store, ScanOptions{Prefix: "t:"}))
	assert.Equal(t, []string{"t:5", "t:4", "t:3", "t:2", "t:1"}, scanKeys(t, store, ScanOptions{Prefix: "t:", Reverse: true}))
	assert.Equal(t, []string{"t:2", "t:3"}, scanKeys(t, store, ScanOptions{Prefix: "t:", Start: "t:2", End: "t:4"}))
	assert.Equal(t, []string{"t:3", "t:2"}, scanKeys(t, store, ScanOptions{Prefix: "t:", Start: "t:2", End: "t:4", Reverse: true}))
	assert.Equal(t, []string{"t:5", "t:4"}, scanKeys(t, store, ScanOptions{Prefix: "t:", Reverse: true, Limit: 2}))
	assert.Equal(t, []string{"t:4", "t:5"}, scanKeys(t, store, ScanOptions{Prefix: "t:", Start: "t:4"}))
	assert.Equal(t, []string{"t:3", "t:2", "t:1"}, scanKeys(t, store, ScanOptions{Prefix: "t:", End: "t:4", Reverse: true}))
	assert.Equal(t, []string{}, scanKeys(t, store, ScanOptions{Prefix: "t:", Start: "t:4", End: "t:4"}))
	assert.Equal(t, []string{"a:0", "t:1", "t:2", "t:3", "t:4", "t:5", "u:0"}, scanKeys(t, store, ScanOptions{}))
	assert.Equal(t, []string{"u:0", "t:5", "t:4", "t:3", "t:2", "t:1", "a:0"}, scanKeys(t, store, ScanOptions{Reverse: true}))
	// The key just past the prefix ("u") is not part of a reverse scan of "t".
	require.NoError(t, store.PutOneRaw("u", "x"))
	assert.Equal(t, []string{"t:5", "t:4", "t:3", "t:2", "t:1"}, scanKeys(t, store, ScanOptions{Prefix: "t", Reverse: true}))
}

func TestScanValuesAndStop(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.Update(func(tx *Tx) error {
		for i := 0; i < 5; i++ {
			if err := tx.PutJSON(fmt.Sprintf("n:%02d", i), map[string]int{"n": i}); err != nil {
				return err
			}
		}
		return nil
	}))

	var values []string
	var keysOnly []bool
	require.NoError(t, store.View(func(tx *Tx) error {
		if err := tx.Scan(ScanOptions{Prefix: "n:"}, func(_ string, v []byte) error {
			values = append(values, string(v))
			if len(values) == 3 {
				return ErrStop
			}
			return nil
		}); err != nil {
			return err
		}
		return tx.Scan(ScanOptions{Prefix: "n:", KeysOnly: true}, func(_ string, v []byte) error {
			keysOnly = append(keysOnly, v == nil)
			return nil
		})
	}))
	assert.Equal(t, []string{`{"n":0}`, `{"n":1}`, `{"n":2}`}, values)
	assert.Equal(t, []bool{true, true, true, true, true}, keysOnly)

	boom := errors.New("boom")
	err := store.View(func(tx *Tx) error {
		return tx.Scan(ScanOptions{Prefix: "n:"}, func(string, []byte) error { return boom })
	})
	assert.ErrorIs(t, err, boom)
}

// TestScanMatchesModel compares Scan with a sorted slice for random keys,
// including bytes 0x00 and 0xff, and random prefixes, bounds, directions
// and limits.
func TestScanMatchesModel(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	rng := rand.New(rand.NewSource(1))
	alphabet := []byte{0x00, 'a', 'b', ':', 0xfe, 0xff}
	randKey := func(maxLen int) string {
		n := 1 + rng.Intn(maxLen)
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(b)
	}

	set := map[string]bool{}
	require.NoError(t, store.Update(func(tx *Tx) error {
		for len(set) < 400 {
			k := randKey(5)
			if strings.HasPrefix(k, "!badger!") {
				continue
			}
			set[k] = true
			if err := tx.Put(k, []byte(k)); err != nil {
				return err
			}
		}
		return nil
	}))
	model := make([]string, 0, len(set))
	for k := range set {
		model = append(model, k)
	}
	sort.Strings(model)

	for i := 0; i < 2000; i++ {
		opts := ScanOptions{Reverse: rng.Intn(2) == 0, Limit: rng.Intn(4) * rng.Intn(20)}
		if rng.Intn(4) > 0 {
			opts.Prefix = randKey(2)
		}
		if rng.Intn(2) == 0 {
			opts.Start = randKey(4)
		}
		if rng.Intn(2) == 0 {
			opts.End = randKey(4)
		}

		want := []string{}
		for _, k := range model {
			if !strings.HasPrefix(k, opts.Prefix) || k < opts.Start || (opts.End != "" && k >= opts.End) {
				continue
			}
			want = append(want, k)
		}
		if opts.Reverse {
			for l, r := 0, len(want)-1; l < r; l, r = l+1, r-1 {
				want[l], want[r] = want[r], want[l]
			}
		}
		if opts.Limit > 0 && len(want) > opts.Limit {
			want = want[:opts.Limit]
		}

		got := []string{}
		require.NoError(t, store.View(func(tx *Tx) error {
			return tx.Scan(opts, func(key string, v []byte) error {
				if !bytes.Equal([]byte(key), v) {
					return fmt.Errorf("value of %q is %q", key, v)
				}
				got = append(got, key)
				return nil
			})
		}))
		require.Equal(t, want, got, "options %+q", opts)
	}
}

func TestTxCountsOperations(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	require.NoError(t, store.Update(func(tx *Tx) error {
		require.NoError(t, tx.Put("a", []byte("1")))
		require.NoError(t, tx.PutJSON("b", 2))
		_, _ = tx.Get("a")
		return tx.Delete("a")
	}))
	assert.Equal(t, int64(2), store.putOps.Load())
	assert.Equal(t, int64(1), store.getOps.Load())
	assert.Equal(t, int64(1), store.deleteOps.Load())
}

// TestUpdateFitsLargestDocument checks the plan's largest document, 2 MiB of
// text in about 1,700 chunks with a few index keys each, against Badger's
// transaction size limit at the store's default options.
func TestUpdateFitsLargestDocument(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	chunk := []byte(strings.Repeat("x", 2*1024*1024/1700))
	err := store.Update(func(tx *Tx) error {
		if err := tx.PutJSON("acct:kg_doc:d1", map[string]string{"title": "large"}); err != nil {
			return err
		}
		for i := 0; i < 1700; i++ {
			seq := fmt.Sprintf("%06d", i)
			if err := tx.Put("acct:kg_chunk:d1:"+seq, chunk); err != nil {
				return err
			}
			if err := tx.Put("acct:kg_unembedded:m1:d1:"+seq, nil); err != nil {
				return err
			}
			for e := 0; e < 3; e++ {
				if err := tx.Put(fmt.Sprintf("acct:kg_mentionby:d1:%s:e%d", seq, e), nil); err != nil {
					return err
				}
			}
		}
		return nil
	})
	require.NoError(t, err)
	n := 0
	require.NoError(t, store.View(func(tx *Tx) error {
		return tx.Scan(ScanOptions{Prefix: "acct:kg_chunk:d1:", KeysOnly: true}, func(string, []byte) error {
			n++
			return nil
		})
	}))
	assert.Equal(t, 1700, n)
}

func TestEntrySize(t *testing.T) {
	t.Parallel()
	byDefault := testOpen(t)
	low, err := NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, ValueThreshold: 1024})
	require.NoError(t, err)
	t.Cleanup(func() { _ = low.Close() })

	key := "acct:kg_vec:m1:d1:000001" // 24 bytes
	assert.Equal(t, int64(24+12), byDefault.EntrySize(key, 0), "a delete is its key and Badger's overhead")
	assert.Equal(t, int64(24+4096+12), byDefault.EntrySize(key, 4096), "under the threshold the value counts")
	assert.Equal(t, int64(24+1023+12), low.EntrySize(key, 1023))
	assert.Equal(t, int64(24+24), low.EntrySize(key, 1024), "at the threshold a value counts as a pointer")
	assert.Equal(t, int64(24+24), low.EntrySize(key, 4096))
	assert.True(t, errors.Is(ErrTxnTooBig, badger.ErrTxnTooBig))
}

// TestTxFits fills transactions until Fits says no, and checks that the
// next write is exactly the one Badger refuses, for each limit and kind of
// write.
func TestTxFits(t *testing.T) {
	t.Parallel()
	byDefault := testOpen(t)
	low, err := NewStore(&Options{Location: t.TempDir(), Logger: quietLogger{}, ValueThreshold: 1024})
	require.NoError(t, err)
	t.Cleanup(func() { _ = low.Close() })

	cases := []struct {
		name  string
		store *Store
		value []byte
		write func(tx *Tx, key string, value []byte) error
	}{
		{"puts of 1000 bytes reach the byte limit", byDefault, bytes.Repeat([]byte("x"), 1000), (*Tx).Put},
		{"puts of 4 KiB under a low threshold count as pointers", low, bytes.Repeat([]byte("x"), 4096), (*Tx).Put},
		{"empty puts reach the entry limit", byDefault, nil, (*Tx).Put},
		{"puts with a TTL", byDefault, bytes.Repeat([]byte("x"), 300), func(tx *Tx, key string, value []byte) error {
			return tx.PutWithTTL(key, value, time.Hour)
		}},
		{"deletes", byDefault, nil, func(tx *Tx, key string, _ []byte) error {
			return tx.Delete(key)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stored := 0
			err := c.store.Update(func(tx *Tx) error {
				assert.True(t, tx.Fits(0, 0))
				for i := 0; ; i++ {
					key := fmt.Sprintf("fits:%s:%07d", c.name[:4], i)
					if !tx.Fits(1, c.store.EntrySize(key, len(c.value))) {
						err := c.write(tx, key, c.value)
						assert.ErrorIs(t, err, ErrTxnTooBig, "the write Fits refused is the one Badger refuses")
						return nil
					}
					if err := c.write(tx, key, c.value); err != nil {
						return fmt.Errorf("write %d, which Fits allowed: %w", i, err)
					}
					stored++
				}
			})
			require.NoError(t, err)
			assert.Greater(t, stored, 1000)
		})
	}

	// Fits counts every write of the transaction, a key written twice
	// included, and many entries at once as their sum.
	require.NoError(t, byDefault.Update(func(tx *Tx) error {
		value := bytes.Repeat([]byte("y"), 100_000)
		size := byDefault.EntrySize("same", len(value))
		n := 0
		for tx.Fits(1, size) {
			if err := tx.Put("same", value); err != nil {
				return err
			}
			n++
		}
		assert.Equal(t, (byDefault.DB.MaxBatchSize()-txnMarkerBytes-1)/size, int64(n))
		assert.ErrorIs(t, tx.Put("same", value), ErrTxnTooBig)
		assert.False(t, tx.Fits(1, size))
		return nil
	}))
	require.NoError(t, byDefault.Update(func(tx *Tx) error {
		size := byDefault.EntrySize("k:0000", 100)
		limit := byDefault.DB.MaxBatchSize()
		assert.True(t, tx.Fits(int(limit/size)-1, (limit/size-1)*size))
		assert.False(t, tx.Fits(int(limit/size)+1, (limit/size+1)*size))
		return nil
	}))
}
