package store

import (
	"hash/maphash"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// memWrites follows the entries the store has written that Badger may
// still hold in its memory tables, so that CollectMetrics can count them
// without reading a key. Badger writes commits to its memory tables in the
// order of their versions and writes the memory tables to level 0 in the
// same order, so a write whose version is above every table's MaxVersion
// is still in a memory table, and one at or below it is in a table.
//
// Each mark holds the entries of one or more commits and the highest
// version among them. A commit's version is taken as its read version plus
// one, the lowest it can be; a commit that waited behind others is counted
// as written to a table a little early, until the table that holds it
// appears.
type memWrites struct {
	mu    sync.Mutex
	marks []memMark // in the order written, versions ascending
}

type memMark struct {
	version uint64
	entries int64
}

const (
	// memMarkEntries is how many entries a mark gathers before a new one
	// starts: the most a mark can count after Badger has written part of
	// it to a table.
	memMarkEntries = 256
	// memMarksMax bounds the marks held. When they are all still in memory
	// tables, the oldest two become one.
	memMarksMax = 4096
)

// note records n entries committed at version or above.
func (m *memWrites) note(store *Store, version uint64, n int64) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if k := len(m.marks); k > 0 {
		last := &m.marks[k-1]
		if last.entries < memMarkEntries || version <= last.version {
			last.entries += n
			last.version = max(last.version, version)
			return
		}
	}
	if len(m.marks) >= memMarksMax {
		m.dropFlushed(flushedVersion(store.DB.Tables()))
	}
	if len(m.marks) >= memMarksMax {
		m.marks[1].entries += m.marks[0].entries
		m.marks = append(m.marks[:0], m.marks[1:]...)
	}
	m.marks = append(m.marks, memMark{version: version, entries: n})
}

// pending drops the marks Badger has written to a table, by the highest
// version among the tables, and the marks above the highest version Badger
// holds anywhere, and returns the entries of the others.
//
// A write is in a memory table once its commit returns, so a mark's version
// is at most Badger's highest version from then on, until a drop
// (DB.DropPrefix, DB.DropAll) empties the memory tables. A drop that leaves
// no table above a mark's version and is not followed by another write
// leaves the store's highest version below it: the mark is gone. live is
// read under the lock, after every mark noted so far, so that a commit noted
// meanwhile is not taken for dropped.
func (m *memWrites) pending(flushed uint64, live func() uint64) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropFlushed(flushed)
	if len(m.marks) > 0 {
		top := live()
		k := len(m.marks)
		for k > 0 && m.marks[k-1].version > top {
			k--
		}
		m.marks = m.marks[:k]
	}
	var n int64
	for _, mark := range m.marks {
		n += mark.entries
	}
	return n
}

func (m *memWrites) dropFlushed(flushed uint64) {
	i := 0
	for i < len(m.marks) && m.marks[i].version <= flushed {
		i++
	}
	if i > 0 {
		m.marks = append(m.marks[:0], m.marks[i:]...)
	}
}

// flushedVersion is the highest version Badger has written to a table.
func flushedVersion(tables []badger.TableInfo) uint64 {
	var v uint64
	for _, t := range tables {
		v = max(v, t.MaxVersion)
	}
	return v
}

// replayMarks is how many marks noteReplayed spreads the replayed entries
// over, by version: a mark counts until Badger has written all of it to a
// table, so the more marks, the less is counted twice while Badger writes
// the replayed memory tables one after another.
const replayMarks = 1024

// noteReplayed notes the entries Badger replayed into memory tables at the
// open, from the logs a process left when it ended without Close: they are
// above every table's MaxVersion, and Badger writes them to tables soon
// after the open. It reads keys only, of the memory tables and of the
// tables whose MaxVersion is the highest, and only when Badger holds a
// version above every table's: after a Close, Badger has written its memory
// tables and nothing is read.
func (store *Store) noteReplayed() {
	flushed := flushedVersion(store.DB.Tables())
	top := store.DB.MaxVersion()
	if top <= flushed {
		return
	}
	width := (top - flushed + replayMarks - 1) / replayMarks
	counts := make([]int64, (top-flushed+width-1)/width)
	txn := store.DB.NewTransaction(false)
	defer txn.Discard()
	it := txn.NewIterator(badger.IteratorOptions{AllVersions: true, SinceTs: flushed})
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		if v := it.Item().Version(); v > flushed && v <= top {
			counts[(v-flushed-1)/width]++
		}
	}
	store.mem.mu.Lock()
	defer store.mem.mu.Unlock()
	for i, n := range counts {
		if n > 0 {
			store.mem.marks = append(store.mem.marks, memMark{
				version: min(flushed+uint64(i+1)*width, top),
				entries: n,
			})
		}
	}
}

// keySet counts the distinct keys one transaction writes: Badger commits
// only the last write of a key written twice. It holds a hash of each key,
// not the key: two keys of one transaction that share a hash count once, an
// error far below the estimate's.
type keySet struct {
	first  uint64 // the first key's hash, before the map is needed
	n      int64
	hashes map[uint64]struct{}
}

var keySeed = maphash.MakeSeed()

func (s *keySet) addString(key string) { s.add(maphash.String(keySeed, key)) }

func (s *keySet) addBytes(key []byte) { s.add(maphash.Bytes(keySeed, key)) }

func (s *keySet) add(h uint64) {
	switch {
	case s.n == 0:
		s.first, s.n = h, 1
	case s.n == 1 && s.hashes == nil:
		if h == s.first {
			return
		}
		s.hashes = map[uint64]struct{}{s.first: {}, h: {}}
		s.n = 2
	default:
		if _, ok := s.hashes[h]; !ok {
			s.hashes[h] = struct{}{}
			s.n++
		}
	}
}

func (s *keySet) len() int64 { return s.n }

// update runs fn in DB.Update and notes the entries fn says it wrote once
// the commit succeeds.
func (store *Store) update(fn func(txn *badger.Txn) (int64, error)) error {
	var readTs uint64
	var n int64
	err := store.DB.Update(func(txn *badger.Txn) error {
		readTs = txn.ReadTs()
		var err error
		n, err = fn(txn)
		return err
	})
	if err == nil {
		store.mem.note(store, readTs+1, n)
	}
	return err
}

// updateOne is update for a function that writes one entry.
func (store *Store) updateOne(fn func(txn *badger.Txn) error) error {
	return store.update(func(txn *badger.Txn) (int64, error) {
		return 1, fn(txn)
	})
}

// commit commits txn, which wrote n entries, and notes them.
func (store *Store) commit(txn *badger.Txn, n int64) error {
	readTs := txn.ReadTs()
	if err := txn.Commit(); err != nil {
		return err
	}
	store.mem.note(store, readTs+1, n)
	return nil
}

// noteBatch notes the n entries of a write batch once it is flushed. A
// batch commits several transactions, so it takes the store's version
// after the flush: the batch counts until all of it is in tables.
func (store *Store) noteBatch(n int64) {
	if n <= 0 {
		return
	}
	txn := store.DB.NewTransaction(false)
	version := txn.ReadTs()
	txn.Discard()
	store.mem.note(store, version, n)
}
