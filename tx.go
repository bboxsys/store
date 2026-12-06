package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// Tx is one Badger transaction seen through the store. A Tx from Update
// reads and writes; a Tx from View only reads. Values are raw bytes, so a
// transaction can hold JSON records and binary values (vectors, counters)
// side by side; PutJSON and GetJSON are the JSON shortcuts.
//
// A Tx is valid only inside the function given to Update or View, and only
// on that function's goroutine.
type Tx struct {
	txn   *badger.Txn
	store *Store
}

// ErrStop ends a Scan early without an error: a scan callback returns it
// and Scan returns nil.
var ErrStop = errors.New("store: stop scan")

// Update runs fn in a read-write transaction and commits it when fn returns
// nil. Every Put and Delete in fn becomes visible together or not at all.
// When fn returns an error, nothing is written and the error is returned.
//
// Commit fails with badger.ErrConflict when a key fn read was written by
// another transaction that committed first. Update does not retry: run it
// again if fn is safe to repeat. A transaction that grows past Badger's
// size limit fails with badger.ErrTxnTooBig on the Put or Delete that
// crossed it.
func (store *Store) Update(fn func(tx *Tx) error) error {
	return store.DB.Update(func(txn *badger.Txn) error {
		return fn(&Tx{txn: txn, store: store})
	})
}

// View runs fn in a read-only transaction: every read in fn sees the same
// snapshot of the store.
func (store *Store) View(fn func(tx *Tx) error) error {
	return store.DB.View(func(txn *badger.Txn) error {
		return fn(&Tx{txn: txn, store: store})
	})
}

// Get returns a copy of the value at key. A missing key returns
// badger.ErrKeyNotFound.
func (tx *Tx) Get(key string) ([]byte, error) {
	tx.store.getOps.Add(1)
	item, err := tx.txn.Get([]byte(key))
	if err != nil {
		return nil, err
	}
	return item.ValueCopy(nil)
}

// GetJSON unmarshals the JSON value at key into v. A missing key returns
// badger.ErrKeyNotFound.
func (tx *Tx) GetJSON(key string, v interface{}) error {
	tx.store.getOps.Add(1)
	item, err := tx.txn.Get([]byte(key))
	if err != nil {
		return err
	}
	return item.Value(func(val []byte) error {
		return json.Unmarshal(val, v)
	})
}

// Has reports whether key exists, without reading its value.
func (tx *Tx) Has(key string) (bool, error) {
	tx.store.getOps.Add(1)
	_, err := tx.txn.Get([]byte(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Put stores value at key verbatim. The transaction keeps a reference to
// value until it ends, so the caller must not change it afterwards.
func (tx *Tx) Put(key string, value []byte) error {
	tx.store.putOps.Add(1)
	return tx.txn.Set([]byte(key), value)
}

// PutWithTTL stores value at key with an expiry.
func (tx *Tx) PutWithTTL(key string, value []byte, ttl time.Duration) error {
	tx.store.putOps.Add(1)
	return tx.txn.SetEntry(badger.NewEntry([]byte(key), value).WithTTL(ttl))
}

// PutJSON stores the JSON encoding of v at key.
func (tx *Tx) PutJSON(key string, v interface{}) error {
	value, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return tx.Put(key, value)
}

// Delete removes key. Deleting a missing key is not an error.
func (tx *Tx) Delete(key string) error {
	tx.store.deleteOps.Add(1)
	return tx.txn.Delete([]byte(key))
}

// ScanOptions selects the keys a Scan visits.
//
// Prefix limits the scan to keys that start with it, taken verbatim (a
// caller who means one segment includes the trailing ':'). Start and End
// bound the scan to the half-open range [Start, End) of whole keys, not of
// the part after Prefix; either may be empty. Keys visit in ascending
// byte order, or descending with Reverse. KeysOnly skips reading values,
// which is much faster when values are large. Limit stops after that many
// keys; zero means no limit.
//
// To page through a range, start the next page at the last key seen with a
// zero byte appended (forward), or end it at the last key seen (reverse).
type ScanOptions struct {
	Prefix   string
	Start    string
	End      string
	Reverse  bool
	KeysOnly bool
	Limit    int
}

// Scan calls fn for each key the options select, in order. value is nil
// with KeysOnly; otherwise it is valid only until fn returns, so fn must
// copy it to keep it (json.Unmarshal into a struct does). fn returns
// ErrStop to end the scan early; any other error ends it and is returned.
//
// Scan may run in a read-write transaction, but fn must not Put or Delete
// keys the scan has yet to reach: collect them and write after Scan
// returns.
func (tx *Tx) Scan(opts ScanOptions, fn func(key string, value []byte) error) error {
	prefix := []byte(opts.Prefix)
	start := []byte(opts.Start)
	end := []byte(opts.End)
	if len(end) > 0 && bytes.Compare(start, end) >= 0 {
		return nil
	}

	iopts := badger.DefaultIteratorOptions
	iopts.PrefetchValues = !opts.KeysOnly
	iopts.Reverse = opts.Reverse

	// seek is where the iterator starts: the lowest admissible key going
	// forward, the highest going backward. Badger's reverse Seek lands on
	// the largest key at or below its argument, and a reverse iterator with
	// Options.Prefix set reports itself invalid on a key outside the prefix,
	// so going backward the prefix option stays unset and the key at the
	// bound itself is stepped over before the loop.
	var seek []byte
	if !opts.Reverse {
		seek = prefix
		if bytes.Compare(start, seek) > 0 {
			seek = start
		}
		iopts.Prefix = prefix
	} else {
		seek = prefixSuccessor(prefix)
		if len(end) > 0 && (seek == nil || bytes.Compare(end, seek) < 0) {
			seek = end
		}
	}

	it := tx.txn.NewIterator(iopts)
	defer it.Close()
	if seek == nil {
		it.Rewind()
	} else {
		it.Seek(seek)
		if opts.Reverse && it.Valid() && bytes.Compare(it.Item().Key(), seek) >= 0 {
			it.Next()
		}
	}

	visited := 0
	for ; it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		key := item.Key()
		if !opts.Reverse {
			if len(end) > 0 && bytes.Compare(key, end) >= 0 {
				return nil
			}
		} else if bytes.Compare(key, start) < 0 {
			return nil
		}
		var err error
		if opts.KeysOnly {
			err = fn(string(key), nil)
		} else {
			err = item.Value(func(val []byte) error {
				return fn(string(key), val)
			})
		}
		if errors.Is(err, ErrStop) {
			return nil
		}
		if err != nil {
			return err
		}
		visited++
		if opts.Limit > 0 && visited >= opts.Limit {
			return nil
		}
	}
	return nil
}

// prefixSuccessor returns the smallest key greater than every key that
// starts with prefix, or nil when there is none (an empty prefix, or one of
// 0xff bytes only).
func prefixSuccessor(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			succ := make([]byte, i+1)
			copy(succ, prefix[:i+1])
			succ[i]++
			return succ
		}
	}
	return nil
}
