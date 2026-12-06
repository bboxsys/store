package store

import (
	"errors"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// Sequence hands out increasing integers that survive a restart, such as
// the numbers of a change log. It wraps Badger's sequence: numbers are
// leased from the store in blocks of bandwidth, so Next is a memory
// operation most of the time. Numbers start at 1 and only increase; a
// process that stops without Release, or that crashes, leaves the rest of
// its lease unused, so there can be gaps but never a repeat.
//
// A number is taken outside any transaction: a transaction that takes one
// and then fails leaves a gap. Consumers that need a gapless order must not
// rely on it.
//
// The lease is stored at the sequence's key as 8 binary bytes. Keep that
// key out of any prefix that is read as JSON (Get, GetStream and the like
// would fail on it); a prefix of its own, such as "{accountID}:seq:{name}",
// does that.
type Sequence struct {
	key   string
	store *Store
	mu    sync.Mutex
	seq   *badger.Sequence
}

// errSequenceReleased is returned by Next after Release or Close.
var errSequenceReleased = errors.New("store: sequence released")

// Sequence opens the sequence stored at key. bandwidth is how many numbers
// are leased at a time; 100 to 1000 suits a change log. Close releases
// every sequence still open.
func (store *Store) Sequence(key string, bandwidth uint64) (*Sequence, error) {
	seq, err := store.DB.GetSequence([]byte(key), bandwidth)
	if err != nil {
		return nil, err
	}
	s := &Sequence{key: key, store: store, seq: seq}
	store.seqMu.Lock()
	if store.sequences == nil {
		store.sequences = make(map[*Sequence]struct{})
	}
	store.sequences[s] = struct{}{}
	store.seqMu.Unlock()
	return s, nil
}

// Next returns the next number, starting at 1.
func (s *Sequence) Next() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seq == nil {
		return 0, errSequenceReleased
	}
	n, err := s.seq.Next()
	if err != nil {
		return 0, err
	}
	// Badger's sequences start at 0; 0 is kept free to mean "none" for
	// consumers that record the last number they applied.
	return n + 1, nil
}

// Release returns the unused part of the lease to the store, so the next
// Sequence on the same key continues without a gap. Next fails after it.
func (s *Sequence) Release() error {
	s.store.seqMu.Lock()
	delete(s.store.sequences, s)
	s.store.seqMu.Unlock()
	return s.release()
}

func (s *Sequence) release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seq == nil {
		return nil
	}
	err := s.seq.Release()
	s.seq = nil
	return err
}

// releaseSequences releases every open sequence; Close calls it before
// closing the database.
func (store *Store) releaseSequences() error {
	store.seqMu.Lock()
	open := store.sequences
	store.sequences = nil
	store.seqMu.Unlock()
	var errs []error
	for s := range open {
		if err := s.release(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
