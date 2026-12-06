package store

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSequenceStartsAtOneAndIncreases(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	seq, err := store.Sequence("acct:seq:changes", 10)
	require.NoError(t, err)
	for want := uint64(1); want <= 25; want++ {
		n, err := seq.Next()
		require.NoError(t, err)
		assert.Equal(t, want, n)
	}
	require.NoError(t, seq.Release())
	_, err = seq.Next()
	assert.ErrorIs(t, err, errSequenceReleased)
	require.NoError(t, seq.Release(), "a second release is harmless")
}

func TestSequenceSurvivesReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	open := func() *Store {
		s, err := NewStore(&Options{Location: dir, Logger: quietLogger{}})
		require.NoError(t, err)
		return s
	}

	// Released: the next process continues without a gap.
	store := open()
	seq, err := store.Sequence("seq:a", 100)
	require.NoError(t, err)
	for i := 0; i < 7; i++ {
		_, err := seq.Next()
		require.NoError(t, err)
	}
	require.NoError(t, seq.Release())

	// Left open: Close releases it, so there is no gap either.
	seqB, err := store.Sequence("seq:b", 100)
	require.NoError(t, err)
	_, err = seqB.Next()
	require.NoError(t, err)
	require.NoError(t, store.Close())

	store = open()
	defer store.Close()
	seq, err = store.Sequence("seq:a", 100)
	require.NoError(t, err)
	n, err := seq.Next()
	require.NoError(t, err)
	assert.Equal(t, uint64(8), n)

	seqB, err = store.Sequence("seq:b", 100)
	require.NoError(t, err)
	n, err = seqB.Next()
	require.NoError(t, err)
	assert.Equal(t, uint64(2), n)
}

func TestSequenceAfterCrashSkipsButNeverRepeats(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewStore(&Options{Location: dir, Logger: quietLogger{}})
	require.NoError(t, err)
	seq, err := store.Sequence("seq:c", 10)
	require.NoError(t, err)
	last := uint64(0)
	for i := 0; i < 3; i++ {
		last, err = seq.Next()
		require.NoError(t, err)
	}
	// Close the database without releasing, as a crash would leave it.
	store.seqMu.Lock()
	store.sequences = nil
	store.seqMu.Unlock()
	require.NoError(t, store.DB.Close())

	store, err = NewStore(&Options{Location: dir, Logger: quietLogger{}})
	require.NoError(t, err)
	defer store.Close()
	seq, err = store.Sequence("seq:c", 10)
	require.NoError(t, err)
	n, err := seq.Next()
	require.NoError(t, err)
	assert.Greater(t, n, last)
}

func TestSequenceConcurrentNext(t *testing.T) {
	t.Parallel()
	store := testOpen(t)
	seq, err := store.Sequence("seq:d", 16)
	require.NoError(t, err)
	var mu sync.Mutex
	seen := map[uint64]bool{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				n, err := seq.Next()
				if !assert.NoError(t, err) {
					return
				}
				mu.Lock()
				assert.False(t, seen[n], "number %d handed out twice", n)
				seen[n] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	assert.Len(t, seen, 800)
}
