package store

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// In the child process of TestCollectMetricsCountsKeysReplayedAfterAnUncleanEnd,
// uncleanEndDir is the directory it writes to before it ends without Close,
// and uncleanEndCase the case it writes.
const (
	uncleanEndDir  = "STORE_TEST_UNCLEAN_END_DIR"
	uncleanEndCase = "STORE_TEST_UNCLEAN_END_CASE"
)

type uncleanEnd struct {
	name    string
	options Options
	size    int
}

var uncleanEnds = []uncleanEnd{
	{name: "every key in memory tables", size: 1},
	{name: "tables and several memory tables", options: Options{ValueThreshold: 1024, MemTableSize: 1 << 20, NumMemtables: 4}, size: 500},
}

const uncleanEndKeys = 10000

// TestCollectMetricsCountsKeysReplayedAfterAnUncleanEnd ends a process that
// wrote through the Store without closing it, as a kill does, and opens its
// directory again: the keys Badger replays into memory tables count at once,
// before Badger has written them to a table, still count once it has, and
// count the same after a Close and another open.
func TestCollectMetricsCountsKeysReplayedAfterAnUncleanEnd(t *testing.T) {
	if dir := os.Getenv(uncleanEndDir); dir != "" {
		i, _ := strconv.Atoi(os.Getenv(uncleanEndCase))
		writeAndEnd(dir, uncleanEnds[i])
		return
	}
	t.Parallel()
	for i, c := range uncleanEnds {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCollectMetricsCountsKeysReplayedAfterAnUncleanEnd$")
			cmd.Env = append(os.Environ(), uncleanEndDir+"="+dir, uncleanEndCase+"="+strconv.Itoa(i))
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", out)

			options := c.options
			options.Location = dir
			options.Logger = quietLogger{}

			store, err := NewStore(&options)
			require.NoError(t, err)
			exact, _ := liveKeys(t, store)
			require.Equal(t, int64(uncleanEndKeys), exact)
			// Badger writes the replayed memory tables to tables as soon as
			// it opens, so it may have written them before NewStore looked
			// (under the race detector, it has): the count holds either way,
			// and TestNoteReplayedCountsTheMemoryTables counts them held.
			opened := store.CollectMetrics().NumKeys
			t.Logf("exact %d, estimate %d at the open, tables %d", exact, opened, len(store.DB.Tables()))
			assert.InEpsilon(t, exact, opened, 0.10, "at the open")

			// Badger writes the replayed memory tables to tables soon
			// after the open; their keys count once, in the tables.
			require.Eventually(t, func() bool {
				return flushedVersion(store.DB.Tables()) >= store.DB.MaxVersion()
			}, 10*time.Second, 10*time.Millisecond)
			flushed := store.CollectMetrics().NumKeys
			assert.InEpsilon(t, exact, flushed, 0.10, "once written to tables")

			// Writes after the open count as before.
			require.NoError(t, store.PutOneRaw("one", "more"))
			assert.Equal(t, flushed+1, store.CollectMetrics().NumKeys)

			require.NoError(t, store.Close())
			store, err = NewStore(&options)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.Equal(t, store.DB.MaxVersion(), flushedVersion(store.DB.Tables()), "Close wrote the memory tables: nothing to read at the open")
			reopened := store.CollectMetrics().NumKeys
			t.Logf("estimate %d once written to tables, %d after a Close and an open", flushed, reopened)
			assert.InEpsilon(t, flushed+1, reopened, 0.10, "after a Close and an open")
		})
	}
}

// writeAndEnd writes uncleanEndKeys keys through the Store in transactions
// of 250 and ends the process without closing it.
func writeAndEnd(dir string, c uncleanEnd) {
	fail := func(v ...any) {
		fmt.Fprintln(os.Stderr, v...)
		os.Exit(2)
	}
	options := c.options
	options.Location = dir
	options.Logger = quietLogger{}
	store, err := NewStore(&options)
	if err != nil {
		fail(err)
	}
	for i := 0; i < uncleanEndKeys; i += 250 {
		err := store.Update(func(tx *Tx) error {
			for j := i; j < i+250; j++ {
				if err := tx.Put(fmt.Sprintf("doc:%06d", j), randomBytes(int64(j), c.size)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			fail(err)
		}
	}
	if n := store.CollectMetrics().NumKeys; n < uncleanEndKeys*9/10 || n > uncleanEndKeys*11/10 {
		fail("estimate before the end:", n)
	}
	os.Exit(0)
}

// TestNoteReplayedCountsTheMemoryTables counts, as NewStore does after an
// unclean end, the entries in memory tables that the Store did not note:
// written through DB, with every key in memory tables, and with Badger
// writing tables as the writes go on.
func TestNoteReplayedCountsTheMemoryTables(t *testing.T) {
	t.Parallel()
	for _, c := range uncleanEnds {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			options := c.options
			options.Location = t.TempDir()
			options.Logger = quietLogger{}
			store, err := NewStore(&options)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			for i := 0; i < uncleanEndKeys; i += 250 {
				require.NoError(t, store.DB.Update(func(txn *badger.Txn) error {
					for j := i; j < i+250; j++ {
						if err := txn.Set([]byte(fmt.Sprintf("doc:%06d", j)), randomBytes(int64(j), c.size)); err != nil {
							return err
						}
					}
					return nil
				}))
			}
			flushed := flushedVersion(store.DB.Tables())
			require.Greater(t, store.DB.MaxVersion(), flushed, "keys in memory tables")
			inTables := store.CollectMetrics().NumKeys
			t.Logf("estimate %d without the memory tables, tables %d", inTables, len(store.DB.Tables()))
			require.Less(t, inTables, int64(uncleanEndKeys), "the memory tables are not counted")

			store.noteReplayed()
			got := store.CollectMetrics().NumKeys
			t.Logf("estimate %d with them", got)
			assert.InEpsilon(t, uncleanEndKeys, got, 0.10)
		})
	}
}
