package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// span is a record whose key carries its start and end.
type span struct {
	Name string `json:"name"`
}

// The spans every time range test stores: a name, and its start and end in
// minutes after spanBase.
var spanBase = time.UnixMilli(1_700_000_000_000)

var spans = []struct {
	name       string
	start, end int
}{
	{"early", 0, 10},
	{"middle", 20, 30},
	{"late", 40, 50},
	{"long", 5, 45},
}

func spanKey(start, end int) string {
	return fmt.Sprintf("%d:%d",
		spanBase.Add(time.Duration(start)*time.Minute).UnixMilli(),
		spanBase.Add(time.Duration(end)*time.Minute).UnixMilli())
}

func minutes(n int) time.Time { return spanBase.Add(time.Duration(n) * time.Minute) }

// putSpans stores the spans under the global prefix "span" and under the
// same prefix of each account.
func putSpans(t *testing.T, store *Store, accounts ...string) {
	t.Helper()
	for _, s := range spans {
		require.NoError(t, store.PutOne("span:"+spanKey(s.start, s.end), &span{Name: s.name}))
		for _, a := range accounts {
			require.NoError(t, store.PutScoped(a, "span", spanKey(s.start, s.end), &span{Name: a + "/" + s.name}))
		}
	}
}

func names(found []span) []string {
	out := make([]string, 0, len(found))
	for _, s := range found {
		out = append(out, s.Name)
	}
	sort.Strings(out)
	return out
}

// The ranges every method is asked for, and the spans each must answer.
var spanRanges = []struct {
	name string
	tr   TimeRange
	want []string
}{
	{"a start alone", TimeRange{Start: minutes(15)}, []string{"late", "middle"}},
	{"an end alone", TimeRange{End: minutes(35)}, []string{"early", "middle"}},
	{"both bounds", TimeRange{Start: minutes(15), End: minutes(35)}, []string{"middle"}},
	{"the bounds themselves are inside", TimeRange{Start: minutes(20), End: minutes(30)}, []string{"middle"}},
	{"nothing inside", TimeRange{Start: minutes(60)}, []string{}},
	{"no range", TimeRange{}, []string{"early", "late", "long", "middle"}},
}

func scoped(account string, want []string) []string {
	out := make([]string, 0, len(want))
	for _, w := range want {
		out = append(out, account+"/"+w)
	}
	sort.Strings(out)
	return out
}

// A time range reads the start and end of an account-scoped key from the
// segments after its account ID and prefix, as it reads a global key's from
// the segments after its prefix: the same range answers the same spans.
func TestATimeRangeOnScopedKeys(t *testing.T) {
	store := testOpen(t)
	putSpans(t, store, "acctA", "acctB")

	for _, r := range spanRanges {
		t.Run(r.name, func(t *testing.T) {
			var global []span
			require.NoError(t, store.GetWithQuery(&Query{Prefix: "span:", TimeRange: r.tr}, &global))
			assert.Equal(t, r.want, names(global))

			for _, account := range []string{"acctA", "acctB"} {
				var found []span
				require.NoError(t, store.ListScopedWithQuery(account, &Query{Prefix: "span", TimeRange: r.tr}, &found))
				assert.Equal(t, scoped(account, r.want), names(found), account)
			}
		})
	}
}

// The streams and the counts honor a time range as GetWithQuery does: a
// range in a query is never ignored.
func TestStreamsAndCountsHonorATimeRange(t *testing.T) {
	store := testOpen(t)
	putSpans(t, store, "acctA", "acctB")

	read := func(t *testing.T, stream func(w *bytes.Buffer, wg *sync.WaitGroup)) []string {
		t.Helper()
		var wg sync.WaitGroup
		buf := new(bytes.Buffer)
		stream(buf, &wg)
		wg.Wait()
		var found []span
		require.NoError(t, json.Unmarshal(buf.Bytes(), &found), buf.String())
		return names(found)
	}

	for _, r := range spanRanges {
		t.Run(r.name, func(t *testing.T) {
			q := &Query{Prefix: "span", TimeRange: r.tr}

			assert.Equal(t, r.want, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
				store.GetStream(w, wg, q)
			}), "GetStream")
			assert.Equal(t, r.want, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
				store.GetStreamProjected(w, wg, q, nil)
			}), "GetStreamProjected")
			n, err := store.GetCount(q)
			require.NoError(t, err)
			assert.Equal(t, len(r.want), n, "GetCount")

			want := scoped("acctA", r.want)
			assert.Equal(t, want, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
				store.GetScopedStream(w, wg, "acctA", q)
			}), "GetScopedStream")
			assert.Equal(t, want, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
				store.GetScopedStreamProjected(w, wg, "acctA", q, nil)
			}), "GetScopedStreamProjected")
			n, err = store.GetScopedCount("acctA", q)
			require.NoError(t, err)
			assert.Equal(t, len(r.want), n, "GetScopedCount")
		})
	}

	// A range goes with the filters, the offset and the limit.
	q := &Query{
		Prefix:    "span",
		TimeRange: TimeRange{End: minutes(35)},
		Filters:   []*Filter{{Path: "name", Value: "acctA/middle"}},
	}
	assert.Equal(t, []string{"acctA/middle"}, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
		store.GetScopedStream(w, wg, "acctA", q)
	}))
	n, err := store.GetScopedCount("acctA", q)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	paged := &Query{Prefix: "span", TimeRange: TimeRange{End: minutes(35)}, Offset: 1, Limit: 5}
	assert.Len(t, read(t, func(w *bytes.Buffer, wg *sync.WaitGroup) {
		store.GetScopedStream(w, wg, "acctA", paged)
	}), 1, "two spans end by minute 35, and the offset skips one")
}

// A key that carries no times never matches a range, scoped or not.
func TestATimeRangeRefusesAKeyWithoutTimes(t *testing.T) {
	store := testOpen(t)
	require.NoError(t, store.PutScoped("acctA", "span", "no-times", &span{Name: "plain"}))
	require.NoError(t, store.PutScoped("acctA", "span", spanKey(20, 30), &span{Name: "timed"}))

	var found []span
	require.NoError(t, store.ListScopedWithQuery("acctA", &Query{Prefix: "span", TimeRange: TimeRange{Start: minutes(0)}}, &found))
	assert.Equal(t, []string{"timed"}, names(found))

	n, err := store.GetScopedCount("acctA", &Query{Prefix: "span", TimeRange: TimeRange{End: minutes(60)}})
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	n, err = store.GetScopedCount("acctA", &Query{Prefix: "span"})
	require.NoError(t, err)
	assert.Equal(t, 2, n, "without a range both count")
}

// recordingLogger keeps the errors a store logs.
type recordingLogger struct {
	mu     sync.Mutex
	errors []string
}

func (*recordingLogger) Debug(string) {}
func (*recordingLogger) Info(string)  {}
func (*recordingLogger) Warn(string)  {}
func (l *recordingLogger) Error(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, msg)
}

func (l *recordingLogger) logged() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errors...)
}

// The scoped streams refuse an account ID or a prefix that is empty or
// contains ':' as every other scoped method does (TestScopeInjectionGuard).
// A stream returns nothing, so the reader gets an empty array and the error
// goes to the log; no key is read, also not one the unchecked scan would have
// reached in another scope.
func TestScopedStreamsRefuseAnInvalidScope(t *testing.T) {
	logger := &recordingLogger{}
	store, err := NewStore(&Options{Location: t.TempDir(), Logger: logger})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	// Keys an unchecked scan would reach: "acctA:evil:user:" is where the
	// account "acctA:evil" with prefix "user" would look, and it is the
	// account acctA's prefix "evil"; "acctA:us:er:" is acctA's prefix "us".
	require.NoError(t, store.PutScoped("acctA", "evil", "user:1", &span{Name: "another prefix"}))
	require.NoError(t, store.PutScoped("acctA", "us", "er:1", &span{Name: "another prefix"}))
	require.NoError(t, store.PutScoped("acctA", "user", "1", &span{Name: "own"}))

	bad := []struct {
		name         string
		acct, prefix string
	}{
		{"accountID with colon", "acctA:evil", "user"},
		{"empty accountID", "", "user"},
		{"prefix with colon", "acctA", "us:er"},
		{"empty prefix", "acctA", ""},
	}
	streams := map[string]func(w *bytes.Buffer, wg *sync.WaitGroup, acct, prefix string){
		"GetScopedStream": func(w *bytes.Buffer, wg *sync.WaitGroup, acct, prefix string) {
			store.GetScopedStream(w, wg, acct, &Query{Prefix: prefix})
		},
		"GetScopedStreamProjected": func(w *bytes.Buffer, wg *sync.WaitGroup, acct, prefix string) {
			store.GetScopedStreamProjected(w, wg, acct, &Query{Prefix: prefix}, nil)
		},
	}

	for name, stream := range streams {
		for _, b := range bad {
			t.Run(fmt.Sprintf("%s/%s", name, b.name), func(t *testing.T) {
				before := len(logger.logged())
				var wg sync.WaitGroup
				buf := new(bytes.Buffer)
				stream(buf, &wg, b.acct, b.prefix)
				wg.Wait()

				assert.Equal(t, "[]", buf.String())
				logged := logger.logged()
				require.Len(t, logged, before+1)
				assert.Contains(t, logged[before], name)
				assert.Contains(t, logged[before], errInvalidScope.Error())
			})
		}

		// A valid scope still streams, and logs nothing.
		before := len(logger.logged())
		var wg sync.WaitGroup
		buf := new(bytes.Buffer)
		stream(buf, &wg, "acctA", "user")
		wg.Wait()
		var found []span
		require.NoError(t, json.Unmarshal(buf.Bytes(), &found))
		assert.Equal(t, []string{"own"}, names(found), name)
		assert.Len(t, logger.logged(), before, name)
	}
}
