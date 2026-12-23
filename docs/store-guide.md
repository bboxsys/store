# Store Package Developer Guide

The `store` package provides a key-value data store backed by BadgerDB with built-in multi-tenancy, streaming, and pagination. It is the standard persistence layer for all Black Box Systems components.

## Table of Contents

- [Getting Started](#getting-started)
- [Basic CRUD Operations](#basic-crud-operations)
- [Account-Scoped Operations (Multi-Tenancy)](#account-scoped-operations-multi-tenancy)
- [Querying and Filtering](#querying-and-filtering)
- [Streaming Results](#streaming-results)
- [Counting](#counting)
- [Batch and Bulk Operations](#batch-and-bulk-operations)
- [TTL and Metadata](#ttl-and-metadata)
- [Transactions](#transactions)
- [Sequences](#sequences)
- [Key Segments](#key-segments)
- [Backup and Restore](#backup-and-restore)
- [Value log and garbage collection](#value-log-and-garbage-collection)
- [Metrics](#metrics)
- [Key Format Reference](#key-format-reference)

---

## Getting Started

### Creating a Store

```go
import "github.com/bboxsys/store"

s, err := store.NewStore(&store.Options{
    Location:    "/path/to/data.db",
    Application: "myapp",
    Component:   "server",
})
if err != nil {
    log.Fatal(err)
}
defer s.Close()
```

`Options` fields:

| Field | Description |
|-------|-------------|
| `Location` | Path to the BadgerDB directory |
| `Application` | Application name (used for logging) |
| `Component` | Component name (used for logging) |
| `IndexCacheSize` | BadgerDB index cache size in bytes (optional) |
| `BlockCacheSize` | BadgerDB block cache size in bytes (optional) |
| `SyncWrites` | Each commit returns once it is synced to disk (Badger's `SyncWrites`). Off, a commit returns once it is in the memory table and its log: a process that dies loses nothing, a machine that stops can lose the last seconds of commits. On, each commit costs two `msync`, a millisecond or more |
| `ValueThreshold` | Values of at least this many bytes go to Badger's value log instead of the tables; 0 keeps Badger's 1 MiB. A low threshold (1024, for example) keeps keys-only reads off the large values. The value log then needs `StartGC`. It applies as values are written: a store opened with another threshold keeps the values it has where they are |
| `ValueLogFileSize` | Size in bytes at which Badger starts a new value-log file; 0 keeps Badger's 1 GiB. GC rewrites only files Badger no longer writes, so a value log smaller than one file never gives space back: a store with a `ValueThreshold` and a value log of a few hundred MiB wants a smaller file (64 MiB, for example). Badger refuses less than 1 MiB, and 2 GiB or more |
| `MemTableSize` | Size in bytes of one memory table; 0 keeps Badger's 64 MiB. A transaction is limited to 15 percent of it (`Tx.Fits` follows), and Badger refuses a `ValueThreshold` above that limit |
| `NumMemtables` | Memory tables Badger keeps before writes wait for a flush; 0 keeps Badger's 5. The writes not yet in the tables take at most `MemTableSize` x `NumMemtables` of memory |

---

## Basic CRUD Operations

All basic operations use string keys. Objects are JSON-marshaled automatically.

### Store an Object

```go
type Sensor struct {
    ID   string  `json:"id"`
    Name string  `json:"name"`
    Lat  float64 `json:"lat"`
    Lon  float64 `json:"lon"`
}

sensor := Sensor{ID: "s1", Name: "Dock Temp", Lat: 33.05, Lon: -96.70}

// Store with explicit key
err := s.PutOne("sensor:s1", &sensor)

// Store raw string (no JSON marshaling)
err = s.PutOneRaw("config:version", "1.2.3")
```

### Retrieve an Object

```go
var sensor Sensor
err := s.GetOne("sensor:s1", &sensor)

// Raw string retrieval
version, err := s.GetOneRaw("config:version")

// Check if a key exists (without reading the value)
var exists bool
err = s.View(func(tx *store.Tx) error {
    var err error
    exists, err = tx.Has("sensor:s1")
    return err
})

// Read a flag: true only when the stored value is the text "true",
// false for any other value and for a missing key
on, err := s.GetKeyExists("flag:on")
```

### Delete an Object

```go
err := s.DeleteOneByKey("sensor:s1")
```

### Get All by Prefix

```go
var sensors []Sensor
err := s.Get("sensor:", &sensors)
```

---

## Account-Scoped Operations (Multi-Tenancy)

All user-facing data should be stored with account-scoped keys. This ensures data isolation between accounts. Scoped operations build keys in the format `{accountID}:{prefix}:{key}`.

### Scoped CRUD

```go
accountID := "acct_abc123"

// Store
err := s.PutScoped(accountID, "sensor", "s1", &sensor)
// Key created: "acct_abc123:sensor:s1"

// Retrieve
var sensor Sensor
err = s.GetScoped(accountID, "sensor", "s1", &sensor)

// Delete
err = s.DeleteScoped(accountID, "sensor", "s1")

// List all sensors for an account
var sensors []Sensor
err = s.ListScoped(accountID, "sensor", &sensors)

// Delete all sensors for an account
err = s.DeleteScopedByPrefix(accountID, "sensor")
```

### Helper Functions

```go
// Build keys manually when needed
key := store.ScopedKey("acct_abc123", "sensor", "s1")
// => "acct_abc123:sensor:s1"

prefix := store.ScopedPrefix("acct_abc123", "sensor")
// => "acct_abc123:sensor:"
```

### Nested Prefixes

You can nest a name under a prefix to add structure. The scoped methods
refuse a prefix that contains `:`, so the nested name goes at the front of
the key:

```go
// Store media items scoped by source
s.PutScoped(accountID, "media", store.JoinKey("camera-roll", itemID), &item)
// Key: "acct_abc123:media:camera-roll:item-xyz"

// List all items from one source
s.Get(store.ScopedPrefix(accountID, "media")+"camera-roll:", &items)

// List all media items across all sources
s.ListScoped(accountID, "media", &items)
```

---

## Querying and Filtering

The `Query` struct supports prefix scanning, JSON path filtering, pagination, and time ranges.

### Query Struct

```go
type Query struct {
    Prefix    string      // Key prefix to scan
    Filters   []*Filter   // JSON path filters (AND logic)
    Limit     int         // Max items to return (0 = unlimited)
    Offset    int         // Items to skip
    TimeRange TimeRange   // Optional time range filter
}

type Filter struct {
    Path  string  // gjson path (e.g., "name", "location.state")
    Value string  // Value to match (exact string match)
}
```

### Time Ranges

A key can carry a record's start and end as milliseconds, in the two
segments after its prefix: `prefix:startMillis:endMillis`, or
account-scoped `{accountID}:{prefix}:startMillis:endMillis`. A `TimeRange`
in a query then keeps the records whose start is not before `Start` and
whose end is not after `End`; a zero `Start` or `End` is no bound.

```go
// Trips that lie inside one day, for one account
var trips []Trip
err := s.ListScopedWithQuery(accountID, &store.Query{
    Prefix:    "trip",
    TimeRange: store.TimeRange{Start: dayStart, End: dayEnd},
}, &trips)

// Stored under a key that carries both times
key := fmt.Sprintf("%d:%d", trip.Start.UnixMilli(), trip.End.UnixMilli())
err = s.PutScoped(accountID, "trip", key, &trip)
```

Every query method honors the range: `GetWithQuery` and
`ListScopedWithQuery`, the streams and the counts, global and scoped. A key
that does not carry the two times never matches a range.

### Filtered Queries

```go
// Find all sensors in Texas
var sensors []Sensor
err := s.GetWithQuery(&store.Query{
    Prefix: "sensor:",
    Filters: []*store.Filter{
        {Path: "state", Value: "TX"},
    },
}, &sensors)
```

### Paginated Queries

`Limit` and `Offset` are honored by `GetWithQuery` and
`ListScopedWithQuery`, and by the streaming readers (`GetStream`,
`GetScopedStream`, `GetStreamProjected`, `GetScopedStreamProjected`).
`GetCount` and `GetScopedCount` ignore them and count every match. A
paginated endpoint streams the page and counts the total:

```go
// Page 2 (offset 50, 50 items) written as a JSON array to w.
var wg sync.WaitGroup
s.GetScopedStream(w, &wg, accountID, &store.Query{
    Prefix: "sensor",
    Limit:  50,
    Offset: 50,
})
wg.Wait()

// Total for the paginator.
n, err := s.GetScopedCount(accountID, &store.Query{Prefix: "sensor"})
```

### Account-Scoped Queries

```go
var sensors []Sensor
err := s.ListScopedWithQuery(accountID, &store.Query{
    Prefix: "sensor",
    Filters: []*store.Filter{
        {Path: "type", Value: "temperature"},
    },
    Limit:  25,
    Offset: 0,
}, &sensors)
```

### Find a Single Object by Filter

```go
var sensor Sensor
filters := []store.Filter{
    {Path: "name", Value: "Dock Temp"},
}
err := s.GetOneByFilter("sensor", &filters, &sensor)

// Account-scoped variant
err = s.GetScopedByFilter(accountID, "sensor", &filters, &sensor)
```

---

## Streaming Results

For large datasets, stream results as a JSON array directly to an `io.Writer` (typically an HTTP response). This avoids loading everything into memory.

```go
func (srv *Server) GetSensors(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")

    var wg sync.WaitGroup
    s.GetStream(w, &wg, &store.Query{
        Prefix: "sensor",
        Limit:  100,
    })

    wg.Wait()
}

// Account-scoped streaming
var wg sync.WaitGroup
s.GetScopedStream(w, &wg, accountID, &store.Query{
    Prefix: "sensor",
    Limit:  100,
    Offset: 0,
})
wg.Wait()
```

A stream returns nothing, so a scoped stream given an account ID or a prefix that is empty or contains `:` writes an empty array and logs the error, where the other scoped methods return it.

The stream runs on a goroutine of its own. The method adds it to `wg` and marks it done when it ends, so the caller only waits: a `wg.Add` of its own would leave `Wait` blocked forever. The stream writes a valid JSON array (`[{...},{...}]`) directly to the writer. Limit and offset are applied during iteration so only the requested page is serialized.

---

## Counting

Count items without loading them into memory.

```go
// Count all sensors
count, err := s.GetCount(&store.Query{
    Prefix: "sensor",
})

// Count with filter
count, err = s.GetCount(&store.Query{
    Prefix: "sensor",
    Filters: []*store.Filter{
        {Path: "type", Value: "temperature"},
    },
})

// Account-scoped count
count, err = s.GetScopedCount(accountID, &store.Query{
    Prefix: "sensor",
})
```

When filters are present, values are fetched and checked. When no filters are present, only keys are iterated (faster).

---

## Batch and Bulk Operations

### Store a Slice

```go
sensors := []Sensor{
    {ID: "s1", Name: "Dock"},
    {ID: "s2", Name: "Cove"},
}
// Stores each item with key "sensor:{id}"
err := s.PutSlice("sensor", "id", sensors)
```

The second argument is the gjson path used to extract the ID from each object.

### Delete Multiple Keys

```go
keys := [][]byte{
    []byte("sensor:s1"),
    []byte("sensor:s2"),
}
err := s.DeleteKeys(keys)
```

### Delete by Prefix

```go
// Delete all sensors
err := s.DeleteByPrefix("sensor:")
```

---

## TTL and Metadata

### Time-to-Live

Store objects that automatically expire:

```go
// Expires in 24 hours
err := s.PutOneWithTTL("session:abc", &session, 24*time.Hour)

// Raw string with TTL
err = s.PutOneRawWithTTL("token:xyz", tokenValue, 1*time.Hour)
```

### User Metadata Byte

Attach a single byte of metadata to entries for fast filtering without deserializing values:

```go
const (
    MetaPending  byte = 0x01
    MetaApproved byte = 0x02
)

// Store with metadata
err := s.PutOneWithTTLAndMeta("request:r1", &req, 72*time.Hour, MetaPending)

// Query by metadata byte
var pending []Request
err = s.GetByMeta(MetaPending, &pending)

// Delete by metadata byte
err = s.DeleteByMeta(MetaPending)
```

---

## Transactions

`Update` and `View` run a function in one Badger transaction. Every write in
an `Update` becomes visible together, or none does when the function
returns an error. A `View` reads one snapshot. Values are raw bytes, so a
transaction can hold JSON records and binary values (vectors, counters)
side by side.

```go
err := s.Update(func(tx *store.Tx) error {
    if err := tx.PutJSON("acct:doc:d1", &doc); err != nil {
        return err
    }
    if err := tx.Put("acct:vec:d1:000000", vectorBytes); err != nil {
        return err
    }
    return tx.Delete("acct:pending:d1")
})
```

| Method | Does |
|--------|------|
| `Get(key) ([]byte, error)` | A copy of the value; `badger.ErrKeyNotFound` when missing |
| `GetJSON(key, v)` | Unmarshal the value into `v` |
| `Has(key) (bool, error)` | Whether the key exists, without reading the value |
| `Put(key, value)`, `PutJSON(key, v)`, `PutWithTTL(key, value, ttl)` | Write |
| `Delete(key)` | Remove; a missing key is not an error |
| `Scan(opts, fn)` | Visit keys in order |
| `Fits(entries, bytes) bool` | Whether more writes still fit in this transaction |

A `Tx` is valid only inside its function. `Put` keeps a reference to the
value until the transaction ends; do not change it afterwards.

`Update` fails with `badger.ErrConflict` when a key the function read was
written by another transaction that committed first. It does not retry; run
it again if the function is safe to repeat. A transaction that grows past
Badger's limits (at the default options 104,857 entries or 10,066,329
bytes) fails with `store.ErrTxnTooBig` (Badger's `ErrTxnTooBig`) on the
write that crossed it. A write that grows with its input asks before each
part: `s.EntrySize(key, len(value))` is what one Put counts by Badger's
estimate under the store's value threshold (a Delete is
`EntrySize(key, 0)`), and `tx.Fits(entries, bytes)` says whether that many
more writes of that many bytes in all still fit. When they do not, commit
what the transaction holds and go on in the next. At the default options a document of 2 MiB in 1,700 chunks,
with a few index keys per chunk, fits in one transaction.

### Scan

```go
err := s.View(func(tx *store.Tx) error {
    return tx.Scan(store.ScanOptions{
        Prefix:  "acct:doctime:lab:",
        Start:   "acct:doctime:lab:" + from,
        End:     "acct:doctime:lab:" + to,
        Reverse: true,
        Limit:   50,
    }, func(key string, value []byte) error {
        // value is valid only until this function returns
        return nil
    })
})
```

- `Prefix` is taken verbatim: include the trailing `:` to mean one segment.
- `Start` and `End` bound the half-open range `[Start, End)` of whole keys,
  not of the part after the prefix. Either may be empty.
- `Reverse` visits keys in descending order. `KeysOnly` skips reading
  values and passes `nil`. `Limit` stops after that many keys.
- The callback returns `store.ErrStop` to end the scan early without an
  error.
- To page forward, start the next page at the last key with a zero byte
  appended; to page backward, end it at the last key.
- Inside an `Update`, do not write keys the scan has yet to reach: collect
  them and write after `Scan` returns.

---

## Sequences

A `Sequence` hands out increasing numbers that survive a restart, such as
the numbers of a change log.

```go
seq, err := s.Sequence("acct:seq:changes", 100)
n, err := seq.Next() // 1, 2, 3, ...
err = seq.Release()
```

- Numbers start at 1, so 0 can mean "none".
- Numbers are leased in blocks of `bandwidth`. `Release`, or `Close` on the
  store, returns the unused part, so the next process continues without a
  gap. A crash leaves a gap but never a repeat.
- A number is taken outside any transaction: a transaction that takes one
  and then fails leaves a gap.
- The lease is stored at the sequence's key as 8 binary bytes. Keep that
  key out of any prefix that is read as JSON.

---

## Key Segments

A key segment that comes from outside the program (an external id, a tag,
a file name) may contain `:`, which would shift every segment after it.
Escape such segments:

```go
key := store.JoinKey(accountID, "tag", tag, docID) // escapes each segment
parts, err := store.SplitKey(key)                  // and back
seg := store.EscapeKeySegment("a:b")                // "a%3Ab"
s, err := store.UnescapeKeySegment(seg)
```

Only `%` and `:` are escaped, as `%25` and `%3A`, so a segment without
either is unchanged. Escaping does not keep the sort order of segments that
contain them; segments that must sort (timestamps, sequence numbers) should
be fixed-width digits.

---

## Backup and Restore

`Backup` writes the whole store to an `io.Writer` while the store stays
open and in use. `Load` reads it into a store on a new directory.

```go
// On the running store.
f, err := os.Create("/backups/data.bak")
err = s.Backup(f) // any io.Writer: a file, an HTTP response, a gzip.Writer
err = f.Close()

// Restore: a store on a new directory, then Load.
in, err := os.Open("/backups/data.bak")
fresh, err := store.NewStore(&store.Options{Location: "/var/lib/myapp/data.db"})
err = fresh.Load(in)
```

- **One snapshot.** `Backup` reads through a single read transaction, so
  an `Update` that commits while it runs is in the backup whole or not at
  all.
- **Counted.** `BackupCounted(w)` writes the same backup and returns
  `BackupCounts{Keys, Durable, Bytes}`, counted from the snapshot as it is
  written: the live keys (newest version neither deleted nor expired),
  those of them with no expiry, and the stream bytes inside the frame. A
  store loaded from the backup holds exactly `Durable` keys without an
  expiry, whatever was written to the source meanwhile. `Backup(w)` is
  `BackupCounted(w)` with the counts dropped.
- **Everything.** The backup is of the database, not of the prefixes read
  as JSON: raw and binary values, sequence leases, TTLs and user meta bytes
  are in it. It holds the newest version of each live key and nothing else: no
  value a key held before its newest write, and nothing of a deleted or
  expired key, even while Badger still keeps those versions on disk.
- **Checked.** The backup has a header, a checksum on every block of about
  1 MiB and an end marker. `Load` returns an error that wraps
  `store.ErrInvalidBackup` for input that is not a backup, is cut short
  anywhere, or is damaged. When `Backup` returns an error, what the writer
  received is not a backup. A value that Badger cannot read from the value
  log fails `Backup`; Badger itself would log it and hand it out empty.
- **Into an empty store only.** `Load` returns `store.ErrNotEmpty`, before
  it reads anything, on a store that holds any key, deleted and expired
  ones included. A backup carries Badger's version of each key and Badger
  keeps the newest, so a load over existing keys would not replace them.
- **Alone.** Nothing else may use the store while `Load` runs. When `Load`
  fails the store may hold part of the backup: close it, remove its
  directory and load into a new one.
- **Sequences.** A restored `Sequence` continues from the lease in the
  backup. It never repeats a number handed out before the backup began,
  and may skip up to one `bandwidth` of numbers. Numbers the source handed
  out after the backup are unknown to the restored store and can be handed
  out again; a consumer that recorded such a number elsewhere must expect
  that.
- **TTLs** are absolute times: a key that expired between the backup and
  the restore is gone in the restored store.
- **Size.** The backup is not compressed; wrap the writer to compress or
  encrypt. Only the newest version of each
  live key is written, so a backup is about the size of the live data.
- **Memory.** `Backup` holds about 8 MiB read and not yet written, whatever
  the size of the store; a slow writer holds the read back. A value is never split, so a key larger than that is held alone, and
  while the writer takes it the read holds the next. `Load` holds about
  32 MiB of writes in flight on top of the store's memory tables, and
  while Badger holds writes back it waits instead of reading ahead. A
  value larger than a list is held about four times while it loads, three
  of them inside Badger's `DB.Load`. Reading the whole store fills
  Badger's block cache (`BlockCacheSize`, 256 MiB by default) like any
  other full scan.
- **Format.** The store's own frame around Badger's backup stream, each entry as Badger's `Stream.Backup` writes that version; backups of every earlier version
  load. `Load`
  reads it; the `badger` command-line tool does not.

`Backup` holds its read transaction until it returns, so a slow writer
delays the reclaiming of overwritten data for that long. Both return
`badger.ErrDBClosed` on a closed store. `Load` counts as one put in the
operation metrics; `Backup`, like the prefix reads, is not counted.

---

## Value log and garbage collection

With a `ValueThreshold`, large values live in Badger's value log, and an
overwritten or deleted value leaves its bytes there until the file is
rewritten. `s.StartGC(ctx, interval)` runs Badger's value-log GC on a
goroutine every interval until ctx ends or the store is closed. A file is
rewritten once compaction has found at least half of it overwritten or
deleted, and never while it is the file being written to, so a value log that
fits in one file (`ValueLogFileSize`, 1 GiB by default) is never
rewritten, and the value log can stay up to about twice its live data between collections. Compaction
finds old versions only after the newer ones leave the memory table. A
rewrite of the same keys in place can therefore wait for later writes
before its space comes back. Writing new keys and deleting the old is
reclaimed within a few GC ticks: at 1,000,000 values of 4 KiB, from 2.02 to
1.01 times the live bytes 30 s after the last write.

---

## Metrics

`CollectMetrics` reads Badger's table index and the sizes of the store's
files; it reads no key.

```go
m := s.CollectMetrics()
// m.SizeLsm, m.SizeVLog, m.SizeTotal: bytes on disk (allocated blocks; apparent size on Windows)
// m.NumKeys: an estimate from the tables' index and the store's writes still in memory tables
// m.PutOps, m.GetOps, m.DeleteOps: operations since open
```

- **Sizes** are the blocks the files take, as `du` counts them. Badger
  creates value log files at twice their maximum size and memory-maps its
  memory tables' logs, both sparse, so their apparent sizes say nothing of
  the disk. `SizeTotal` covers every file of the directory and the
  directory itself.
- **NumKeys** is the sum of the key counts in the tables' index plus the
  entries this Store has written that Badger still holds in its memory
  tables, each key a transaction writes counted once. Every version of a
  key and every delete marker counts until a compaction drops it. Writes
  made through `DB` directly, and those of `Load`, count once Badger
  writes them to a table. After a process ends without `Close` (a kill,
  an out-of-memory end), the next open counts the entries Badger replays
  into memory tables from their logs, by reading their keys once, and
  they count from the open on, whoever wrote them. Keys a `DB.DropPrefix` or `DB.DropAll` drops from
  the memory tables keep counting until the next flush or a reopen. On a 100,000-chunk store
  loaded from a backup at a 1 KiB threshold it equalled the exact count
  (950,639); v0.6.0 gave 6.5 percent above on the same store, from the
  older versions its backup carried.

---

## Key Format Reference

| Scope | Format | Example |
|-------|--------|---------|
| Global | `{prefix}:{key}` | `config:version` |
| Account-scoped | `{accountID}:{prefix}:{key}` | `acct123:sensor:s1` |
| Nested prefix | `{accountID}:{prefix}:{subprefix}:{key}` | `acct123:media:camera:item1` |

Guidelines:
- Use account-scoped keys for all user-facing data
- Use global keys only for system configuration and cross-account indexes
- Keep prefixes short and consistent (e.g., `wpt`, `rte`, `trk`, `sensor`)
- For secondary indexes that look up across accounts, use a dedicated global prefix (e.g., `user_email_index:{email}`)
