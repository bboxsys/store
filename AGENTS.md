# store Developer Guide

BadgerDB JSON document store shared by the services built on the bboxsys platform.
Full API reference: `docs/store-guide.md`. Read it before changing behavior.

## Rules

- No emojis in code, comments, or docs. No AI-tool attribution in commits.
- The key layout is a cross-consumer CONTRACT -- do not change it:
  global `{prefix}:{key}`, account-scoped `{accountID}:{prefix}:{key}`
  (built by `ScopedKey`/`ScopedPrefix`). Time-range queries additionally
  assume keys shaped `prefix:startMillis:endMillis`, account-scoped
  `{accountID}:{prefix}:startMillis:endMillis`: `inTimeRange` is told
  which segment the start is in (`globalTimeField`, `scopedTimeField`).
  Every query method honors `Query.TimeRange`: `GetWithQuery`, the
  streams, the counts and their scoped forms. A new one does too.
- Values are raw JSON. `Get` and `GetWithQuery` (and the scoped lists over
  them) unmarshal each stored value separately and append it to the
  caller's slice; only `GetByMeta` concatenates the stored bytes into one
  `[...]` buffer and unmarshals once. Filters are gjson paths with
  exact-string AND matching against the raw bytes. Keep the matching on raw
  bytes -- consumers rely on it for performance.
- Prefix-handling asymmetry (easy to break, hard to notice):
  `Get`/`GetWithQuery` take the prefix VERBATIM (caller includes the
  trailing `:`); `GetStream`/`GetCount`/`GetOneByFilter*` append `:`
  themselves (caller must NOT include it). All `*Scoped*` methods take
  bare prefixes with no colons, and refuse an account ID or a prefix that
  is empty or contains `:` (`validScopeComponent`, `errInvalidScope`):
  a colon there would move the segment boundaries and could cross a
  tenant. The scoped streams return nothing, so they refuse by writing
  `[]` and logging the error (`refuseStream`). A new scoped method checks
  the same way (`TestScopeInjectionGuard`,
  `TestScopedStreamsRefuseAnInvalidScope`).
- `Limit`/`Offset` are honored by `GetWithQuery`/`ListScopedWithQuery`,
  `GetStream`/`GetScopedStream` and `GetStreamProjected`/
  `GetScopedStreamProjected`. `GetCount`/`GetScopedCount` ignore them and
  count every match. Paginated API endpoints stream + `GetCount`.
- There is no exported ErrNotFound: callers compare
  `badger.ErrKeyNotFound`. Multi-key writes that must land together go
  through `Store.Update` (`Tx`: Get, Put, Delete, Scan over raw bytes);
  consistent reads through `Store.View`. `Store.DB` stays public, but
  prefer `Tx` to raw `DB.View/Update`. Avoid TOCTOU: collect
  keys inside one View, then `DeleteKeys` (which already handles
  `badger.ErrTxnTooBig` by committing and retrying).
- `Tx.Scan` bounds are whole keys (`[Start, End)`), not suffixes after
  `Prefix`; reverse scans step over the bound key themselves because a
  Badger reverse iterator with `Prefix` set stops on the first key outside
  it. `TestScanMatchesModel` checks every combination against a sorted
  slice; keep it passing.
- `Sequence` numbers start at 1 (Badger's start at 0). The lease is binary
  and must live outside any prefix read as JSON. `Close` releases open
  sequences.
- `EscapeKeySegment`/`JoinKey` escape only `%` and `:` so existing keys are
  unchanged. Do not widen the escaped set: that would change stored keys.
- `Backup` writes Badger's stream backup inside the store's own frame
  (`backup.go`: header, CRC-chained blocks, end marker), because Badger's
  stream alone loads without an error when cut between two lists and
  crashes `DB.Load` on a damaged length. The frame is a CONTRACT with every
  backup already written: a change needs a new version in `backupMagic`,
  and `Load` must go on reading the old one. The stream is read by the store's own code, not Badger's
  Stream: `readStream` iterates over the newest version of each key
  through ONE read transaction, so the backup is one snapshot, and
  `streamKV.append` encodes the protobuf by hand. A backup holds the
  newest version of each live key and nothing else: no older version, and
  nothing of a key whose newest version is deleted or expired, so no value
  a key held before its newest write is in it
  (`TestFullBackupHoldsTheNewestVersionOnly`). Each entry stays byte for
  byte what Badger's `Stream.Backup` writes for that version;
  `TestBackupWritesTheNewestOfBadgersStream` holds that against Badger's
  own stream kept to its newest live versions. `BackupCounted`'s counts (live keys, durable keys) are taken in
  `readStream` from the same snapshot; keep them there. A value Badger
  cannot read fails the backup (`errUnreadValue`,
  `TestBackupFailsOnAValueItCannotRead`), because Badger would hand it out
  empty and report success. Memory: the read and the writer share a byte
  budget (`backupInFlight`, 8 MiB); a list is ended once it reaches
  `backupListBytes` and a value is never split, so a key
  larger than the budget is sent alone (`TestBackupMemoryIsBounded`,
  `TestBackupMemoryIsBoundedWithLargeValues`). `Load` reads Badger's lists
  one entry at a time (`listReader`), so the lists of up to 100 MiB that
  v0.5.0 wrote still load (`TestLoadReadsABackupOfBadgersStream`). It hands
  Badger the backup in parts of `loadGroupBytes` and starts the next part
  only once the last one's writes are done (`TestLoadMemoryIsBounded`).
  Every part moves Badger's next transaction timestamp past what it
  loaded, so nothing written after a load is older than a loaded version
  (`TestLoadInPartsKeepsTheStoreAhead`). `Load` refuses a store that is not
  empty because Badger keeps the newest version of a key, so loading over
  existing keys would not replace them.
- `CollectMetrics` reads no key. `NumKeys` is an estimate: the sum of
  `TableInfo.KeyCount` plus the entries the store's own writes left in
  Badger's memory tables (`memWrites` in `memkeys.go`: marks of entries by
  commit version, each key a transaction writes counted once, dropped
  once a table's `MaxVersion` reaches them; never through `DB.MaxVersion`,
  which reads the memory table without Badger's write lock, a race). A new
  write path goes through `update`, `updateOne`, `commit` or `noteBatch`.
  After an end without `Close`, `NewStore` counts what Badger replayed
  into memory tables once (`noteReplayed`: keys only, versions above every
  table's `MaxVersion`, as marks spread by version), and reads nothing
  after a clean close (`TestCollectMetricsCountsKeysReplayedAfterAnUncleanEnd`).
  Writes made through `DB` directly, and Load's writes, count once Badger
  writes them to a table. `TestCollectMetricsEstimatesKeys` compares the
  estimate with a counted store before and after a reopen. The sizes come from a walk of the
  directory in allocated bytes (`allocatedBytes`, one per OS), because
  Badger's value log and memtable files are sparse. Do not go back to
  `DB.Size()`.
- `Tx` counts its writes as Badger does (`newTx` starts at Badger's one
  entry and 21 bytes for the commit marker; `counted` adds `EntrySize` for
  each accepted write), so `Tx.Fits` is exact. A new write method on `Tx`
  goes through `counted`. `TestTxFits` checks that the write Fits refuses
  is the one Badger refuses.
- Logging goes through the 4-method `store.Logger` interface
  (Debug/Info/Warn/Error, string arg). Nil Logger gets a zerolog console
  logger tagged with Options.Application/Component; `NewZerologLogger`
  adapts an existing zerolog.Logger. Do not add methods to the interface
  -- every consumer implements it.
- No geo code here: haversine/radius helpers belong to the consumer.

## Architecture views

The store's architecture (keys, reads and writes, transactions, backup,
metrics, limits) is drawn in the viewer in `bboxsys/platform`, under
`architecture/src/model/store/`. A change here that alters a guarantee, a
limit or the key layout is followed by a change to that model.

## Build and test

```
go vet ./... && go test -race ./...   # CI runs exactly this
go test -short ./...                  # skips the TTL expiry test
```
Tests use t.TempDir() and run in parallel. CI runs Go 1.27.x (setup-go
with check-latest); go.mod's go line stays 1.24.0.

## Release

Apache-2.0, public module. Tag `v0.x.y` on main; consumers (including
`github.com/bboxsys/platform`) update with
`GOWORK=off go get github.com/bboxsys/store@v0.x.y`.
