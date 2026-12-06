# store Developer Guide

BadgerDB JSON document store shared by the services built on the bboxsys platform.
Full API reference: `docs/store-guide.md`. Read it before changing behavior.

## Rules

- No emojis in code, comments, or docs. No AI-tool attribution in commits.
- The key layout is a cross-consumer CONTRACT -- do not change it:
  global `{prefix}:{key}`, account-scoped `{accountID}:{prefix}:{key}`
  (built by `ScopedKey`/`ScopedPrefix`). Time-range queries additionally
  assume keys shaped `prefix:startMillis:endMillis`.
- Values are raw JSON. Multi-reads concatenate stored bytes into one
  `[...]` buffer and unmarshal once into the caller's slice pointer;
  filters are gjson paths with exact-string AND matching against the raw
  bytes. Keep both properties -- consumers rely on them for performance.
- Prefix-handling asymmetry (easy to break, hard to notice):
  `Get`/`GetWithQuery` take the prefix VERBATIM (caller includes the
  trailing `:`); `GetStream`/`GetCount`/`GetOneByFilter*` append `:`
  themselves (caller must NOT include it). All `*Scoped*` methods take
  bare prefixes with no colons.
- `Limit`/`Offset` are honored ONLY by `GetStream`/`GetScopedStream`.
  `GetWithQuery`/`ListScopedWithQuery` return every match. Paginated API
  endpoints stream + `GetCount`.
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
  and `Load` must go on reading the old one. Keep `stream.NumGo = 1`: each
  goroutine of a Badger stream reads through its own transaction, so more
  than one tears the snapshot (`TestBackupUnderConcurrentWrites` catches
  that on most runs). Keep `rememberUnreadKeys`: Badger skips a key it
  cannot read and reports success. `Load` refuses a store that is not
  empty because Badger keeps the newest version of a key, so loading over
  existing keys would not replace them.
- Logging goes through the 4-method `store.Logger` interface
  (Debug/Info/Warn/Error, string arg). Nil Logger gets a zerolog console
  logger tagged with Options.Application/Component; `NewZerologLogger`
  adapts an existing zerolog.Logger. Do not add methods to the interface
  -- every consumer implements it.
- No geo code here: haversine/radius helpers belong to the consumer.

## Build and test

```
go vet ./... && go test -race ./...   # CI runs exactly this
go test -short ./...                  # skips the TTL expiry test
```
Tests use t.TempDir() and run in parallel.

## Release

Apache-2.0, public module. Tag `v0.x.y` on main; consumers (including
`github.com/bboxsys/platform`) update with
`GOWORK=off go get github.com/bboxsys/store@v0.x.y`.
