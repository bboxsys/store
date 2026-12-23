// Package store is a JSON document store on top of BadgerDB.
//
// Keys are strings of the form "prefix:id"; values are the JSON encoding of
// the stored object. Account-scoped helpers prepend an account ID to build
// "{accountID}:{prefix}:{key}" for multi-tenant data.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/rs/zerolog"
	"github.com/tidwall/gjson"
)

// Logger is the minimal logging surface the store needs. Any logger with
// these four methods can be passed in Options; when none is given the store
// builds a zerolog console logger.
type Logger interface {
	Debug(msg string)
	Info(msg string)
	Warn(msg string)
	Error(msg string)
}

// Store wraps a BadgerDB instance.
type Store struct {
	DB        *badger.DB
	Logger    Logger
	Location  string
	putOps    atomic.Int64
	getOps    atomic.Int64
	deleteOps atomic.Int64
	seqMu     sync.Mutex
	sequences map[*Sequence]struct{}

	// valueThreshold is Badger's value threshold as the store was opened
	// with it; zero for a Store not built by NewStore.
	valueThreshold int64

	// mem follows the writes Badger may still hold in memory tables.
	mem memWrites
}

// Options configures a Store. Application and Component are only used to
// tag the default logger when Logger is nil.
//
// SyncWrites makes every commit return only once it is synced to disk.
// Without it a commit returns once it is in the memory table and its log,
// which the operating system writes back when it chooses: a process that
// dies loses nothing, but a machine that stops can lose the last seconds
// of commits. With it each commit costs a sync of the logs, about a
// millisecond on an SSD.
//
// ValueThreshold is the size in bytes from which a value is kept in the
// value log instead of in the tables beside its key. Zero keeps Badger's
// default of 1 MiB, which keeps every value of a JSON store in the
// tables; a lower threshold keeps reads of keys alone (KeysOnly scans,
// counts) from reading the large values, at the price of a value log that
// needs StartGC to give back the space of values overwritten or deleted.
// The threshold applies when a value is written: a store opened with
// another threshold keeps the values already written where they are.
// Badger refuses a threshold above 1 MiB.
//
// ValueLogFileSize is the size in bytes at which Badger starts a new
// value-log file. Zero keeps Badger's default of 1 GiB. The value-log
// collection (StartGC) rewrites only files Badger no longer writes, so a
// store whose value log is smaller than one file never gives space back;
// a smaller file lets it. Badger refuses a size under 1 MiB or from 2 GiB.
//
// MemTableSize is the size in bytes of one memory table and NumMemtables
// how many Badger keeps before writes wait for a flush. Zero keeps
// Badger's defaults of 64 MiB and 5. Together they bound the memory the
// open store holds for writes not yet in the tables (MemTableSize times
// NumMemtables at most). A smaller memory table also makes smaller
// transactions: Badger limits a transaction to 15 percent of it (Tx.Fits
// follows), and refuses a ValueThreshold above that limit.
type Options struct {
	Location         string `json:"location"`
	Application      string `json:"application"`
	Component        string `json:"component"`
	IndexCacheSize   int64  `json:"index_cache_size"`
	BlockCacheSize   int64  `json:"block_cache_size"`
	SyncWrites       bool   `json:"sync_writes"`
	ValueThreshold   int64  `json:"value_threshold"`
	ValueLogFileSize int64  `json:"value_log_file_size"`
	MemTableSize     int64  `json:"mem_table_size"`
	NumMemtables     int    `json:"num_memtables"`
	Logger           Logger `json:"-"`
}

// BadgerLogger adapts a Logger to badger's Logger interface.
type BadgerLogger struct {
	logger Logger
}

// NewBadgerLogger creates a new badger-compatible logger.
func NewBadgerLogger(l Logger) *BadgerLogger {
	return &BadgerLogger{logger: l}
}

// Errorf implements badger.Logger.
func (bl *BadgerLogger) Errorf(format string, args ...interface{}) {
	bl.logger.Error(fmt.Sprintf(format, args...))
}

// Warningf implements badger.Logger.
func (bl *BadgerLogger) Warningf(format string, args ...interface{}) {
	bl.logger.Warn(fmt.Sprintf(format, args...))
}

// Infof implements badger.Logger.
func (bl *BadgerLogger) Infof(format string, args ...interface{}) {
	bl.logger.Info(fmt.Sprintf(format, args...))
}

// Debugf implements badger.Logger.
func (bl *BadgerLogger) Debugf(format string, args ...interface{}) {
	bl.logger.Debug(fmt.Sprintf(format, args...))
}

// zerologAdapter satisfies Logger with a zerolog.Logger.
type zerologAdapter struct {
	l zerolog.Logger
}

func (z zerologAdapter) Debug(msg string) { z.l.Debug().Msg(msg) }
func (z zerologAdapter) Info(msg string)  { z.l.Info().Msg(msg) }
func (z zerologAdapter) Warn(msg string)  { z.l.Warn().Msg(msg) }
func (z zerologAdapter) Error(msg string) { z.l.Error().Msg(msg) }

// NewZerologLogger wraps a zerolog.Logger as a store Logger.
func NewZerologLogger(l zerolog.Logger) Logger {
	return zerologAdapter{l: l}
}

func defaultLogger(application, component string) Logger {
	l := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339}).
		Level(zerolog.InfoLevel).
		With().Timestamp().
		Str("application", application).
		Str("component", component).
		Logger()
	return zerologAdapter{l: l}
}

// NewStore opens (creating if needed) the BadgerDB at options.Location.
func NewStore(options *Options) (*Store, error) {
	logger := storeLogger(options)
	return openStore(options, logger, badgerOptions(options, logger))
}

func storeLogger(options *Options) Logger {
	if options.Logger != nil {
		return options.Logger
	}
	return defaultLogger(options.Application, options.Component)
}

// badgerOptions turns options into Badger's.
func badgerOptions(options *Options, logger Logger) badger.Options {
	opts := badger.DefaultOptions(options.Location)
	opts.Dir = options.Location
	opts.ValueDir = opts.Dir
	opts.Logger = NewBadgerLogger(logger)
	if options.IndexCacheSize > 0 {
		opts.IndexCacheSize = options.IndexCacheSize
	}
	if options.BlockCacheSize > 0 {
		opts.BlockCacheSize = options.BlockCacheSize
	}
	opts.SyncWrites = options.SyncWrites
	if options.ValueThreshold > 0 {
		opts.ValueThreshold = options.ValueThreshold
	}
	if options.ValueLogFileSize > 0 {
		opts.ValueLogFileSize = options.ValueLogFileSize
	}
	if options.MemTableSize > 0 {
		opts.MemTableSize = options.MemTableSize
	}
	if options.NumMemtables > 0 {
		opts.NumMemtables = options.NumMemtables
	}
	return opts
}

func openStore(options *Options, logger Logger, opts badger.Options) (*Store, error) {
	store := Store{Logger: logger}
	db, err := badger.Open(opts)
	if err != nil {
		return &store, err
	}
	store.DB = db
	store.Location = options.Location
	store.valueThreshold = db.Opts().ValueThreshold
	store.noteReplayed()
	return &store, nil
}

// ErrTxnTooBig is returned by the Put or Delete that takes a transaction
// past Badger's limits on the entries or bytes of one transaction. It is
// badger.ErrTxnTooBig: errors.Is matches either.
var ErrTxnTooBig = badger.ErrTxnTooBig

// EntrySize is what one write counts against a transaction's byte limit,
// by Badger's own estimate under this store's value threshold: a Put of
// key with an n-byte value, or with n = 0 a Delete of key. A value at or
// above the threshold counts as a pointer into the value log. Sum it over
// the writes still to come and ask Tx.Fits.
func (store *Store) EntrySize(key string, n int) int64 {
	threshold := store.valueThreshold
	if threshold == 0 {
		threshold = store.DB.Opts().ValueThreshold
	}
	// Badger counts the key, the value or a 12-byte value pointer, two
	// meta bytes and ten for the version it adds to the key.
	size := int64(len(key)) + 2 + 10
	if int64(n) < threshold {
		return size + int64(n)
	}
	return size + 12
}

// Close releases every open Sequence and closes the underlying database.
func (store *Store) Close() error {
	seqErr := store.releaseSequences()
	return errors.Join(seqErr, store.DB.Close())
}

// GetKeyExists reports whether the raw value stored at key is "true". A missing
// key reports false with no error; any other error (I/O failure, closed DB) is
// returned so callers can distinguish "absent" from "could not read".
func (store *Store) GetKeyExists(key string) (bool, error) {
	i, err := store.GetOneRaw(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return i == "true", nil
}

// PutOne stores obj as JSON under key.
func (store *Store) PutOne(key string, obj interface{}) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		value, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		return txn.Set([]byte(key), value)
	})
}

// PutOneWithTTL stores obj as JSON under key with an expiry.
func (store *Store) PutOneWithTTL(key string, obj interface{}, ttl time.Duration) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		value, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		e := badger.NewEntry([]byte(key), value).WithTTL(ttl)
		return txn.SetEntry(e)
	})
}

// PutOneWithTTLAndMeta stores obj with an expiry and a user meta byte.
func (store *Store) PutOneWithTTLAndMeta(key string, obj interface{}, ttl time.Duration, meta byte) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		value, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		e := badger.NewEntry([]byte(key), value).WithMeta(meta).WithTTL(ttl)
		return txn.SetEntry(e)
	})
}

// PutOneRaw stores a string value verbatim.
func (store *Store) PutOneRaw(key string, obj string) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		return txn.Set([]byte(key), []byte(obj))
	})
}

// PutOneRawWithTTL stores a string value verbatim with an expiry.
func (store *Store) PutOneRawWithTTL(key string, obj string, ttl time.Duration) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		e := badger.NewEntry([]byte(key), []byte(obj)).WithTTL(ttl)
		return txn.SetEntry(e)
	})
}

// PutOneRawWithTTLAndMeta stores a string value verbatim with an expiry and meta byte.
func (store *Store) PutOneRawWithTTLAndMeta(key string, obj string, ttl time.Duration, meta byte) error {
	store.putOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		e := badger.NewEntry([]byte(key), []byte(obj)).WithMeta(meta).WithTTL(ttl)
		return txn.SetEntry(e)
	})
}

// PutSlice stores every element of objs under "prefix:<id>", where id is the
// gjson path of the element's identifier field.
func (store *Store) PutSlice(prefix string, id string, objs interface{}) error {
	store.putOps.Add(1)
	wb := store.DB.NewWriteBatch()
	defer wb.Cancel()
	switch reflect.TypeOf(objs).Kind() {
	case reflect.Slice:
		s := reflect.ValueOf(objs)
		for i := 0; i < s.Len(); i++ {
			obj := s.Index(i).Interface()
			value, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			result := gjson.GetBytes(value, id)
			// Without a value at the id path every such element would be stored
			// under the same "prefix:" key and silently overwrite the others.
			if !result.Exists() || result.String() == "" {
				return fmt.Errorf("store: element %d has no value at id path %q", i, id)
			}
			err = wb.Set([]byte(fmt.Sprintf("%s:%s", prefix, result.String())), value)
			if err != nil {
				return err
			}
		}
	default:
		return errors.New("did not detect the type")
	}
	if err := wb.Flush(); err != nil {
		return err
	}
	store.noteBatch(int64(reflect.ValueOf(objs).Len()))
	return nil
}

// PutJSONPipe reads a JSON array of objects from stream and stores each under
// "prefix:<uuid>". Objects without a uuid field are skipped and logged.
func (store *Store) PutJSONPipe(prefix string, stream *io.PipeReader) error {
	return store.PutStream(prefix, stream)
}

// PutStream reads a JSON array of objects from r and stores each under
// "prefix:<uuid>". The reader is typically an http.Response.Body. A malformed
// stream returns an error; individual objects that fail to store are logged
// and skipped.
func (store *Store) PutStream(prefix string, r io.Reader) error {
	decoder := json.NewDecoder(r)
	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("reading opening token %v: %w", token, err)
	}
	// A single WriteBatch amortizes commits across all objects instead of
	// opening one transaction per object, which is far faster for bulk ingest.
	wb := store.DB.NewWriteBatch()
	defer wb.Cancel()
	var written int64
	for decoder.More() {
		var obj interface{}
		err := decoder.Decode(&obj)
		if err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("decoding stream object: %w", err)
		}
		objMap, ok := obj.(map[string]interface{})
		if !ok {
			store.Logger.Error("PutStream: object is not a JSON object; skipping")
			continue
		}
		uuid, ok := objMap["uuid"]
		if !ok {
			store.Logger.Error("PutStream: object has no uuid field; skipping")
			continue
		}
		value, err := json.Marshal(obj)
		if err != nil {
			store.Logger.Error(fmt.Sprintf("PutStream: error marshaling object: %v", err))
			continue
		}
		if err := wb.Set([]byte(fmt.Sprintf("%s:%s", prefix, uuid)), value); err != nil {
			return fmt.Errorf("PutStream: error writing object: %w", err)
		}
		written++
	}
	token, err = decoder.Token()
	if err != nil {
		return fmt.Errorf("reading closing token %v: %w", token, err)
	}
	if err := wb.Flush(); err != nil {
		return err
	}
	store.noteBatch(written)
	return nil
}

// Filter matches documents whose gjson Path evaluates to Value.
type Filter struct {
	Path  string `json:"path"`
	Value string `json:"value"`
}

// TimeRange bounds a query by the start and end times a key carries as
// milliseconds, in the two segments after its prefix:
// "prefix:startMillis:endMillis", or account-scoped
// "accountID:prefix:startMillis:endMillis". A key matches when its start is
// not before Start and its end is not after End; a zero Start or End is no
// bound. Every query method honors it: GetWithQuery, the streams, the counts
// and their scoped forms. A key without those segments never matches.
type TimeRange struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// Query describes a prefix scan with optional filters and paging.
type Query struct {
	Prefix    string    `json:"prefix"`
	Filters   []*Filter `json:"filters"`
	Limit     int       `json:"limit"`
	Offset    int       `json:"offset"`
	TimeRange TimeRange `json:"time_range"`
}

// sliceAppender decodes JSON values one at a time and appends them to a
// caller-supplied pointer-to-slice. It avoids concatenating the entire result
// set into a single JSON buffer (roughly halving peak memory for large scans)
// and decodes each value independently, so one malformed or non-JSON value is
// reported precisely rather than corrupting the whole batch.
type sliceAppender struct {
	slice    reflect.Value
	elemType reflect.Type
}

func newSliceAppender(v interface{}) (*sliceAppender, error) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Ptr || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return nil, errors.New("store: destination must be a non-nil pointer to a slice")
	}
	slice := rv.Elem()
	return &sliceAppender{slice: slice, elemType: slice.Type().Elem()}, nil
}

func (a *sliceAppender) append(raw []byte) error {
	elemPtr := reflect.New(a.elemType)
	if err := json.Unmarshal(raw, elemPtr.Interface()); err != nil {
		return err
	}
	a.slice.Set(reflect.Append(a.slice, elemPtr.Elem()))
	return nil
}

// Get unmarshals every value under prefix into v, which must be a pointer to
// a slice.
func (store *Store) Get(prefix string, v interface{}) error {
	appender, err := newSliceAppender(v)
	if err != nil {
		return err
	}
	return store.DB.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		p := []byte(prefix)
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			val, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			if err := appender.append(val); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetWithQuery unmarshals every value under query.Prefix that matches all of
// query.Filters (and the time range, if set) into v, honoring query.Offset and
// query.Limit for pagination.
func (store *Store) GetWithQuery(query *Query, v interface{}) error {
	return store.getWithQuery(query, v, globalTimeField)
}

// getWithQuery is GetWithQuery with the key segment a time range starts at.
func (store *Store) getWithQuery(query *Query, v interface{}, timeField int) error {
	appender, err := newSliceAppender(v)
	if err != nil {
		return err
	}
	return store.DB.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		p := []byte(query.Prefix)
		matched := 0
		skipped := 0
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			item := it.Item()
			if (query.TimeRange != TimeRange{}) && !inTimeRange(string(item.Key()), query.TimeRange, timeField) {
				continue
			}
			// Peek the value to evaluate filters without copying rejected values.
			var matches bool
			if err := item.Value(func(val []byte) error {
				matches = matchesFilters(val, query.Filters)
				return nil
			}); err != nil {
				return err
			}
			if !matches {
				continue
			}
			if query.Offset > 0 && skipped < query.Offset {
				skipped++
				continue
			}
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if err := appender.append(val); err != nil {
				return err
			}
			matched++
			if query.Limit > 0 && matched >= query.Limit {
				break
			}
		}
		return nil
	})
}

// GetByMeta unmarshals every value whose user meta byte equals meta into v.
func (store *Store) GetByMeta(meta byte, v interface{}) error {
	return store.DB.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		objs := make([]byte, 0)
		num := 0
		for it.Rewind(); it.Valid(); it.Next() {
			if it.Item().UserMeta() == meta {
				if num == 0 {
					objs = append(objs, []byte("[")...)
				}
				num++
				item := it.Item()
				val, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				objs = append(objs, val...)
				objs = append(objs, []byte(",")...)
			}
		}
		if num != 0 {
			objs = objs[:len(objs)-len([]byte(","))]
			objs = append(objs, []byte("]")...)
			return json.Unmarshal(objs, v)
		}
		return nil
	})
}

// GetStream writes a JSON array of matching values to w on a goroutine that
// is tracked by wg. Query.Prefix is scanned as "prefix:". Filters, the time
// range, Offset and Limit are honored.
func (store *Store) GetStream(w io.Writer, wg *sync.WaitGroup, query *Query) {
	store.getStream(w, wg, query, globalTimeField)
}

// getStream is GetStream with the key segment a time range starts at.
func (store *Store) getStream(w io.Writer, wg *sync.WaitGroup, query *Query, timeField int) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := store.DB.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			prefix := []byte(fmt.Sprintf("%s:", query.Prefix))
			ranged := query.TimeRange != TimeRange{}
			written := 0
			skipped := 0
			write := func(b []byte) error {
				_, err := w.Write(b)
				return err
			}
			if err := write([]byte("[")); err != nil {
				return err
			}
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				item := it.Item()
				if ranged && !inTimeRange(string(item.Key()), query.TimeRange, timeField) {
					continue
				}
				val, err := item.ValueCopy(nil)
				if err != nil {
					// The array is already open; close it so the client at
					// least receives valid JSON, but surface the error to the log.
					_ = write([]byte("]"))
					return err
				}
				if !matchesFilters(val, query.Filters) {
					continue
				}
				if query.Offset > 0 && skipped < query.Offset {
					skipped++
					continue
				}
				if written != 0 {
					if err := write([]byte(",")); err != nil {
						return err
					}
				}
				if err := write(val); err != nil {
					return err
				}
				written++
				if query.Limit > 0 && written >= query.Limit {
					break
				}
			}
			return write([]byte("]"))
		})
		if err != nil {
			store.Logger.Error(fmt.Sprintf("GetStream error: %v", err))
		}
	}()
}

// GetStreamProjected streams a JSON array of transformed values under
// "query.Prefix:" to w on a goroutine tracked by wg, mirroring GetStream but
// applying transform to each stored value before writing. transform returns the
// bytes to emit and whether to include the item (false skips it) -- typically a
// projection to a few fields (for example map markers: id/lat/lon) so the wire
// payload is a fraction of the full documents. Emitted bytes must be valid
// JSON. Filters, the time range, Offset, and Limit are honored as in GetStream.
//
// This uses a single iterator deliberately: benchmarks showed Badger's parallel
// Stream framework is slower and allocates ~20x more memory for prefix scans of
// our size (it targets full-DB backup across many SSTables), so the lean
// single-iterator scan wins here.
func (store *Store) GetStreamProjected(w io.Writer, wg *sync.WaitGroup, query *Query, transform func(value []byte) ([]byte, bool)) {
	store.getStreamProjected(w, wg, query, transform, globalTimeField)
}

// getStreamProjected is GetStreamProjected with the key segment a time range
// starts at.
func (store *Store) getStreamProjected(w io.Writer, wg *sync.WaitGroup, query *Query, transform func(value []byte) ([]byte, bool), timeField int) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := store.DB.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			prefix := []byte(fmt.Sprintf("%s:", query.Prefix))
			ranged := query.TimeRange != TimeRange{}
			written := 0
			skipped := 0
			write := func(b []byte) error {
				_, err := w.Write(b)
				return err
			}
			if err := write([]byte("[")); err != nil {
				return err
			}
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				item := it.Item()
				if ranged && !inTimeRange(string(item.Key()), query.TimeRange, timeField) {
					continue
				}
				val, err := item.ValueCopy(nil)
				if err != nil {
					_ = write([]byte("]"))
					return err
				}
				if !matchesFilters(val, query.Filters) {
					continue
				}
				out, include := val, true
				if transform != nil {
					out, include = transform(val)
				}
				if !include {
					continue
				}
				if query.Offset > 0 && skipped < query.Offset {
					skipped++
					continue
				}
				if written != 0 {
					if err := write([]byte(",")); err != nil {
						return err
					}
				}
				if err := write(out); err != nil {
					return err
				}
				written++
				if query.Limit > 0 && written >= query.Limit {
					break
				}
			}
			return write([]byte("]"))
		})
		if err != nil {
			store.Logger.Error(fmt.Sprintf("GetStreamProjected error: %v", err))
		}
	}()
}

// GetScopedStreamProjected streams an account-scoped prefix with a projection.
// See GetStreamProjected. An account ID or prefix that is empty or contains
// ':' is refused as in GetScopedStream.
func (store *Store) GetScopedStreamProjected(w io.Writer, wg *sync.WaitGroup, accountID string, query *Query, transform func(value []byte) ([]byte, bool)) {
	if !validScopeComponent(accountID) || !validScopeComponent(query.Prefix) {
		store.refuseStream(w, wg, "GetScopedStreamProjected")
		return
	}
	store.getStreamProjected(w, wg, scopedQueryNoTrailingColon(accountID, query), transform, scopedTimeField)
}

// GetCount returns the number of values under "prefix:" matching the filters
// and the time range. Offset and Limit do not apply to a count.
func (store *Store) GetCount(query *Query) (int, error) {
	return store.getCount(query, globalTimeField)
}

// getCount is GetCount with the key segment a time range starts at.
func (store *Store) getCount(query *Query, timeField int) (int, error) {
	count := 0
	err := store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = len(query.Filters) > 0
		it := txn.NewIterator(opts)
		defer it.Close()
		prefix := []byte(fmt.Sprintf("%s:", query.Prefix))
		ranged := query.TimeRange != TimeRange{}
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if ranged && !inTimeRange(string(it.Item().Key()), query.TimeRange, timeField) {
				continue
			}
			if len(query.Filters) == 0 {
				count++
				continue
			}
			val, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			if matchesFilters(val, query.Filters) {
				count++
			}
		}
		return nil
	})
	return count, err
}

// GetOne unmarshals the value at key into obj.
func (store *Store) GetOne(key string, obj interface{}) error {
	store.getOps.Add(1)
	return store.DB.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		return json.Unmarshal(val, obj)
	})
}

// GetOneRaw returns the value at key as a string.
func (store *Store) GetOneRaw(key string) (string, error) {
	store.getOps.Add(1)
	var result string
	err := store.DB.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		result = string(val)
		return nil
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

// GetOneByFilter unmarshals the first value under "prefix:" matching all
// filters into obj. obj is left untouched when nothing matches.
func (store *Store) GetOneByFilter(prefix string, filters *[]Filter, obj interface{}) error {
	return store.DB.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		p := []byte(fmt.Sprintf("%s:", prefix))
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			val, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			matches := 0
			for _, filter := range *filters {
				if gjson.GetBytes(val, filter.Path).String() == filter.Value {
					matches++
				}
			}
			if matches == len(*filters) {
				return json.Unmarshal(val, obj)
			}
		}
		return nil
	})
}

// GetOneByFilterRaw returns the first raw value under "prefix:" matching filter.
func (store *Store) GetOneByFilterRaw(prefix string, filter Filter) (string, error) {
	var result string
	err := store.DB.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		p := []byte(fmt.Sprintf("%s:", prefix))
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			val, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			if gjson.GetBytes(val, filter.Path).String() == filter.Value {
				result = string(val)
				break
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

// DeleteByPrefix deletes every key under prefix. Keys are collected in a read
// transaction first, then deleted, to avoid iterating while mutating.
func (store *Store) DeleteByPrefix(prefix string) error {
	store.deleteOps.Add(1)
	var keysForDelete [][]byte
	err := store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		p := []byte(prefix)
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			keysForDelete = append(keysForDelete, it.Item().KeyCopy(nil))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(keysForDelete) > 0 {
		return store.DeleteKeys(keysForDelete)
	}
	return nil
}

// DeleteKeys deletes the given keys, committing and starting a new
// transaction whenever badger reports ErrTxnTooBig.
func (store *Store) DeleteKeys(keysForDelete [][]byte) error {
	txn := store.DB.NewTransaction(true)
	// Discard whatever transaction is current when we return. Assigning txn to
	// a fresh transaction below and discarding via the closure ensures the
	// replacement transaction is cleaned up too, not just the first one.
	defer func() { txn.Discard() }()
	var keys keySet // the keys txn deletes; a key named twice commits once
	for _, key := range keysForDelete {
		err := txn.Delete(key)
		if err == badger.ErrTxnTooBig {
			store.Logger.Info("got badger.ErrTxnTooBig - committing and creating new transaction")
			if err := store.commit(txn, keys.len()); err != nil {
				return err
			}
			txn = store.DB.NewTransaction(true)
			keys = keySet{}
			err = txn.Delete(key)
		}
		if err != nil {
			return err
		}
		keys.addBytes(key)
	}
	return store.commit(txn, keys.len())
}

// DeleteByMeta deletes every key whose user meta byte equals meta, then runs
// value-log garbage collection.
func (store *Store) DeleteByMeta(meta byte) error {
	var keysForDelete [][]byte
	err := store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if it.Item().UserMeta() == meta {
				keysForDelete = append(keysForDelete, it.Item().KeyCopy(nil))
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(keysForDelete) > 0 {
		if err := store.DeleteKeys(keysForDelete); err != nil {
			return err
		}
	}
	return store.GarbageCollection()
}

// DeleteOneByKey deletes a single key.
func (store *Store) DeleteOneByKey(key string) error {
	store.deleteOps.Add(1)
	return store.updateOne(func(txn *badger.Txn) error {
		return txn.Delete([]byte(key))
	})
}

// GarbageCollection runs one round of value-log GC. Badger's "nothing to
// rewrite" result is not an error and is not reported as one.
func (store *Store) GarbageCollection() error {
	err := store.DB.RunValueLogGC(0.5)
	if errors.Is(err, badger.ErrNoRewrite) {
		return nil
	}
	return err
}

// StartGC runs value-log garbage collection on the given interval until ctx is
// cancelled or the store is closed, returning immediately (GC runs on its own
// goroutine). Badger only reclaims value-log space when RunValueLogGC is
// called, so a long-running service whose values reach the value log (see
// Options.ValueThreshold) should start this once after opening the store.
// Each tick runs GC repeatedly until badger reports nothing left to rewrite.
//
// A value-log file is rewritten once at least half of it is overwritten or
// deleted data that compaction has found, and never while it is the file
// being written to, so the value log can stay up to about twice its live
// data between collections.
func (store *Store) StartGC(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if store.DB.IsClosed() {
					return
				}
				store.collectValueLog(ctx)
			}
		}
	}()
}

// collectValueLog runs value-log GC until there is nothing left to rewrite,
// ctx ends or the store closes.
func (store *Store) collectValueLog(ctx context.Context) {
	for ctx.Err() == nil {
		err := store.DB.RunValueLogGC(0.5)
		switch {
		case err == nil:
			continue // reclaimed a file; keep going
		case errors.Is(err, badger.ErrNoRewrite):
		case errors.Is(err, badger.ErrRejected):
			// Another collection is running, or the store is closing.
		default:
			store.Logger.Warn("store: value-log GC error: " + err.Error())
		}
		return
	}
}

// GetMetrics returns basic size metrics. Prefer CollectMetrics.
func (store *Store) GetMetrics() *Metrics {
	return NewMetrics(store.DB)
}

func matchesFilters(val []byte, filters []*Filter) bool {
	for _, filter := range filters {
		if gjson.GetBytes(val, filter.Path).String() != filter.Value {
			return false
		}
	}
	return true
}

// The segment of a key a time range starts at: its start time, with its end
// time in the next one. A global key is "prefix:startMillis:endMillis"; an
// account-scoped one has the account ID in front.
const (
	globalTimeField = 1
	scopedTimeField = 2
)

// inTimeRange reports whether the times a key carries fall inside timeRange:
// its start not before the range's Start, its end not after the range's End.
// first is the segment the key's start time is in (globalTimeField or
// scopedTimeField). A bound whose segment is missing or is not a number
// refuses the key.
func inTimeRange(key string, timeRange TimeRange, first int) bool {
	kfields := strings.Split(key, ":")
	parse := func(i int) (time.Time, bool) {
		if i >= len(kfields) {
			return time.Time{}, false
		}
		ms, err := strconv.ParseInt(kfields[i], 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		return time.UnixMilli(ms), true
	}
	hasStart := timeRange.Start != time.Time{}
	hasEnd := timeRange.End != time.Time{}
	if hasStart {
		startTime, ok := parse(first)
		if !ok || startTime.Before(timeRange.Start) {
			return false
		}
	}
	if hasEnd {
		endTime, ok := parse(first + 1)
		if !ok || endTime.After(timeRange.End) {
			return false
		}
	}
	return hasStart || hasEnd
}

// validScopeComponent reports whether s is safe to use as an account ID or
// prefix in a scoped key. These must not contain ':' because that delimiter
// separates the {accountID}:{prefix}:{key} segments; a colon in either would
// shift the segment boundaries and could cross a tenant scope. The trailing key
// segment may contain colons (time-series keys use "lat:lon:ts"), so only the
// account ID and prefix are validated.
func validScopeComponent(s string) bool {
	return s != "" && !strings.Contains(s, ":")
}

// errInvalidScope is returned when an account ID or prefix is empty or contains
// a ':' delimiter.
var errInvalidScope = errors.New("store: account ID and prefix must be non-empty and contain no ':'")

// ScopedKey builds an account-scoped key: {accountID}:{prefix}:{key}
func ScopedKey(accountID, prefix, key string) string {
	return fmt.Sprintf("%s:%s:%s", accountID, prefix, key)
}

// ScopedPrefix builds an account-scoped prefix for scanning: {accountID}:{prefix}:
func ScopedPrefix(accountID, prefix string) string {
	return fmt.Sprintf("%s:%s:", accountID, prefix)
}

// PutScoped stores a value with an account-scoped key.
func (store *Store) PutScoped(accountID, prefix, key string, obj interface{}) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.PutOne(ScopedKey(accountID, prefix, key), obj)
}

// PutScopedWithTTL stores a value with an account-scoped key and TTL.
func (store *Store) PutScopedWithTTL(accountID, prefix, key string, obj interface{}, ttl time.Duration) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.PutOneWithTTL(ScopedKey(accountID, prefix, key), obj, ttl)
}

// GetScoped retrieves a value by account-scoped key.
func (store *Store) GetScoped(accountID, prefix, key string, obj interface{}) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.GetOne(ScopedKey(accountID, prefix, key), obj)
}

// DeleteScoped deletes a value by account-scoped key.
func (store *Store) DeleteScoped(accountID, prefix, key string) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.DeleteOneByKey(ScopedKey(accountID, prefix, key))
}

// ListScoped returns all values for an account-scoped prefix.
func (store *Store) ListScoped(accountID, prefix string, v interface{}) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.Get(ScopedPrefix(accountID, prefix), v)
}

// ListScopedWithQuery returns values for an account-scoped prefix with query filters.
func (store *Store) ListScopedWithQuery(accountID string, query *Query, v interface{}) error {
	if !validScopeComponent(accountID) || !validScopeComponent(query.Prefix) {
		return errInvalidScope
	}
	scopedQuery := &Query{
		Prefix:    ScopedPrefix(accountID, query.Prefix),
		Filters:   query.Filters,
		Limit:     query.Limit,
		Offset:    query.Offset,
		TimeRange: query.TimeRange,
	}
	return store.getWithQuery(scopedQuery, v, scopedTimeField)
}

// GetScopedStream streams values for an account-scoped prefix. An account ID
// or prefix that is empty or contains ':' is refused like every other scoped
// method refuses it, but a stream returns nothing: the reader gets an empty
// array and the error goes to the log.
func (store *Store) GetScopedStream(w io.Writer, wg *sync.WaitGroup, accountID string, query *Query) {
	if !validScopeComponent(accountID) || !validScopeComponent(query.Prefix) {
		store.refuseStream(w, wg, "GetScopedStream")
		return
	}
	store.getStream(w, wg, scopedQueryNoTrailingColon(accountID, query), scopedTimeField)
}

// refuseStream answers a scoped stream whose account ID or prefix is not
// valid, without reading a key: an empty JSON array on the goroutine wg
// tracks, as a stream that matched nothing would write, and errInvalidScope
// in the log.
func (store *Store) refuseStream(w io.Writer, wg *sync.WaitGroup, method string) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = w.Write([]byte("[]"))
		store.Logger.Error(fmt.Sprintf("%s error: %v", method, errInvalidScope))
	}()
}

// GetScopedCount returns the count of items for an account-scoped prefix.
func (store *Store) GetScopedCount(accountID string, query *Query) (int, error) {
	if !validScopeComponent(accountID) || !validScopeComponent(query.Prefix) {
		return 0, errInvalidScope
	}
	return store.getCount(scopedQueryNoTrailingColon(accountID, query), scopedTimeField)
}

// DeleteScopedByPrefix deletes all values for an account-scoped prefix.
func (store *Store) DeleteScopedByPrefix(accountID, prefix string) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.DeleteByPrefix(ScopedPrefix(accountID, prefix))
}

// GetScopedByFilter retrieves a single value by account-scoped prefix and filters.
func (store *Store) GetScopedByFilter(accountID, prefix string, filters *[]Filter, obj interface{}) error {
	if !validScopeComponent(accountID) || !validScopeComponent(prefix) {
		return errInvalidScope
	}
	return store.GetOneByFilter(fmt.Sprintf("%s:%s", accountID, prefix), filters, obj)
}

// GetStream and GetCount append ":" themselves, so the scoped prefix they
// receive must not already end with one.
func scopedQueryNoTrailingColon(accountID string, query *Query) *Query {
	return &Query{
		Prefix:    fmt.Sprintf("%s:%s", accountID, query.Prefix),
		Filters:   query.Filters,
		Limit:     query.Limit,
		Offset:    query.Offset,
		TimeRange: query.TimeRange,
	}
}
