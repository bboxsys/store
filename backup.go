package store

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// A backup is Badger's backup stream inside a frame that lets Load tell a
// whole backup from a short or damaged one. Badger's own stream is a run of
// length-prefixed lists with no header, checksum or end marker: cut between
// two lists it loads as a complete, smaller backup, and a damaged length
// makes badger.DB.Load panic or allocate whatever the length says.
//
//	header   backupMagic
//	block    length n, 4 bytes big-endian, 1 <= n <= backupBlockSize
//	         n bytes of Badger's backup stream
//	         CRC-32C, 4 bytes big-endian
//	         ... repeated ...
//	end      a zero length, 4 bytes
//	         the number of stream bytes in all blocks, 8 bytes big-endian
//	         CRC-32C, 4 bytes big-endian
//
// Each CRC covers every length, stream and count byte from the end of the
// header up to itself, so a block that is damaged, missing, repeated or out
// of place fails its check before any of it reaches Badger.
//
// The layout is a contract with every backup already written. A change to
// it needs a new version in backupMagic, and Load must go on reading the
// old one.
const (
	backupMagic      = "bboxsys/store backup v1\n"
	backupBlockSize  = 1 << 20
	backupFrameBytes = 8  // a block's length and CRC
	backupEndBytes   = 16 // the end marker

	// backupListBytes is the size at which a list of Badger's backup
	// stream is ended, by BackupCounted as it reads and by Load as it hands
	// a backup to Badger. One key's versions are never split, so a list can
	// be longer.
	backupListBytes = 1 << 20
	// backupLists is how many list buffers BackupCounted reuses between
	// its read and its writer, and backupInFlight how many bytes of lists
	// it lets the read get ahead of the writer: more only for one list
	// alone, which a key whose versions are larger needs.
	backupLists    = 8
	backupInFlight = 8 << 20

	// loadGroupBytes is how much of a backup Load hands Badger before it
	// waits for those writes to be done, by the weight of the entries;
	// loadEntryBytes is what an entry weighs on top of its encoded size.
	loadGroupBytes = 32 << 20
	loadEntryBytes = 512
	// loadPendingWrites is how many write batches Badger's load keeps in
	// flight within one group.
	loadPendingWrites = 16
)

var backupCRC = crc32.MakeTable(crc32.Castagnoli)

// ErrNotEmpty is returned by Load on a store that already holds keys.
var ErrNotEmpty = errors.New("store: load needs an empty store")

// ErrInvalidBackup is returned by Load, wrapped with the reason, when its
// input is not a backup written by Backup, ends before the backup does, or
// is damaged.
var ErrInvalidBackup = errors.New("store: invalid backup")

// BackupCounts is what one backup holds, counted from its own snapshot as
// it is written.
type BackupCounts struct {
	// Keys is the number of live keys: those whose newest version in the
	// snapshot is neither deleted nor expired.
	Keys int64 `json:"keys"`
	// Durable is the number of live keys with no expiry. A store loaded
	// from the backup holds exactly this many keys without an expiry; the
	// others may expire before they are read.
	Durable int64 `json:"durable"`
	// Bytes is the number of bytes of Badger's backup stream inside the
	// frame.
	Bytes int64 `json:"bytes"`
}

// Backup writes every key in the store to w, for Load to read into a new
// store. It is BackupCounted with the counts dropped.
func (store *Store) Backup(w io.Writer) error {
	_, err := store.BackupCounted(w)
	return err
}

// BackupCounted writes every key in the store to w, for Load to read into a
// new store, and returns what it wrote. It may run on an open store while
// other goroutines read and write.
//
// The backup is one snapshot, taken as it starts: it reads through a
// single read transaction, so a transaction that commits meanwhile is in
// the backup whole or not at all, and the counts are of that snapshot, not
// of the store before or after. The snapshot is of the whole database, not
// of the prefixes read as JSON: raw and binary values, sequence leases,
// TTLs and user meta bytes are all in it. A key deleted or expired before
// the snapshot is not restored.
//
// The backup is not compressed and w is written in blocks of about 1 MiB;
// wrap w to compress or encrypt. BackupCounted reads on a goroutine of its
// own while it writes, with at most about 8 MiB read and not yet written,
// whatever the size of the store: a slow w holds the read back. One key's
// versions are never split, so a key larger than that is held alone, and
// while w takes it the read holds the next: the bound is the larger of
// about 8 MiB and twice the largest key's versions. Overwritten values that
// Badger has not compacted away yet are written too, so a backup can be
// larger than the live data. When BackupCounted returns an error, what w
// received is not a backup and Load refuses it, and the counts are zero. It
// holds its read transaction until it returns, so a slow w delays the
// reclaiming of overwritten data for that long and nothing else. On a
// closed store it returns badger.ErrDBClosed.
//
// The format is the store's own, around Badger's backup stream: Load reads
// it, the badger command-line tool does not.
func (store *Store) BackupCounted(w io.Writer) (BackupCounts, error) {
	if store.DB.IsClosed() {
		return BackupCounts{}, badger.ErrDBClosed
	}
	started := time.Now()
	bw := newBackupWriter(w)
	if err := bw.begin(); err != nil {
		return BackupCounts{}, fmt.Errorf("store: backup: %w", err)
	}
	counts, err := store.writeStream(bw)
	if err != nil {
		return BackupCounts{}, fmt.Errorf("store: backup: %w", err)
	}
	if err := bw.end(); err != nil {
		return BackupCounts{}, fmt.Errorf("store: backup: %w", err)
	}
	counts.Bytes = int64(bw.total)
	store.Logger.Info(fmt.Sprintf("store: backup of %d keys in %d bytes written in %s",
		counts.Keys, bw.written, time.Since(started).Round(time.Millisecond)))
	return counts, nil
}

// errUnreadValue is a value Badger could not read.
var errUnreadValue = errors.New("the value log does not hold it")

// errBackupStopped ends the read of a backup whose writer failed.
var errBackupStopped = errors.New("store: backup: stopped")

// writeStream writes Badger's backup stream of the store to bw: the read
// on a goroutine of its own, through one read transaction, and the writes
// to bw on this one, with at most backupInFlight bytes of lists between
// the two, or one list alone. A slow bw holds the read back.
func (store *Store) writeStream(bw *backupWriter) (BackupCounts, error) {
	free := make(chan []byte, backupLists)
	for range backupLists {
		free <- nil
	}
	full := make(chan []byte, backupLists)
	stop := make(chan struct{})
	budget := newByteBudget(backupInFlight)

	var counts BackupCounts
	var readErr error
	go func() {
		defer close(full)
		counts, readErr = store.readStream(free, full, stop, budget)
	}()

	var writeErr error
	for list := range full {
		if writeErr == nil {
			if _, err := bw.Write(list); err != nil {
				writeErr = err
				close(stop)
			}
		}
		budget.release(int64(len(list)))
		if cap(list) > 2*backupListBytes {
			list = nil // one key's long list: do not keep its memory
		}
		free <- list[:0] // never blocks: there are backupLists lists in all
	}
	if writeErr != nil {
		return BackupCounts{}, writeErr
	}
	if readErr != nil {
		return BackupCounts{}, readErr
	}
	return counts, nil
}

// byteBudget is how many bytes the read of a backup may still send ahead
// of its writer. One goroutine takes from it, another gives back.
type byteBudget struct {
	mu    sync.Mutex
	left  int64
	limit int64
	wake  chan struct{} // a release since the last wait
}

func newByteBudget(limit int64) *byteBudget {
	return &byteBudget{left: limit, limit: limit, wake: make(chan struct{}, 1)}
}

// take waits until n bytes are left, or until nothing is taken, so that a
// list larger than the budget goes alone. It returns errBackupStopped when
// stop is closed first.
func (b *byteBudget) take(n int64, stop <-chan struct{}) error {
	for {
		b.mu.Lock()
		if b.left >= n || b.left == b.limit {
			b.left -= n
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()
		select {
		case <-b.wake:
		case <-stop:
			return errBackupStopped
		}
	}
}

func (b *byteBudget) release(n int64) {
	b.mu.Lock()
	b.left += n
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// readStream reads the store through one read transaction and sends it to
// full as lists of Badger's backup stream, each in a buffer taken from
// free, ended once it holds backupListBytes, and each sent once budget has
// room for it. It counts the live and durable keys of its snapshot. It
// stops when stop is closed.
//
// What it writes for a key is what Badger's Stream.Backup writes: the
// key's versions from the newest down to the first one that is deleted or
// expired, or that discards the versions below it, which is followed by a
// delete marker one version lower. A value Badger cannot read fails the
// backup, where Badger's own stream would write it empty.
func (store *Store) readStream(free <-chan []byte, full chan<- []byte, stop <-chan struct{}, budget *byteBudget) (BackupCounts, error) {
	var counts BackupCounts
	err := store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()

		var list []byte // nil while no buffer is taken
		take := func() error {
			select {
			case list = <-free:
				list = append(list[:0], make([]byte, 8)...) // the list's length
				return nil
			case <-stop:
				return errBackupStopped
			}
		}
		send := func() error {
			binary.LittleEndian.PutUint64(list, uint64(len(list)-8))
			if err := budget.take(int64(len(list)), stop); err != nil {
				return err
			}
			select {
			case full <- list:
				list = nil
				return nil
			case <-stop:
				return errBackupStopped
			}
		}

		var key []byte
		ended := false // the versions left of key are not in the backup
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			if bytes.Equal(item.Key(), key) {
				if ended {
					continue
				}
			} else {
				key = append(key[:0], item.Key()...)
				ended = false
				if !item.IsDeletedOrExpired() {
					counts.Keys++
					if item.ExpiresAt() == 0 {
						counts.Durable++
					}
				}
			}
			if list == nil {
				if err := take(); err != nil {
					return err
				}
			}

			kv := streamKV{
				key:       key,
				userMeta:  item.UserMeta(),
				version:   item.Version(),
				expiresAt: item.ExpiresAt(),
			}
			gone := item.IsDeletedOrExpired()
			if gone && !expired(kv.expiresAt) {
				kv.meta = badgerBitDelete
			}
			discard := item.DiscardEarlierVersions()
			if discard {
				kv.meta |= badgerBitDiscardEarlierVersions
			}
			if gone {
				list = kv.append(list)
			} else if err := item.Value(func(val []byte) error {
				// Badger logs a value it cannot read from the value log
				// and hands out an empty one; only a value kept beside
				// its key can be empty.
				if len(val) == 0 && item.ValueSize() > 0 {
					return errUnreadValue
				}
				kv.value = val
				list = kv.append(list)
				return nil
			}); err != nil {
				return fmt.Errorf("a value could not be read: %w", err)
			}
			if discard {
				marker := streamKV{key: key, version: kv.version - 1, meta: badgerBitDelete, noUserMeta: true}
				list = marker.append(list)
			}
			ended = gone || discard

			if len(list)-8 >= backupListBytes {
				if err := send(); err != nil {
					return err
				}
			}
		}
		if list != nil && len(list) > 8 {
			return send()
		}
		return nil
	})
	return counts, err
}

// expired reports whether a version with this expiry has expired, as
// Badger decides it.
func expired(expiresAt uint64) bool {
	return expiresAt != 0 && expiresAt <= uint64(time.Now().Unix())
}

// Badger's meta bits a backup carries (badger/v4 value.go).
const (
	badgerBitDelete                 byte = 1 << 0
	badgerBitDiscardEarlierVersions byte = 1 << 2
)

// streamKV is one entry of Badger's backup stream: a pb.KV, encoded as
// protobuf by hand so that a list is built in one buffer.
type streamKV struct {
	key, value []byte
	userMeta   byte
	noUserMeta bool // the delete marker below a version that discards: no user meta at all
	version    uint64
	expiresAt  uint64
	meta       byte
}

// append appends kv to list as one element of a KVList's repeated kv
// field (field 1), with the KV's fields in the order and the form
// Badger's Stream.Backup gives them: user meta and meta always one byte,
// an empty value and zero numbers left out.
func (kv streamKV) append(list []byte) []byte {
	size := bytesField(len(kv.key))
	if len(kv.value) > 0 {
		size += bytesField(len(kv.value))
	}
	if !kv.noUserMeta {
		size += bytesField(1)
	}
	if kv.version != 0 {
		size += 1 + uvarintLen(kv.version)
	}
	if kv.expiresAt != 0 {
		size += 1 + uvarintLen(kv.expiresAt)
	}
	size += bytesField(1)

	list = append(list, 1<<3|2)
	list = binary.AppendUvarint(list, uint64(size))
	list = appendBytes(list, 1, kv.key)
	if len(kv.value) > 0 {
		list = appendBytes(list, 2, kv.value)
	}
	if !kv.noUserMeta {
		list = append(list, 3<<3|2, 1, kv.userMeta)
	}
	if kv.version != 0 {
		list = append(list, 4<<3|0)
		list = binary.AppendUvarint(list, kv.version)
	}
	if kv.expiresAt != 0 {
		list = append(list, 5<<3|0)
		list = binary.AppendUvarint(list, kv.expiresAt)
	}
	return append(list, 6<<3|2, 1, kv.meta)
}

// bytesField is the encoded size of a bytes field of n bytes with a
// one-byte tag.
func bytesField(n int) int {
	return 1 + uvarintLen(uint64(n)) + n
}

func appendBytes(b []byte, field byte, v []byte) []byte {
	b = append(b, field<<3|2)
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// Load reads a backup written by Backup into the store. It is the restore
// half: open a store on a new directory, Load, and use it.
//
// The store must be empty, or Load returns ErrNotEmpty before it reads r. A
// backup carries Badger's version of every key and Badger keeps the newest
// version, so loading over existing keys would not replace them: whichever
// side had been written more often would win, key by key. Deleted and
// expired keys that Badger still holds count as keys; a directory that has
// only ever been opened does not.
//
// Nothing else may use the store while Load runs. Input that is not a
// backup, is cut short or is damaged returns an error that wraps
// ErrInvalidBackup; damage is found before the damaged part is written.
// When Load fails the store may hold part of the backup: close it, remove
// its directory and load into a new one. When Load returns nil the whole
// backup is in the store and synced to disk.
//
// Load holds at most about 32 MiB of the backup in writes not yet in the
// store, on top of the store's own memory tables, whatever the size of the
// backup or of its lists: it reads the next part only once the writes of
// the last one are done, so while Badger holds its writes back (level 0
// full, say) Load waits rather than reading ahead.
//
// The restored store is the source as of its backup. TTLs are absolute
// times, so a key that has expired since the backup is already gone. A
// Sequence continues from the lease in the backup: it never repeats a
// number handed out before the backup began, and may skip up to one
// bandwidth of numbers. Numbers the source handed out after the backup are
// not known to the restored store and can be handed out again. On a closed
// store Load returns badger.ErrDBClosed.
func (store *Store) Load(r io.Reader) error {
	return store.load(r, loadGroupBytes)
}

// load is Load with the weight of a part given.
func (store *Store) load(r io.Reader, groupBytes int64) error {
	store.putOps.Add(1)
	empty, err := store.isEmpty()
	if err != nil {
		return err
	}
	if !empty {
		return ErrNotEmpty
	}
	started := time.Now()
	br := newBackupReader(r)
	if err := br.begin(); err != nil {
		return err
	}
	lists := newListReader(br, groupBytes)
	for !lists.done {
		// Each Load writes one part and returns once its writes are done.
		lists.group = 0
		if err := store.DB.Load(lists, loadPendingWrites); err != nil {
			if lists.err != nil {
				return lists.err
			}
			return fmt.Errorf("store: load: %w", err)
		}
		if lists.err != nil {
			return lists.err
		}
	}
	if !br.done {
		return fmt.Errorf("%w: it was not read to its end", ErrInvalidBackup)
	}
	if err := store.DB.Sync(); err != nil {
		return fmt.Errorf("store: load: %w", err)
	}
	store.Logger.Info(fmt.Sprintf("store: backup of %d bytes loaded in %s",
		br.read, time.Since(started).Round(time.Millisecond)))
	return nil
}

// isEmpty reports whether Badger holds no key at all. Deleted and expired
// keys count: they carry versions too, and would hide a loaded key with a
// lower one.
func (store *Store) isEmpty() (bool, error) {
	empty := true
	err := store.DB.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		empty = !it.Valid()
		return nil
	})
	return empty, err
}

// listReader hands badger.DB.Load the backup stream of a backup in parts:
// it reads Badger's lists from the checked stream one entry at a time,
// whatever their size, and gives them again as lists of about
// backupListBytes, until the entries of this part weigh limit;
// then it returns io.EOF, and the next part starts when group is reset.
// An entry weighs its size and loadEntryBytes, about what Badger holds for
// it until it is written.
type listReader struct {
	in      *bufio.Reader
	br      *backupReader
	inList  uint64 // bytes left of the list being read
	out     []byte // the list being built: its length, then its entries
	pending []byte // what Read has yet to hand out of the last list built
	group   int64  // weight of the entries of this part
	limit   int64  // the weight at which a part ends
	done    bool   // the stream has ended, at the end of a list
	err     error
}

func newListReader(br *backupReader, limit int64) *listReader {
	return &listReader{in: bufio.NewReaderSize(br, 64<<10), br: br, limit: limit}
}

// Read implements io.Reader for badger.DB.Load.
func (lr *listReader) Read(p []byte) (int, error) {
	for len(lr.pending) == 0 {
		if lr.err != nil {
			return 0, lr.err
		}
		if lr.done || lr.group >= lr.limit {
			return 0, io.EOF
		}
		if err := lr.fill(); err != nil {
			lr.err = err
			return 0, err
		}
	}
	n := copy(p, lr.pending)
	lr.pending = lr.pending[n:]
	return n, nil
}

// fill builds the next list into pending; nothing when the stream has
// ended.
func (lr *listReader) fill() error {
	if cap(lr.out) > 2*backupListBytes {
		lr.out = nil
	}
	lr.out = append(lr.out[:0], make([]byte, 8)...)
	for len(lr.out)-8 < backupListBytes && lr.group < lr.limit {
		more, err := lr.next()
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	if len(lr.out) > 8 {
		binary.LittleEndian.PutUint64(lr.out, uint64(len(lr.out)-8))
		lr.pending = lr.out
	}
	return nil
}

// next copies the stream's next entry to out, or reports that the stream
// has ended.
func (lr *listReader) next() (bool, error) {
	for {
		if lr.inList == 0 {
			var head [8]byte
			n, err := io.ReadFull(lr.in, head[:])
			if n == 0 && errors.Is(err, io.EOF) {
				lr.done = true
				return false, nil
			}
			if err != nil {
				return false, lr.failed(err)
			}
			lr.inList = binary.LittleEndian.Uint64(head[:])
			continue
		}
		tag, err := lr.uvarint()
		if err != nil {
			return false, err
		}
		field, wire := tag>>3, tag&7
		switch wire {
		case 0:
			if _, err := lr.uvarint(); err != nil {
				return false, err
			}
		case 1, 5:
			n := uint64(8)
			if wire == 5 {
				n = 4
			}
			if err := lr.copyN(n, false); err != nil {
				return false, err
			}
		case 2:
			n, err := lr.uvarint()
			if err != nil {
				return false, err
			}
			if field != 1 {
				if err := lr.copyN(n, false); err != nil {
					return false, err
				}
				continue
			}
			lr.out = append(lr.out, 1<<3|2)
			lr.out = binary.AppendUvarint(lr.out, n)
			if err := lr.copyN(n, true); err != nil {
				return false, err
			}
			lr.group += int64(n) + loadEntryBytes
			return true, nil
		default:
			return false, fmt.Errorf("%w: its stream is damaged", ErrInvalidBackup)
		}
	}
}

// uvarint reads a varint of the list being read.
func (lr *listReader) uvarint() (uint64, error) {
	var v uint64
	for shift := 0; ; shift += 7 {
		if lr.inList == 0 || shift > 63 {
			return 0, fmt.Errorf("%w: its stream is damaged", ErrInvalidBackup)
		}
		b, err := lr.in.ReadByte()
		if err != nil {
			return 0, lr.failed(err)
		}
		lr.inList--
		v |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return v, nil
		}
	}
}

// copyN reads n bytes of the list being read, onto out when keep is set.
// It grows out as the bytes arrive, so a length that the stream does not
// back allocates nothing.
func (lr *listReader) copyN(n uint64, keep bool) error {
	if n > lr.inList {
		return fmt.Errorf("%w: its stream is damaged", ErrInvalidBackup)
	}
	for n > 0 {
		c := int(min(n, backupBlockSize))
		if keep {
			lr.out = slices.Grow(lr.out, c)
			if _, err := io.ReadFull(lr.in, lr.out[len(lr.out):len(lr.out)+c]); err != nil {
				return lr.failed(err)
			}
			lr.out = lr.out[:len(lr.out)+c]
		} else if _, err := lr.in.Discard(c); err != nil {
			return lr.failed(err)
		}
		lr.inList -= uint64(c)
		n -= uint64(c)
	}
	return nil
}

// failed tells why the stream could not be read: the frame's own error, or
// a stream that ends inside a list.
func (lr *listReader) failed(err error) error {
	if lr.br.err != nil {
		return lr.br.err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: its stream ends inside a list", ErrInvalidBackup)
	}
	return err
}

// backupWriter frames what Badger's backup writes to it.
type backupWriter struct {
	w       io.Writer
	buf     []byte // one block: length, stream bytes, CRC
	n       int    // stream bytes waiting in buf
	crc     uint32
	total   uint64 // stream bytes in the blocks written
	written int64  // bytes written to w
	err     error  // the first error of w
}

func newBackupWriter(w io.Writer) *backupWriter {
	return &backupWriter{w: w, buf: make([]byte, backupBlockSize+backupFrameBytes)}
}

func (bw *backupWriter) begin() error {
	return bw.write([]byte(backupMagic))
}

func (bw *backupWriter) write(p []byte) error {
	if bw.err != nil {
		return bw.err
	}
	n, err := bw.w.Write(p)
	bw.written += int64(n)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	bw.err = err
	return err
}

// Write implements io.Writer for Badger's backup.
func (bw *backupWriter) Write(p []byte) (int, error) {
	taken := 0
	for len(p) > 0 {
		c := copy(bw.buf[4+bw.n:4+backupBlockSize], p)
		bw.n += c
		taken += c
		p = p[c:]
		if bw.n == backupBlockSize {
			if err := bw.flush(); err != nil {
				return taken, err
			}
		}
	}
	return taken, nil
}

// flush writes the stream bytes waiting in buf as one block.
func (bw *backupWriter) flush() error {
	if bw.n == 0 {
		return nil
	}
	n := bw.n
	binary.BigEndian.PutUint32(bw.buf, uint32(n))
	bw.crc = crc32.Update(bw.crc, backupCRC, bw.buf[:4+n])
	binary.BigEndian.PutUint32(bw.buf[4+n:], bw.crc)
	bw.total += uint64(n)
	bw.n = 0
	return bw.write(bw.buf[:n+backupFrameBytes])
}

// end writes the last block and the end marker.
func (bw *backupWriter) end() error {
	if err := bw.flush(); err != nil {
		return err
	}
	var tail [backupEndBytes]byte
	binary.BigEndian.PutUint64(tail[4:], bw.total)
	bw.crc = crc32.Update(bw.crc, backupCRC, tail[:12])
	binary.BigEndian.PutUint32(tail[12:], bw.crc)
	return bw.write(tail[:])
}

// backupReader hands Badger's load the stream bytes of a backup, one
// checked block at a time. It returns io.EOF only after the end marker, and
// reads nothing of r past it.
type backupReader struct {
	r     io.Reader
	buf   []byte
	block []byte // the checked stream bytes not yet handed out
	crc   uint32
	total uint64 // stream bytes in the blocks read
	read  int64  // bytes read from r
	done  bool   // the end marker has been read
	err   error  // why reading stopped, when it did not reach the end
}

func newBackupReader(r io.Reader) *backupReader {
	return &backupReader{r: r}
}

// begin reads and checks the header.
func (br *backupReader) begin() error {
	magic := make([]byte, len(backupMagic))
	if err := br.fill(magic); err != nil {
		if errors.Is(err, ErrInvalidBackup) {
			err = fmt.Errorf("%w: it is shorter than a backup's header", ErrInvalidBackup)
		}
		br.err = err
		return err
	}
	if string(magic) != backupMagic {
		br.err = fmt.Errorf("%w: it does not start with a backup's header", ErrInvalidBackup)
		return br.err
	}
	return nil
}

// fill reads len(p) bytes of r. A backup that ends first is invalid; any
// other error is the reader's own.
func (br *backupReader) fill(p []byte) error {
	n, err := io.ReadFull(br.r, p)
	br.read += int64(n)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("%w: it ends after %d bytes, before its end marker", ErrInvalidBackup, br.read)
	default:
		return fmt.Errorf("store: load: reading the backup: %w", err)
	}
}

// Read implements io.Reader for Badger's load.
func (br *backupReader) Read(p []byte) (int, error) {
	for len(br.block) == 0 {
		if br.err != nil {
			return 0, br.err
		}
		if br.done {
			return 0, io.EOF
		}
		if err := br.next(); err != nil {
			br.err = err
			return 0, err
		}
	}
	n := copy(p, br.block)
	br.block = br.block[n:]
	return n, nil
}

// next reads and checks the next block, or the end marker.
func (br *backupReader) next() error {
	var head [4]byte
	if err := br.fill(head[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(head[:])
	crc := crc32.Update(br.crc, backupCRC, head[:])

	if size == 0 {
		var tail [backupEndBytes - 4]byte
		if err := br.fill(tail[:]); err != nil {
			return err
		}
		crc = crc32.Update(crc, backupCRC, tail[:8])
		if crc != binary.BigEndian.Uint32(tail[8:]) || binary.BigEndian.Uint64(tail[:8]) != br.total {
			return fmt.Errorf("%w: its end marker is damaged", ErrInvalidBackup)
		}
		br.done = true
		return nil
	}

	if size > backupBlockSize {
		return fmt.Errorf("%w: it is damaged near byte %d", ErrInvalidBackup, br.read)
	}
	n := int(size)
	if br.buf == nil {
		br.buf = make([]byte, backupBlockSize+4)
	}
	buf := br.buf[:n+4]
	at := br.read
	if err := br.fill(buf); err != nil {
		return err
	}
	crc = crc32.Update(crc, backupCRC, buf[:n])
	if crc != binary.BigEndian.Uint32(buf[n:]) {
		return fmt.Errorf("%w: it is damaged near byte %d", ErrInvalidBackup, at)
	}
	br.crc = crc
	br.total += uint64(n)
	br.block = buf[:n]
	return nil
}
