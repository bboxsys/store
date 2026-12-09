package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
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

	// loadPendingWrites is how many write batches Load keeps in flight.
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
// wrap w to compress or encrypt. Overwritten values that Badger has not
// compacted away yet are written too, so a backup can be larger than the
// live data. When BackupCounted returns an error, what w received is not a
// backup and Load refuses it, and the counts are zero. It holds its read
// transaction until it returns, so a slow w delays the reclaiming of
// overwritten data for that long and nothing else. On a closed store it
// returns badger.ErrDBClosed.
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

	stream := store.DB.NewStream()
	stream.LogPrefix = "store.Backup"
	// Each of a stream's goroutines reads through a transaction of its own,
	// begun at its own moment, so more than one of them would stitch the
	// backup together from several snapshots.
	stream.NumGo = 1
	read := rememberUnreadKeys(stream)
	if _, err := stream.Backup(bw, 0); err != nil {
		// A stream whose writer fails stops its readers, and may report
		// their "context canceled" in place of the writer's error.
		if bw.err != nil {
			err = bw.err
		}
		return BackupCounts{}, fmt.Errorf("store: backup: %w", err)
	}
	counts, err := read()
	if err != nil {
		return BackupCounts{}, fmt.Errorf("store: backup: a value could not be read: %w", err)
	}
	if err := bw.end(); err != nil {
		return BackupCounts{}, fmt.Errorf("store: backup: %w", err)
	}
	counts.Bytes = int64(bw.total)
	store.Logger.Info(fmt.Sprintf("store: backup of %d keys in %d bytes written in %s",
		counts.Keys, bw.written, time.Since(started).Round(time.Millisecond)))
	return counts, nil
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
// The restored store is the source as of its backup. TTLs are absolute
// times, so a key that has expired since the backup is already gone. A
// Sequence continues from the lease in the backup: it never repeats a
// number handed out before the backup began, and may skip up to one
// bandwidth of numbers. Numbers the source handed out after the backup are
// not known to the restored store and can be handed out again. On a closed
// store Load returns badger.ErrDBClosed.
func (store *Store) Load(r io.Reader) error {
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
	if err := store.DB.Load(br, loadPendingWrites); err != nil {
		if br.err != nil {
			return br.err
		}
		return fmt.Errorf("store: load: %w", err)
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

// rememberUnreadKeys makes stream keep the first error of reading a key
// and count the live keys it writes, and returns the function that reports
// both once the stream has run.
//
// A Badger stream logs a key it cannot turn into a list (a value missing
// from the value log, say) and goes on to the next, so a backup of a
// damaged store would come out short and report success. The stream calls
// KeyToListWithThreadId in place of KeyToList when asked to; this one calls
// the KeyToList that Stream.Backup installs and keeps what it returns.
//
// The iterator a stream hands KeyToList stands on the key's newest version
// in the stream's snapshot, which is the version a store loaded from the
// backup shows a reader: the key is live there when that version is
// neither deleted nor expired.
func rememberUnreadKeys(stream *badger.Stream) func() (BackupCounts, error) {
	var mu sync.Mutex
	var first error
	var counts BackupCounts
	stream.UseKeyToListWithThreadId = true
	stream.KeyToListWithThreadId = func(key []byte, itr *badger.Iterator, _ int) (*pb.KVList, error) {
		item := itr.Item()
		live := !item.IsDeletedOrExpired()
		durable := live && item.ExpiresAt() == 0
		list, err := stream.KeyToList(key, itr)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			if first == nil {
				first = err
			}
			return list, err
		}
		if live {
			counts.Keys++
		}
		if durable {
			counts.Durable++
		}
		return list, err
	}
	stream.FinishThread = func(int) (*pb.KVList, error) {
		return &pb.KVList{}, nil
	}
	return func() (BackupCounts, error) {
		mu.Lock()
		defer mu.Unlock()
		return counts, first
	}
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
