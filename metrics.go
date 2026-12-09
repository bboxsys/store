package store

import (
	"io/fs"
	"path/filepath"
	"runtime"

	"github.com/dgraph-io/badger/v4"
)

// Metrics contains metadata about the store. Collecting them reads
// Badger's table index and the sizes of the store's files; it reads no key.
//
// The sizes are the bytes the files take on disk: the blocks allocated to
// them, which is what du counts, where the file system says (the apparent
// size where it does not, as on Windows). Badger creates each value log
// file at twice its maximum size and memory-maps its memory tables' logs,
// both as sparse files, so their apparent sizes say nothing of the disk.
// SizeLsm is the tables' files (.sst), SizeVLog the value log's (.vlog),
// SizeTotal every file of the store's directory, the memory tables' logs
// and the manifest included, and the directory itself, as du counts it.
//
// NumKeys is an estimate: the sum of the key counts in Badger's table
// index, and the entries this Store has written that Badger still holds in
// its memory tables. Every version of a key and every delete marker counts
// until a compaction drops it. Writes made around the Store, through DB
// directly or by Load, count once Badger writes them to a table (at the
// latest when the store is closed and opened again). After a process ends
// without Close, NewStore counts the entries Badger replays into memory
// tables from their logs, whoever wrote them, by reading their keys once:
// the memory tables', and those of the tables that hold the highest
// version written to a table. A key written twice
// in one transaction counts once, as Badger commits it once. Keys dropped
// from memory tables by DB.DropPrefix or DB.DropAll stop counting at the
// drop when no write follows it before the next collection, and otherwise
// when Badger next writes a memory table to a table. LevelSizes and
// NumTables come from the table index alone.
type Metrics struct {
	SizeLsm          int64          `json:"size_lsm"`
	SizeVLog         int64          `json:"size_vlog"`
	SizeTotal        int64          `json:"size_total"`
	NumKeys          int64          `json:"num_keys"`
	NumLevels        int            `json:"num_levels"`
	NumTables        int            `json:"num_tables"`
	LevelSizes       []LevelMetrics `json:"level_sizes"`
	BlockCacheHits   int64          `json:"block_cache_hits"`
	BlockCacheMisses int64          `json:"block_cache_misses"`
	DiskTotal        uint64         `json:"disk_total"`
	DiskFree         uint64         `json:"disk_free"`
	DiskUsedPct      float64        `json:"disk_used_pct"`
	PutOps           int64          `json:"put_ops"`
	GetOps           int64          `json:"get_ops"`
	DeleteOps        int64          `json:"delete_ops"`
}

// LevelMetrics contains per-level table information from BadgerDB.
type LevelMetrics struct {
	Level     int   `json:"level"`
	NumTables int   `json:"num_tables"`
	Size      int64 `json:"size"`
}

// NewMetrics creates a basic Metrics with the sizes of the database's
// files, counted as CollectMetrics counts them (backward compat).
func NewMetrics(db *badger.DB) *Metrics {
	m := &Metrics{}
	m.SizeLsm, m.SizeVLog, m.SizeTotal = fileSizes(db.Opts())
	return m
}

// CollectMetrics gathers comprehensive metrics from the store.
func (s *Store) CollectMetrics() *Metrics {
	m := &Metrics{
		PutOps:    s.putOps.Load(),
		GetOps:    s.getOps.Load(),
		DeleteOps: s.deleteOps.Load(),
	}
	m.SizeLsm, m.SizeVLog, m.SizeTotal = fileSizes(s.DB.Opts())

	// Table info per level, and the key count of every table.
	tables := s.DB.Tables()
	levelMap := make(map[int]LevelMetrics)
	for _, t := range tables {
		lm := levelMap[t.Level]
		lm.Level = t.Level
		lm.NumTables++
		lm.Size += int64(t.OnDiskSize)
		levelMap[t.Level] = lm
		m.NumKeys += int64(t.KeyCount)
	}
	m.NumKeys += s.mem.pending(flushedVersion(tables), s.DB.MaxVersion)
	m.NumTables = len(tables)
	m.NumLevels = len(levelMap)
	for _, lm := range levelMap {
		m.LevelSizes = append(m.LevelSizes, lm)
	}

	// Block cache metrics
	bcm := s.DB.BlockCacheMetrics()
	if bcm != nil {
		m.BlockCacheHits = int64(bcm.Hits())
		m.BlockCacheMisses = int64(bcm.Misses())
	}

	// Disk usage
	if s.Location != "" {
		total, free, usedPct := getDiskUsage(s.Location)
		m.DiskTotal = total
		m.DiskFree = free
		m.DiskUsedPct = usedPct
	}

	return m
}

// fileSizes walks the database's directories and adds up the bytes their
// files take on disk: those of the tables, of the value log, and of every
// file and directory. A file removed during the walk (a table a compaction replaced) is
// left out.
func fileSizes(opts badger.Options) (lsm, vlog, total int64) {
	if opts.InMemory {
		return 0, 0, 0
	}
	dirs := []string{opts.Dir}
	if opts.ValueDir != "" && filepath.Clean(opts.ValueDir) != filepath.Clean(opts.Dir) {
		dirs = append(dirs, opts.ValueDir)
	}
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !(d.Type().IsRegular() || d.IsDir()) {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return nil
			}
			n := allocatedBytes(info)
			if d.IsDir() {
				total += n // as du counts the directories themselves
				return nil
			}
			switch filepath.Ext(path) {
			case ".sst":
				lsm += n
			case ".vlog":
				vlog += n
			}
			total += n
			return nil
		})
	}
	return lsm, vlog, total
}

// getDiskUsage returns disk total, free, and used percentage for the given path.
// Uses platform-specific implementation.
func getDiskUsage(path string) (total uint64, free uint64, usedPct float64) {
	if runtime.GOOS == "windows" {
		return 0, 0, 0
	}
	return getDiskUsagePlatform(path)
}
