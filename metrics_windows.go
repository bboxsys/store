//go:build windows

package store

import "io/fs"

// allocatedBytes is the size of a file: Windows does not say here what a
// sparse file takes on disk.
func allocatedBytes(info fs.FileInfo) int64 {
	return info.Size()
}

// getDiskUsagePlatform is a no-op on Windows.
func getDiskUsagePlatform(path string) (total uint64, free uint64, usedPct float64) {
	return 0, 0, 0
}
