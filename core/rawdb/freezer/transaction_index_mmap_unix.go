//go:build unix

package freezer

import (
	"math"
	"os"
	"syscall"
)

func mmapTransactionIndexFile(file *os.File, size uint64) []byte {
	if file == nil || size == 0 || size > uint64(math.MaxInt) {
		return nil
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil
	}
	return data
}

func munmapTransactionIndexFile(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	return syscall.Munmap(data)
}
