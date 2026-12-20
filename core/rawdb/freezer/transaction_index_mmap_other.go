//go:build !unix

package freezer

import "os"

func mmapTransactionIndexFile(_ *os.File, _ uint64) []byte {
	return nil
}

func munmapTransactionIndexFile(_ []byte) error {
	return nil
}
