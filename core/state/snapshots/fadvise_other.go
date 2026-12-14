//go:build !linux

package snapshots

import "os"

func adviseSequentialRead(*os.File) {}

func adviseDontNeed(*os.File) {}
