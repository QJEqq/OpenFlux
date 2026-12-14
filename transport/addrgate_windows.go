//go:build windows

package transport

import (
	"os"

	"golang.org/x/sys/windows"
)

// Windows has no flock; LockFileEx takes an exclusive, blocking lock on a byte
// range instead, so every process behind one address shares the gate's budget
// just as flock lets them on unix. The range is the 8-byte record the gate
// keeps, locked from offset 0.
func lockFile(f *os.File) error {
	var ol windows.Overlapped
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 8, 0, &ol)
}

func unlockFile(f *os.File) error {
	var ol windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 8, 0, &ol)
}
