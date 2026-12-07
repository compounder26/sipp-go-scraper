//go:build windows

package offline

import (
	"os"
	"syscall"
)

// A single-link output cannot also be a distinct source hardlink. Prove that
// once per output instead of statting millions of source files on cache reuse.
// Symlink targets and directory containment still use the full source walk.
// Unknown filesystems, errors and changed output identities take the old scan.
func completionOutputMayHaveHardlinks(path string, expected os.FileInfo) bool {
	file, err := os.Open(path)
	if err != nil {
		return true
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !os.SameFile(expected, info) {
		return true
	}
	var identity syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(syscall.Handle(file.Fd()), &identity); err != nil {
		return true
	}
	return identity.NumberOfLinks != 1
}
