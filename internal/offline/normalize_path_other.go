//go:build !windows

package offline

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

func resolveExistingPath(path string) (string, error) { return filepath.EvalSymlinks(path) }
func openedFilePath(file *os.File, path string) (string, error) {
	if runtime.GOOS == "linux" {
		return filepath.EvalSymlinks(fmt.Sprintf("/proc/self/fd/%d", file.Fd()))
	}
	return filepath.EvalSymlinks(path)
}
