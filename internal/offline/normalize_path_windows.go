//go:build windows

package offline

import (
	"os"
	"strings"
	"syscall"
	"unsafe"
)

var getFinalPathNameByHandleW = syscall.NewLazyDLL("kernel32.dll").NewProc("GetFinalPathNameByHandleW")

// Resolve the actual opened object, including junctions and symlinks. Unlike
// filepath.EvalSymlinks this uses one kernel query instead of statting and
// normalizing every ancestor for every receipt. Reads use this same handle.
func openedFilePath(file *os.File, _ string) (string, error) {
	buf := make([]uint16, 512)
	for {
		n, _, err := getFinalPathNameByHandleW.Call(file.Fd(), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), 0)
		if n == 0 {
			return "", err
		}
		if n >= uintptr(len(buf)) {
			buf = make([]uint16, int(n)+1)
			continue
		}
		path := syscall.UTF16ToString(buf[:n])
		if strings.HasPrefix(path, `\\?\UNC\`) {
			path = `\\` + path[len(`\\?\UNC\`):]
		} else {
			path = strings.TrimPrefix(path, `\\?\`)
		}
		return path, nil
	}
}

func resolveExistingPath(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	return openedFilePath(file, path)
}
