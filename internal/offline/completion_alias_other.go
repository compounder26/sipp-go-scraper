//go:build !windows

package offline

import "os"

// Retain conservative scans on platforms without the Windows handle proof.
func completionOutputMayHaveHardlinks(_ string, _ os.FileInfo) bool { return true }
