package main

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
)

func TestAtomicRenameRetriesTransientWindowsSharingFailure(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows sharing errors")
	}
	dir := t.TempDir()
	old, replacement := filepath.Join(dir, "summary.json"), filepath.Join(dir, "replacement")
	if err := os.WriteFile(old, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(replacement, []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	err := retryAtomicRename(func() error {
		attempts++
		if attempts < 3 {
			body, err := os.ReadFile(old)
			if err != nil || string(body) != "old" {
				t.Fatal("previous checkpoint disappeared during retry")
			}
			return &os.LinkError{Op: "rename", Old: replacement, New: old, Err: syscall.Errno(32)}
		}
		return os.Rename(replacement, old)
	})
	body, readErr := os.ReadFile(old)
	if err != nil || readErr != nil || attempts != 3 || string(body) != "new" {
		t.Fatalf("transient sharing failure did not recover: attempts=%d err=%v", attempts, err)
	}
}

func TestAtomicRenamePersistentWindowsFailureIsBounded(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows sharing errors")
	}
	want := &os.LinkError{Op: "rename", Err: syscall.Errno(5)}
	attempts := 0
	start := time.Now()
	err := retryAtomicRename(func() error { attempts++; return want })
	if err != want || attempts < 2 || time.Since(start) > time.Second {
		t.Fatalf("persistent error not returned within budget: attempts=%d elapsed=%s err=%v", attempts, time.Since(start), err)
	}
}

func TestAtomicRenameDoesNotRetryOtherErrors(t *testing.T) {
	want := errors.New("disk failure")
	attempts := 0
	err := retryAtomicRename(func() error { attempts++; return want })
	if err != want || attempts != 1 {
		t.Fatal("unrelated filesystem error was retried")
	}
}
