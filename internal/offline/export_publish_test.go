package offline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type exportPublishFixture struct {
	root      string
	artifacts []exportArtifact
	manifest  exportArtifact
	old, next map[string]string
}

func newExportPublishFixture(t *testing.T, count int, missing map[int]bool, noManifest bool) *exportPublishFixture {
	t.Helper()
	fixture := &exportPublishFixture{root: t.TempDir(), old: map[string]string{}, next: map[string]string{}}
	for index := 0; index <= count; index++ {
		// Separate parents also check that each backup stays on its file's own
		// filesystem rather than collecting everything beside the manifest.
		dir := filepath.Join(fixture.root, fmt.Sprintf("destination-%02d", index))
		stage := filepath.Join(dir, "stage")
		if err := os.MkdirAll(stage, 0700); err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("table-%02d.csv", index)
		if index == count {
			name = "export_manifest.json"
		}
		artifact := exportArtifact{staged: filepath.Join(stage, name), target: filepath.Join(dir, name)}
		fixture.next[artifact.target] = "new " + name
		writeExportPublishTestFile(t, artifact.staged, fixture.next[artifact.target])
		if (index < count && !missing[index]) || (index == count && !noManifest) {
			fixture.old[artifact.target] = "old " + name
			writeExportPublishTestFile(t, artifact.target, fixture.old[artifact.target])
		}
		if index == count {
			fixture.manifest = artifact
		} else {
			fixture.artifacts = append(fixture.artifacts, artifact)
		}
	}
	return fixture
}

func writeExportPublishTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func (fixture *exportPublishFixture) assertGeneration(t *testing.T, next bool) {
	t.Helper()
	expected := fixture.old
	if next {
		expected = fixture.next
	}
	for _, artifact := range append(append([]exportArtifact{}, fixture.artifacts...), fixture.manifest) {
		content, present := expected[artifact.target]
		actual, err := os.ReadFile(artifact.target)
		if !present {
			if !os.IsNotExist(err) {
				t.Errorf("expected absent %s; read %q, error %v", artifact.target, actual, err)
			}
		} else if err != nil || string(actual) != content {
			t.Errorf("%s: got %q, error %v; want %q", artifact.target, actual, err, content)
		}
	}
}

func (fixture *exportPublishFixture) backups(t *testing.T) []string {
	t.Helper()
	var backups []string
	err := filepath.WalkDir(fixture.root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasPrefix(entry.Name(), ".sipp-export-backup-") {
			backups = append(backups, path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return backups
}

func (fixture *exportPublishFixture) assertNoBackups(t *testing.T) {
	t.Helper()
	if backups := fixture.backups(t); len(backups) != 0 {
		t.Errorf("unexpected backups: %v", backups)
	}
}

// traceExportPublishOps intercepts every filesystem operation exposed to the
// publisher. Faults occur before the operation, as with a failed OS syscall.
func traceExportPublishOps(ops exportPublishOps, visit func(kind, from, to string) error) exportPublishOps {
	base := ops
	ops.inspect = func(path string) (os.FileInfo, error) {
		if err := visit("inspect", path, ""); err != nil {
			return nil, err
		}
		return base.inspect(path)
	}
	ops.resolveParent = func(path string) (string, error) {
		if err := visit("resolve", path, ""); err != nil {
			return "", err
		}
		return base.resolveParent(path)
	}
	ops.reserve = func(dir string) (exportPublishBackup, error) {
		if err := visit("reserve", dir, ""); err != nil {
			return exportPublishBackup{}, err
		}
		return base.reserve(dir)
	}
	ops.rename = func(from, to string) error {
		if err := visit("rename", from, to); err != nil {
			return err
		}
		return base.rename(from, to)
	}
	ops.remove = func(path string) error {
		if err := visit("remove", path, ""); err != nil {
			return err
		}
		return base.remove(path)
	}
	return ops
}

func TestPublishProcessArtifactsCommitsManifestLast(t *testing.T) {
	fixture := newExportPublishFixture(t, 11, nil, false)
	base := processExportPublishOps()
	var moves [][2]string
	ops := base
	ops.rename = func(from, to string) error {
		if from != fixture.manifest.target {
			if _, err := os.Lstat(fixture.manifest.target); !os.IsNotExist(err) {
				t.Fatalf("manifest must be absent before CSV moves and the commit: %v", err)
			}
		}
		if filepath.Base(to) != "export_manifest.json" && strings.HasPrefix(filepath.Base(to), ".sipp-export-backup-") && filepath.Dir(from) != filepath.Dir(to) {
			t.Fatalf("backup is not beside its target: %s -> %s", from, to)
		}
		moves = append(moves, [2]string{from, to})
		return base.rename(from, to)
	}
	if err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops); err != nil {
		t.Fatal(err)
	}
	fixture.assertGeneration(t, true)
	fixture.assertNoBackups(t)
	if len(moves) != 24 || moves[0][0] != fixture.manifest.target || moves[len(moves)-1] != [2]string{fixture.manifest.staged, fixture.manifest.target} {
		t.Fatalf("unexpected publication order: %v", moves)
	}
	for index, artifact := range fixture.artifacts {
		if moves[1+2*index][0] != artifact.target || moves[2+2*index] != [2]string{artifact.staged, artifact.target} {
			t.Errorf("artifact %d was not backed up then installed in supplied order", index)
		}
	}
}

func TestPublishProcessArtifactsEveryPrecommitIOFailureRestoresOldGeneration(t *testing.T) {
	baseline := newExportPublishFixture(t, 3, nil, false)
	var operations []string
	committing := false
	ops := traceExportPublishOps(processExportPublishOps(), func(kind, from, to string) error {
		if !committing {
			operations = append(operations, kind)
		}
		if kind == "rename" && from == baseline.manifest.staged {
			committing = true
		}
		return nil
	})
	if err := publishProcessArtifactsWithOps(context.Background(), baseline.artifacts, baseline.manifest, ops); err != nil {
		t.Fatal(err)
	}
	fault := errors.New("injected filesystem failure")
	for index, kind := range operations {
		t.Run(fmt.Sprintf("%02d_%s", index+1, kind), func(t *testing.T) {
			fixture := newExportPublishFixture(t, 3, nil, false)
			calls := 0
			ops := traceExportPublishOps(processExportPublishOps(), func(_, _, _ string) error {
				calls++
				if calls == index+1 {
					return fault
				}
				return nil
			})
			err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops)
			if !errors.Is(err, fault) {
				t.Fatalf("got %v; want injected failure", err)
			}
			fixture.assertGeneration(t, false)
			fixture.assertNoBackups(t)
		})
	}
}

func TestPublishProcessArtifactsCancellationBetweenMovesRollsBack(t *testing.T) {
	for stop := 1; stop <= 8; stop++ {
		t.Run(fmt.Sprintf("after_move_%d", stop), func(t *testing.T) {
			fixture := newExportPublishFixture(t, 3, nil, false)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			base := processExportPublishOps()
			ops := base
			moves := 0
			ops.rename = func(from, to string) error {
				err := base.rename(from, to)
				moves++
				if moves == stop {
					cancel()
				}
				return err
			}
			err := publishProcessArtifactsWithOps(ctx, fixture.artifacts, fixture.manifest, ops)
			if stop == 8 {
				if err != nil {
					t.Fatalf("stop after committed generation must return success: %v", err)
				}
				fixture.assertGeneration(t, true)
			} else {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v; want cancellation", err)
				}
				fixture.assertGeneration(t, false)
			}
			fixture.assertNoBackups(t)
		})
	}
}

func TestPublishProcessArtifactsCanceledBeforePublication(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := publishProcessArtifacts(ctx, fixture.artifacts, fixture.manifest); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v; want cancellation", err)
	}
	fixture.assertGeneration(t, false)
	fixture.assertNoBackups(t)
}

func TestPublishProcessArtifactsMissingStagesDoNotChangeGeneration(t *testing.T) {
	for _, missing := range []string{"csv", "manifest"} {
		t.Run(missing, func(t *testing.T) {
			fixture := newExportPublishFixture(t, 2, nil, false)
			path := fixture.manifest.staged
			if missing == "csv" {
				path = fixture.artifacts[1].staged
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := publishProcessArtifacts(context.Background(), fixture.artifacts, fixture.manifest); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("got %v; want missing staged file error", err)
			}
			fixture.assertGeneration(t, false)
			fixture.assertNoBackups(t)
		})
	}
}

func TestPublishProcessArtifactsRestoresPriorAbsences(t *testing.T) {
	for _, noManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("manifest_absent_%v", noManifest), func(t *testing.T) {
			fixture := newExportPublishFixture(t, 3, map[int]bool{0: true, 2: true}, noManifest)
			fault := errors.New("manifest commit failed")
			ops := traceExportPublishOps(processExportPublishOps(), func(kind, from, _ string) error {
				if kind == "rename" && from == fixture.manifest.staged {
					return fault
				}
				return nil
			})
			if err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops); !errors.Is(err, fault) {
				t.Fatalf("got %v; want injected failure", err)
			}
			fixture.assertGeneration(t, false)
			fixture.assertNoBackups(t)
		})
	}
	fixture := newExportPublishFixture(t, 3, map[int]bool{0: true, 1: true, 2: true}, true)
	if err := publishProcessArtifacts(context.Background(), fixture.artifacts, fixture.manifest); err != nil {
		t.Fatal(err)
	}
	fixture.assertGeneration(t, true)
	fixture.assertNoBackups(t)
}

func TestPublishProcessArtifactsManifestOnlyUsesAtomicReplacement(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail_%v", fail), func(t *testing.T) {
			fixture := newExportPublishFixture(t, 0, nil, false)
			fault := errors.New("atomic replacement failed")
			base := processExportPublishOps()
			ops := base
			moves := 0
			ops.rename = func(from, to string) error {
				moves++
				fixture.assertGeneration(t, false)
				if from != fixture.manifest.staged || to != fixture.manifest.target {
					t.Fatalf("unexpected manifest-only move: %s -> %s", from, to)
				}
				if fail {
					return fault
				}
				return base.rename(from, to)
			}
			err := publishProcessArtifactsWithOps(context.Background(), nil, fixture.manifest, ops)
			if fail && !errors.Is(err, fault) || !fail && err != nil {
				t.Fatal(err)
			}
			if moves != 1 {
				t.Fatalf("got %d renames; want one atomic replacement", moves)
			}
			fixture.assertGeneration(t, !fail)
			fixture.assertNoBackups(t)
		})
	}
}

func TestPublishProcessArtifactsRollbackFailureRetainsRecoveryBackups(t *testing.T) {
	for _, failure := range []string{"remove_csv", "restore_csv", "inspect_backup", "restore_manifest"} {
		t.Run(failure, func(t *testing.T) {
			fixture := newExportPublishFixture(t, 3, nil, false)
			primary, recovery := errors.New("commit failure"), errors.New("rollback failure")
			rollingBack, failed := false, false
			ops := traceExportPublishOps(processExportPublishOps(), func(kind, from, to string) error {
				if kind == "rename" && from == fixture.manifest.staged {
					rollingBack = true
					return primary
				}
				if rollingBack && !failed {
					match := failure == "remove_csv" && kind == "remove" && from == fixture.artifacts[2].target
					match = match || failure == "restore_csv" && kind == "rename" && to == fixture.artifacts[2].target
					match = match || failure == "inspect_backup" && kind == "inspect" && filepath.Dir(from) == filepath.Dir(fixture.artifacts[2].target) && strings.HasPrefix(filepath.Base(from), ".sipp-export-backup-")
					match = match || failure == "restore_manifest" && kind == "rename" && to == fixture.manifest.target
					if match {
						failed = true
						return recovery
					}
				}
				return nil
			})
			err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops)
			if !errors.Is(err, primary) || !errors.Is(err, recovery) || !strings.Contains(err.Error(), "manifest left absent") {
				t.Fatalf("want explicit commit/rollback failure with absent manifest: %v", err)
			}
			if _, statErr := os.Lstat(fixture.manifest.target); !os.IsNotExist(statErr) {
				t.Fatalf("rollback failure must leave manifest absent: %v", statErr)
			}
			backups := fixture.backups(t)
			wantBackups := 2
			if failure == "restore_manifest" {
				wantBackups = 1
			}
			if len(backups) != wantBackups {
				t.Fatalf("got backups %v; want %d", backups, wantBackups)
			}
			for _, backup := range backups {
				if !strings.Contains(err.Error(), backup) {
					t.Errorf("error omits recovery path %s: %v", backup, err)
				}
				content, readErr := os.ReadFile(backup)
				if readErr != nil || !strings.HasPrefix(string(content), "old ") {
					t.Errorf("recoverable old data missing at %s: %q, %v", backup, content, readErr)
				}
			}
			// A failure on one CSV does not prevent rollback of the others.
			for _, artifact := range fixture.artifacts[:2] {
				data, readErr := os.ReadFile(artifact.target)
				if readErr != nil || string(data) != fixture.old[artifact.target] {
					t.Errorf("independent CSV was not restored: %s, %v", artifact.target, readErr)
				}
			}
		})
	}
}

func TestPublishProcessArtifactsReservationCloseFailureCleansOwnedPlaceholder(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	fault := errors.New("backup close failed")
	base := processExportPublishOps()
	ops := base
	reservations := 0
	ops.reserve = func(dir string) (exportPublishBackup, error) {
		backup, err := base.reserve(dir)
		reservations++
		if err == nil && reservations == 2 {
			return backup, fault
		}
		return backup, err
	}
	if err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops); !errors.Is(err, fault) {
		t.Fatalf("got %v; want reservation failure", err)
	}
	fixture.assertGeneration(t, false)
	fixture.assertNoBackups(t)
}

func TestPublishProcessArtifactsReservationCleanupFailureIsReported(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	primary, cleanup := errors.New("backup reservation close failed"), errors.New("placeholder removal failed")
	base := processExportPublishOps()
	ops := base
	reservations := 0
	ops.reserve = func(dir string) (exportPublishBackup, error) {
		backup, err := base.reserve(dir)
		reservations++
		if err == nil && reservations == 2 {
			return backup, primary
		}
		return backup, err
	}
	ops.remove = func(path string) error {
		if filepath.Dir(path) == filepath.Dir(fixture.artifacts[0].target) {
			return cleanup
		}
		return base.remove(path)
	}
	err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops)
	if !errors.Is(err, primary) || !errors.Is(err, cleanup) || !strings.Contains(err.Error(), "manifest left absent") {
		t.Fatalf("want both reservation and cleanup failures with absent manifest: %v", err)
	}
	if _, err := os.Lstat(fixture.manifest.target); !os.IsNotExist(err) {
		t.Fatalf("manifest must remain absent: %v", err)
	}
	backups := fixture.backups(t)
	if len(backups) != 2 {
		t.Fatalf("want manifest backup and retained placeholder, got %v", backups)
	}
	for _, backup := range backups {
		if !strings.Contains(err.Error(), backup) {
			t.Errorf("error omits retained path %s: %v", backup, err)
		}
	}
}

func TestPublishProcessArtifactsManifestOnlyCancellationAtCommit(t *testing.T) {
	for _, cancelBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("before_%v", cancelBefore), func(t *testing.T) {
			fixture := newExportPublishFixture(t, 0, nil, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			base := processExportPublishOps()
			ops := base
			inspections := 0
			ops.inspect = func(path string) (os.FileInfo, error) {
				info, err := base.inspect(path)
				inspections++
				if cancelBefore && inspections == 4 {
					cancel() // Final destination check, immediately before the commit.
				}
				return info, err
			}
			ops.rename = func(from, to string) error {
				err := base.rename(from, to)
				cancel()
				return err
			}
			err := publishProcessArtifactsWithOps(ctx, nil, fixture.manifest, ops)
			if cancelBefore && !errors.Is(err, context.Canceled) || !cancelBefore && err != nil {
				t.Fatalf("unexpected cancellation result: %v", err)
			}
			fixture.assertGeneration(t, !cancelBefore)
			fixture.assertNoBackups(t)
		})
	}
}

func TestPublishProcessArtifactsDoesNotOverwriteUnexpectedDestination(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	base := processExportPublishOps()
	ops := base
	unexpected := fixture.artifacts[0].target
	ops.rename = func(from, to string) error {
		err := base.rename(from, to)
		if err == nil && from == unexpected {
			writeExportPublishTestFile(t, unexpected, "unrelated user file")
		}
		return err
	}
	err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops)
	if err == nil || !strings.Contains(err.Error(), "manifest left absent") {
		t.Fatalf("want safely refused changed destination, got %v", err)
	}
	data, readErr := os.ReadFile(unexpected)
	if readErr != nil || string(data) != "unrelated user file" {
		t.Fatalf("unexpected destination was overwritten or deleted: %q, %v", data, readErr)
	}
	if len(fixture.backups(t)) != 2 {
		t.Fatal("old CSV and manifest must remain recoverable")
	}
}

func TestPublishProcessArtifactsNeverRemovesUnexpectedReplacement(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	fault := errors.New("commit failed")
	base := processExportPublishOps()
	ops := base
	unexpected := fixture.artifacts[1].target
	ops.rename = func(from, to string) error {
		if from == fixture.manifest.staged {
			if err := os.Remove(unexpected); err != nil {
				t.Fatal(err)
			}
			writeExportPublishTestFile(t, unexpected, "unrelated user file")
			return fault
		}
		return base.rename(from, to)
	}
	err := publishProcessArtifactsWithOps(context.Background(), fixture.artifacts, fixture.manifest, ops)
	if !errors.Is(err, fault) || !strings.Contains(err.Error(), "manifest left absent") {
		t.Fatalf("got %v; want failed safe rollback", err)
	}
	data, readErr := os.ReadFile(unexpected)
	if readErr != nil || string(data) != "unrelated user file" {
		t.Fatalf("unexpected replacement was removed: %q, %v", data, readErr)
	}
	if _, err := os.Lstat(fixture.manifest.target); !os.IsNotExist(err) {
		t.Fatalf("manifest must remain absent: %v", err)
	}
	if len(fixture.backups(t)) != 2 {
		t.Fatal("old CSV and manifest must remain recoverable")
	}
}

func TestPublishProcessArtifactsCommitCleanupIsBestEffort(t *testing.T) {
	fixture := newExportPublishFixture(t, 2, nil, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base := processExportPublishOps()
	ops := base
	ops.remove = func(string) error {
		cancel()
		return errors.New("backup cleanup failed")
	}
	if err := publishProcessArtifactsWithOps(ctx, fixture.artifacts, fixture.manifest, ops); err != nil {
		t.Fatalf("committed generation must return success despite cleanup/stop: %v", err)
	}
	fixture.assertGeneration(t, true)
	if len(fixture.backups(t)) != 3 {
		t.Fatal("failed cleanup must leave backups intact")
	}
}

func TestPublishProcessArtifactsRejectsAliasesBeforeMutation(t *testing.T) {
	for _, alias := range []string{"duplicate_target", "duplicate_stage", "stage_target", "cross_stage_target", "manifest_target", "manifest_stage", "hardlink", "directory", "empty"} {
		t.Run(alias, func(t *testing.T) {
			fixture := newExportPublishFixture(t, 2, nil, false)
			artifacts := append([]exportArtifact{}, fixture.artifacts...)
			manifest := fixture.manifest
			switch alias {
			case "duplicate_target":
				artifacts[1].target = artifacts[0].target
			case "duplicate_stage":
				artifacts[1].staged = artifacts[0].staged
			case "stage_target":
				artifacts[0].staged = artifacts[0].target
			case "cross_stage_target":
				artifacts[0].staged = artifacts[1].target
			case "manifest_target":
				manifest.target = artifacts[0].target
			case "manifest_stage":
				manifest.staged = artifacts[0].staged
			case "hardlink":
				linked := filepath.Join(fixture.root, "hardlink.csv")
				if err := os.Link(artifacts[0].target, linked); err != nil {
					t.Fatal(err)
				}
				artifacts[1].staged = linked
			case "directory":
				artifacts[0].target = filepath.Dir(artifacts[0].target)
			case "empty":
				manifest.target = ""
			}
			if err := publishProcessArtifacts(context.Background(), artifacts, manifest); err == nil {
				t.Fatal("unsafe paths unexpectedly accepted")
			}
			fixture.assertGeneration(t, false)
			fixture.assertNoBackups(t)
		})
	}
}
