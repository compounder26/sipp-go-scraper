package offline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type exportArtifact struct{ staged, target string }

// exportPublishOps is private and passed by value so fault tests do not change
// filesystem behavior for another publication running in the same process.
type exportPublishOps struct {
	inspect       func(string) (os.FileInfo, error)
	resolveParent func(string) (string, error)
	reserve       func(string) (exportPublishBackup, error)
	rename        func(string, string) error
	remove        func(string) error
}

type exportPublishBackup struct {
	path string
	info os.FileInfo
}

type exportPublishItem struct {
	exportArtifact
	stagedInfo, priorInfo os.FileInfo
	backup                exportPublishBackup
	backedUp, installed   bool
}

func processExportPublishOps() exportPublishOps {
	return exportPublishOps{
		inspect:       inspectExportPublishFile,
		resolveParent: filepath.EvalSymlinks,
		reserve: func(dir string) (exportPublishBackup, error) {
			file, err := os.CreateTemp(dir, ".sipp-export-backup-*")
			if err != nil {
				return exportPublishBackup{}, err
			}
			backup := exportPublishBackup{path: file.Name()}
			backup.info, err = file.Stat()
			return backup, errors.Join(err, file.Close())
		},
		rename: os.Rename,
		remove: os.Remove,
	}
}

// Open-file Stat captures a stable identity before a rename. On Windows an
// ordinary path Stat can defer loading that identity until after its old name
// has disappeared. Lstat also ensures a final-component symlink is rejected.
func inspectExportPublishFile(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return info, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	opened, statErr := file.Stat()
	if err := errors.Join(statErr, file.Close()); err != nil {
		return nil, err
	}
	if !os.SameFile(info, opened) {
		return nil, fmt.Errorf("export file changed while inspecting %q", path)
	}
	return opened, nil
}

// publishProcessArtifacts publishes a staged generation in the fixed output
// layout. The caller holds the database/output leases, validates source aliases,
// stages on each destination's filesystem, and cleans its stage folders after
// this function returns. The manifest rename is the generation commit point.
func publishProcessArtifacts(ctx context.Context, artifacts []exportArtifact, manifest exportArtifact) error {
	return publishProcessArtifactsWithOps(ctx, artifacts, manifest, processExportPublishOps())
}

func publishProcessArtifactsWithOps(ctx context.Context, artifacts []exportArtifact, manifest exportArtifact, ops exportPublishOps) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	items, certificate, err := prepareExportPublication(artifacts, manifest, ops)
	if err != nil {
		return err
	}

	// With no CSV changes the old certificate remains valid until its atomic
	// replacement; there is no reason to retire it or create a backup first.
	if len(items) == 0 {
		if err := exportPublishUnchanged(ops, certificate.staged, certificate.stagedInfo); err != nil {
			return err
		}
		if err := exportPublishUnchanged(ops, certificate.target, certificate.priorInfo); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := ops.rename(certificate.staged, certificate.target); err != nil {
			return fmt.Errorf("commit export manifest: %w", err)
		}
		return nil // Cancellation after the commit cannot invalidate this generation.
	}

	fail := func(cause error) error {
		return rollbackExportPublication(cause, items, certificate, ops)
	}
	// No certificate may accompany partially replaced CSVs, even during rollback.
	if err := backupExportPublishItem(ctx, certificate, ops); err != nil {
		return fail(fmt.Errorf("retire export manifest: %w", err))
	}
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if err := backupExportPublishItem(ctx, item, ops); err != nil {
			return fail(fmt.Errorf("back up export %q: %w", item.target, err))
		}
		if err := exportPublishUnchanged(ops, item.staged, item.stagedInfo); err != nil {
			return fail(err)
		}
		if err := exportPublishUnchanged(ops, item.target, nil); err != nil {
			return fail(err)
		}
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if err := ops.rename(item.staged, item.target); err != nil {
			return fail(fmt.Errorf("install export %q: %w", item.target, err))
		}
		item.installed = true
	}
	if err := exportPublishUnchanged(ops, certificate.staged, certificate.stagedInfo); err != nil {
		return fail(err)
	}
	if err := exportPublishUnchanged(ops, certificate.target, nil); err != nil {
		return fail(err)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if err := ops.rename(certificate.staged, certificate.target); err != nil {
		return fail(fmt.Errorf("commit export manifest: %w", err))
	}

	// A valid generation is already committed. Backup cleanup is best effort and
	// must not report a later stop as though publication had been rolled back.
	for _, item := range append(items, certificate) {
		if item.backedUp {
			_ = removeExportPublishOwned(ops, item.backup.path, item.priorInfo)
		}
	}
	return nil
}

func prepareExportPublication(artifacts []exportArtifact, manifest exportArtifact, ops exportPublishOps) ([]*exportPublishItem, *exportPublishItem, error) {
	all := append(append([]exportArtifact{}, artifacts...), manifest)
	items := make([]*exportPublishItem, 0, len(all))
	type namedFile struct {
		path string
		info os.FileInfo
	}
	var seen []namedFile
	for _, artifact := range all {
		item := &exportPublishItem{}
		for index, path := range []string{artifact.staged, artifact.target} {
			if path == "" {
				return nil, nil, errors.New("export publication requires nonempty staged and target paths")
			}
			absolute, err := filepath.Abs(path)
			if err != nil {
				return nil, nil, err
			}
			parent, err := ops.resolveParent(filepath.Dir(absolute))
			if err != nil {
				return nil, nil, fmt.Errorf("resolve export parent %q: %w", path, err)
			}
			path = filepath.Join(parent, filepath.Base(absolute))
			info, err := ops.inspect(path)
			if err != nil && !(index == 1 && errors.Is(err, os.ErrNotExist)) {
				return nil, nil, fmt.Errorf("inspect export path %q: %w", path, err)
			}
			if info != nil && !info.Mode().IsRegular() {
				return nil, nil, fmt.Errorf("export path must be a regular file: %q", path)
			}
			for _, prior := range seen {
				if strings.EqualFold(path, prior.path) || (info != nil && prior.info != nil && os.SameFile(info, prior.info)) {
					return nil, nil, fmt.Errorf("export publication paths alias: %q and %q", prior.path, path)
				}
			}
			seen = append(seen, namedFile{path, info})
			if index == 0 {
				item.staged, item.stagedInfo = path, info
			} else {
				item.target, item.priorInfo = path, info
			}
		}
		items = append(items, item)
	}
	return items[:len(items)-1], items[len(items)-1], nil
}

// A present file must still have its preflight identity; an absent destination
// must still be absent. Check before each move or removal so a changed path is
// not knowingly overwritten or deleted. The caller's lease serializes writers.
func exportPublishUnchanged(ops exportPublishOps, path string, expected os.FileInfo) error {
	info, err := ops.inspect(path)
	if expected == nil && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect export path %q: %w", path, err)
	}
	if expected == nil || !os.SameFile(info, expected) {
		return fmt.Errorf("export path changed during publication: %q", path)
	}
	return nil
}

func backupExportPublishItem(ctx context.Context, item *exportPublishItem, ops exportPublishOps) error {
	if item.priorInfo == nil {
		return nil
	}
	if err := exportPublishUnchanged(ops, item.target, item.priorInfo); err != nil {
		return err
	}
	var err error
	item.backup, err = ops.reserve(filepath.Dir(item.target))
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ops.rename(item.target, item.backup.path); err != nil {
		return err
	}
	item.backedUp = true
	return nil
}

func removeExportPublishOwned(ops exportPublishOps, path string, expected os.FileInfo) error {
	if expected == nil {
		return fmt.Errorf("cannot safely remove export backup without file identity: %q", path)
	}
	if err := exportPublishUnchanged(ops, path, expected); err != nil {
		return err
	}
	if err := ops.remove(path); err != nil {
		return fmt.Errorf("remove export file %q: %w", path, err)
	}
	return nil
}

func rollbackExportPublishItem(item *exportPublishItem, ops exportPublishOps) error {
	if item.installed {
		if err := removeExportPublishOwned(ops, item.target, item.stagedInfo); err != nil {
			return err
		}
		item.installed = false
	}
	if item.backedUp {
		if err := exportPublishUnchanged(ops, item.target, nil); err != nil {
			return err
		}
		if err := exportPublishUnchanged(ops, item.backup.path, item.priorInfo); err != nil {
			return err
		}
		if err := ops.rename(item.backup.path, item.target); err != nil {
			return fmt.Errorf("restore export %q from %q: %w", item.target, item.backup.path, err)
		}
		item.backedUp = false
		item.backup = exportPublishBackup{}
	} else if item.backup.path != "" {
		if err := removeExportPublishOwned(ops, item.backup.path, item.backup.info); err != nil {
			return err
		}
		item.backup = exportPublishBackup{}
	}
	return nil
}

func rollbackExportPublication(cause error, items []*exportPublishItem, certificate *exportPublishItem, ops exportPublishOps) error {
	var rollbackErrors []error
	for index := len(items) - 1; index >= 0; index-- {
		if err := rollbackExportPublishItem(items[index], ops); err != nil {
			rollbackErrors = append(rollbackErrors, err)
		}
	}
	// Recovery deliberately ignores cancellation and restores the certificate
	// only after every CSV is back in its old state.
	if len(rollbackErrors) == 0 {
		if err := rollbackExportPublishItem(certificate, ops); err != nil {
			rollbackErrors = append(rollbackErrors, err)
		}
	}
	if len(rollbackErrors) == 0 {
		return cause
	}
	var retained []string
	for _, item := range append(items, certificate) {
		if item.backup.path != "" {
			retained = append(retained, item.backup.path)
		}
	}
	message := "export rollback failed; previous manifest was not restored"
	if _, err := ops.inspect(certificate.target); errors.Is(err, os.ErrNotExist) {
		message = "export rollback failed; manifest left absent"
	} else if err != nil {
		rollbackErrors = append(rollbackErrors, fmt.Errorf("inspect manifest after failed rollback: %w", err))
	}
	if len(retained) != 0 {
		message += "; recovery backups retained at " + strings.Join(retained, ", ")
	}
	return errors.Join(cause, fmt.Errorf("%s: %w", message, errors.Join(rollbackErrors...)))
}
