package offline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

// ProcessExportOptions finalizes an already ingested process-v2 database whose
// snapshots are current. It never rebuilds snapshots or changes source data.
type ProcessExportOptions struct {
	Options
	CSVDirectory string
	NoCSV        bool
}

func processExportPaths(ctx context.Context, opts ProcessExportOptions) (ProcessExportOptions, string, []string, error) {
	database, err := resolveExisting(opts.Database)
	if err != nil {
		return opts, "", nil, err
	}
	guard, err := completionPaths(CompletionOptions{Archives: opts.Archives, Database: database, AuditLive: opts.AuditLive, Output: filepath.Join(filepath.Dir(database), "export_manifest.json")})
	if err != nil {
		return opts, "", nil, err
	}
	opts.Database, opts.Archives, opts.AuditLive = guard.Database, guard.Archives, guard.AuditLive
	manifest := guard.Output
	targets := []string{manifest, filepath.Join(filepath.Dir(database), "export_writer.lock")}
	if !opts.NoCSV {
		opts.CSVDirectory, err = resolveDestination(opts.CSVDirectory)
		if err != nil {
			return opts, "", nil, err
		}
		if completionWithin(manifest, opts.CSVDirectory) {
			return opts, "", nil, errors.New("CSV directory must not be inside the export manifest path")
		}
		targets = append(targets, opts.CSVDirectory, filepath.Join(opts.CSVDirectory, ".process-csv.lock"))
		for _, table := range processExportTables {
			targets = append(targets, filepath.Join(opts.CSVDirectory, table.name+".csv"))
		}
	}
	guard.additionalOutputs = targets[1:]
	// Check writable SQLite files against source aliases as well. The later
	// checkpoint can write the database even though CSV workers are read-only.
	for _, path := range []string{database, database + "-wal", database + "-shm", database + "-journal"} {
		guard.additionalOutputs = append(guard.additionalOutputs, path)
	}
	if guard.AuditLive != "" {
		guard.Archives = append(guard.Archives, filepath.Dir(guard.AuditLive))
	}
	if err = completionProtectAliases(ctx, &guard); err != nil {
		return opts, "", nil, err
	}
	for _, root := range guard.Archives {
		if _, e := os.Stat(filepath.Join(root, "writer.lock")); !os.IsNotExist(e) {
			return opts, "", nil, fmt.Errorf("archive has active/unresolved writer.lock: %s", root)
		}
	}
	for _, target := range targets {
		guard.Output = target
		if _, err = completionOutputPath(guard); err != nil {
			return opts, "", nil, err
		}
	}
	// Final files may neither alias one another nor any live database sidecar.
	files := []string{manifest}
	if !opts.NoCSV {
		for _, table := range processExportTables {
			files = append(files, filepath.Join(opts.CSVDirectory, table.name+".csv"))
		}
	}
	for i, file := range files {
		if info, e := os.Stat(file); e == nil && info.IsDir() {
			return opts, "", nil, fmt.Errorf("export file is a directory: %s", file)
		}
		for _, other := range files[:i] {
			if completionSamePath(file, other) {
				return opts, "", nil, errors.New("export targets alias one another")
			}
		}
	}
	return opts, manifest, files, nil
}

func acquireProcessExportLease(path string, external bool) (func(), error) {
	if external {
		if _, err := os.Stat(path); err != nil {
			return nil, errors.New("external export writer lease is missing")
		}
		return func() {}, nil
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	release := func() { file.Close(); os.Remove(path) }
	body, _ := json.Marshal(Row{"pid": os.Getpid(), "started_utc": utcNow()})
	if _, err = file.Write(body); err == nil {
		err = file.Sync()
	}
	if err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func validateProcessExport(db *nativesqlite.DB) (int64, int64, error) {
	metadata, err := db.Query("SELECT key,value FROM metadata")
	if err != nil {
		return 0, 0, err
	}
	values := map[string]any{}
	for _, row := range metadata {
		values[stringValue(row[0])] = row[1]
	}
	if values["version"] != Version {
		return 0, 0, errors.New("unsupported process database version")
	}
	if values["temporal_rule"] != "Event date is not publication date. Date-only cutoffs start Jakarta day; prior events use dates strictly before cutoff day. No censoring certification." {
		return 0, 0, errors.New("process temporal rule is missing or incompatible")
	}
	objects, err := db.Query("SELECT type,name FROM sqlite_master WHERE type IN ('table','index')")
	if err != nil {
		return 0, 0, err
	}
	tables, indexes := map[string]bool{}, map[string]bool{}
	for _, row := range objects {
		if row[0] == "table" {
			tables[stringValue(row[1])] = true
		} else {
			indexes[stringValue(row[1])] = true
		}
	}
	if values["model_snapshot_status"] != "current" || !tables["model_snapshots"] || tables["_native_model_snapshots"] {
		return 0, 0, errors.New("Prebuilt model snapshots are missing, stale or incomplete")
	}
	required := []string{"listings_case_time", "sources_case_time"}
	for _, table := range EventTables {
		required = append(required, table+"_source", table+"_case")
	}
	for _, name := range required {
		if !indexes[name] {
			return 0, 0, fmt.Errorf("process schema index is missing: %s", name)
		}
	}
	counts, err := db.Query("SELECT (SELECT COUNT(*) FROM cases),(SELECT COUNT(*) FROM model_snapshots)")
	if err != nil {
		return 0, 0, err
	}
	return counts[0][0].(int64), counts[0][1].(int64), nil
}

// ExportProcess uses independent read-only table owners while the export writer
// lease keeps the source generation stable. Every CSV is staged; publication
// retires the old manifest and rolls back changed files before restoring it.
func ExportProcess(ctx context.Context, opts ProcessExportOptions) (Row, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Workers < 1 || opts.Workers > 16 {
		return nil, errors.New("workers must be between 1 and 16")
	}
	if opts.CaseList != "" || opts.Limit != 0 {
		return nil, errors.New("process export does not accept ingestion selection")
	}
	if !opts.NoCSV && opts.CSVDirectory == "" {
		return nil, errors.New("--csv-dir is required unless --no-csv")
	}
	if len(opts.Archives) == 0 {
		return nil, errors.New("process source archives are required")
	}
	started := time.Now()
	startedUTC := utcNow()
	opts, manifest, _, err := processExportPaths(ctx, opts)
	if err != nil {
		return nil, err
	}
	release, err := acquireProcessExportLease(filepath.Join(filepath.Dir(opts.Database), "export_writer.lock"), opts.ExternalLock)
	if err != nil {
		return nil, err
	}
	defer release()
	if !opts.NoCSV {
		if err = os.MkdirAll(opts.CSVDirectory, 0755); err != nil {
			return nil, err
		}
		releaseCSV, e := acquireProcessExportLease(filepath.Join(opts.CSVDirectory, ".process-csv.lock"), false)
		if e != nil {
			return nil, e
		}
		defer releaseCSV()
	}
	db, err := nativesqlite.Open(opts.Database, false)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err = db.Exec("BEGIN"); err != nil {
		return nil, err
	}
	reading := true
	defer func() {
		if reading {
			db.Exec("ROLLBACK")
		}
	}()
	version, err := db.Query("PRAGMA data_version")
	if err != nil {
		return nil, err
	}
	cases, snapshots, err := validateProcessExport(db)
	if err != nil {
		return nil, err
	}
	from, to := opts.From, opts.To
	if from == "" {
		from = "2026-01-01"
	}
	if to == "" {
		to = "2027-01-01"
	}
	stats := Row{"format": Version, "started_utc": startedUTC, "database": opts.Database, "registration_from": from, "registration_to_exclusive": to, "selected_case_list": nil, "limit": nil, "workers": opts.Workers, "processed": 0, "unchanged": 0, "rejected": 0, "listing_rows": 0, "listing_rejected": 0, "model_snapshots": snapshots, "cases": cases}
	var artifacts []exportArtifact
	if !opts.NoCSV {
		stage, e := os.MkdirTemp(opts.CSVDirectory, ".process-export-*")
		if e != nil {
			return nil, e
		}
		defer os.RemoveAll(stage)
		counts, e := writeProcessCSVs(ctx, opts.Database, stage, opts.Workers)
		if e != nil {
			return nil, e
		}
		stats["exports"] = counts
		for _, table := range processExportTables {
			artifacts = append(artifacts, exportArtifact{staged: filepath.Join(stage, table.name+".csv"), target: filepath.Join(opts.CSVDirectory, table.name+".csv")})
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	integrity, err := db.Query("PRAGMA integrity_check")
	if err != nil {
		return nil, err
	}
	stats["integrity_check"] = integrity[0][0]
	if err = db.Exec("ROLLBACK"); err != nil {
		return nil, err
	}
	reading = false
	finalVersion, err := db.Query("PRAGMA data_version")
	if err != nil {
		return nil, err
	}
	if finalVersion[0][0] != version[0][0] {
		return nil, errors.New("process database changed during export")
	}
	// Match the reference: a checkpoint busy result is not an export failure.
	if _, err = db.Query("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		return nil, err
	}
	if err = db.Close(); err != nil {
		return nil, err
	}
	stats["finished_utc"], stats["elapsed_seconds"] = utcNow(), math.RoundToEven(time.Since(started).Seconds()*100)/100
	file, err := os.CreateTemp(filepath.Dir(manifest), ".process-manifest-*.tmp")
	if err != nil {
		return nil, err
	}
	stageManifest := file.Name()
	defer os.Remove(stageManifest)
	encoder := json.NewEncoder(file)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err = encoder.Encode(stats); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	if err = publishProcessArtifacts(ctx, artifacts, exportArtifact{staged: stageManifest, target: manifest}); err != nil {
		return nil, err
	}
	return stats, nil
}
