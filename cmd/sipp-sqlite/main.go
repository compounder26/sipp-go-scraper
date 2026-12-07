// sipp-sqlite performs offline ingestion and parallel research snapshots.
// The PowerShell pipeline also owns the wide export and validation stages.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/compounder26/sipp-go-scraper/internal/offline"
)

type stringsFlag []string

func (s *stringsFlag) String() string     { return fmt.Sprint([]string(*s)) }
func (s *stringsFlag) Set(v string) error { *s = append(*s, v); return nil }

func main() { os.Exit(run()) }
func run() int {
	var opts offline.Options
	var archives, overlays stringsFlag
	var stopFile string
	var snapshotsOnly bool
	var exportProcess bool
	var exportOpts offline.ProcessExportOptions
	var verifyCompletion bool
	var completionOpts offline.CompletionOptions
	var snapshotOpts offline.SnapshotOptions
	flag.Var(&archives, "archive", "base archive (repeatable)")
	flag.Var(&overlays, "overlay-archive", "augmentation archive (repeatable)")
	flag.StringVar(&opts.Database, "database", "", "destination SQLite database")
	flag.StringVar(&opts.AuditLive, "audit-live", "", "verified audit observations directory")
	flag.StringVar(&opts.CaseList, "case-list", "", "selected case IDs (JSON/CSV/lines)")
	flag.StringVar(&opts.From, "registered-from", "2026-01-01", "inclusive registration lower date")
	flag.StringVar(&opts.To, "registered-to", "2027-01-01", "exclusive registration upper date")
	flag.StringVar(&stopFile, "stop-file", "", "launcher cooperative stop file")
	flag.BoolVar(&opts.ExternalLock, "external-lock", false, "caller holds export_writer.lock for all required stages")
	flag.IntVar(&opts.Workers, "workers", 8, "bounded normalization workers (1..16)")
	flag.IntVar(&opts.BatchSize, "batch-size", 250, "maximum transaction input group size")
	flag.IntVar(&opts.Limit, "limit", 0, "maximum unique case IDs (0 unlimited)")
	flag.BoolVar(&snapshotsOnly, "snapshots-only", false, "rebuild model snapshots from completed ingestion using parallel Go workers")
	flag.BoolVar(&exportProcess, "export-process", false, "export current process snapshots and CSVs with parallel native readers")
	flag.StringVar(&exportOpts.CSVDirectory, "csv-dir", "", "process CSV destination")
	flag.BoolVar(&exportOpts.NoCSV, "no-csv", false, "write only the process export manifest and integrity result")
	flag.BoolVar(&verifyCompletion, "verify-completion", false, "read-only verification of observed base route coverage and optional SQLite export")
	flag.BoolVar(&completionOpts.VerifyObjects, "verify-objects", false, "verify archived receipt objects during completion checking")
	flag.StringVar(&completionOpts.Output, "output", "", "completion JSON report outside immutable inputs")
	flag.StringVar(&completionOpts.MainCache, "completion-cache", "", "optional durable parser checkpoint; bodies and database are reverified on every run")
	flag.StringVar(&completionOpts.ReferencePython, "reference-python", "", "Python interpreter for exceptional completion compatibility inputs")
	flag.StringVar(&completionOpts.ReferenceScript, "reference-script", "", "reference completion verifier for exceptional compatibility inputs")
	flag.StringVar(&snapshotOpts.Cutoff, "cutoff", "", "optional custom snapshot cutoff")
	flag.IntVar(&snapshotOpts.LandmarkDays, "landmark-days", 0, "optional snapshot landmark interval in days")
	flag.BoolVar(&snapshotOpts.Retrospective, "retrospective-unverified", false, "also emit explicitly unverified retrospective snapshots")
	flag.Parse()
	if len(archives) == 0 || flag.NArg() != 0 || (!verifyCompletion && opts.Database == "") {
		fmt.Fprintln(os.Stderr, "--archive and --database are required; no positional arguments")
		return 1
	}
	modes := 0
	for _, mode := range []bool{verifyCompletion, snapshotsOnly, exportProcess} {
		if mode {
			modes++
		}
	}
	if modes > 1 {
		fmt.Fprintln(os.Stderr, "--verify-completion, --snapshots-only and --export-process are mutually exclusive")
		return 1
	}
	if exportProcess {
		allowed := map[string]bool{"export-process": true, "archive": true, "overlay-archive": true, "database": true, "audit-live": true, "stop-file": true, "workers": true, "external-lock": true, "registered-from": true, "registered-to": true, "batch-size": true, "csv-dir": true, "no-csv": true}
		invalid := ""
		flag.Visit(func(value *flag.Flag) {
			if !allowed[value.Name] && invalid == "" {
				invalid = value.Name
			}
		})
		if invalid != "" {
			fmt.Fprintln(os.Stderr, "--"+invalid+" is not a process export option")
			return 1
		}
	}
	if !exportProcess && (exportOpts.CSVDirectory != "" || exportOpts.NoCSV) {
		fmt.Fprintln(os.Stderr, "--csv-dir and --no-csv require --export-process")
		return 1
	}
	if verifyCompletion {
		allowed := map[string]bool{"verify-completion": true, "archive": true, "overlay-archive": true, "database": true, "audit-live": true, "stop-file": true, "workers": true, "verify-objects": true, "output": true, "reference-python": true, "reference-script": true, "completion-cache": true}
		invalid := ""
		flag.Visit(func(value *flag.Flag) {
			if !allowed[value.Name] && invalid == "" {
				invalid = value.Name
			}
		})
		if invalid != "" {
			fmt.Fprintln(os.Stderr, "--"+invalid+" is not a completion verification option")
			return 1
		}
	}
	if !verifyCompletion && (completionOpts.VerifyObjects || completionOpts.Output != "" || completionOpts.MainCache != "" || completionOpts.ReferencePython != "" || completionOpts.ReferenceScript != "") {
		fmt.Fprintln(os.Stderr, "--verify-objects and --output require --verify-completion")
		return 1
	}
	opts.Archives = append(archives, overlays...)
	opts.Progress = os.Stdout
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if stopFile != "" {
		if _, err := os.Stat(stopFile); err == nil {
			cancel()
		}
		go func() {
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				if _, err := os.Stat(stopFile); err == nil {
					cancel()
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	var stats any
	var err error
	if verifyCompletion {
		if (completionOpts.ReferencePython == "") != (completionOpts.ReferenceScript == "") {
			fmt.Fprintln(os.Stderr, "--reference-python and --reference-script must be provided together")
			return 1
		}
		if completionOpts.Output == "" || opts.CaseList != "" || opts.Limit != 0 || snapshotOpts.Cutoff != "" || snapshotOpts.LandmarkDays != 0 || snapshotOpts.Retrospective || opts.ExternalLock {
			fmt.Fprintln(os.Stderr, "completion requires --output and does not accept ingestion selection, snapshot options, or --external-lock")
			return 1
		}
		completionOpts.Archives = archives
		completionOpts.Overlays = overlays
		completionOpts.Database = opts.Database
		completionOpts.AuditLive = opts.AuditLive
		completionOpts.Workers = opts.Workers
		completionOpts.Diagnostics = os.Stderr
		report, completionErr := offline.WriteCompletionReport(ctx, completionOpts)
		if errors.Is(completionErr, context.Canceled) || errors.Is(completionErr, context.DeadlineExceeded) {
			fmt.Fprintln(os.Stderr, "SIPP completion verification stopped; no report was published.")
			return 130
		}
		summary := map[string]any{}
		for _, key := range []string{"exit_code", "coverage_complete", "expected_base_cases", "verified_covered_cases", "missing_or_unknown_cases", "operational_error"} {
			if value, ok := report[key]; ok {
				summary[key] = value
			}
		}
		b, _ := json.Marshal(summary)
		fmt.Println(string(b))
		if completionErr != nil {
			fmt.Fprintln(os.Stderr, completionErr)
			return 1
		}
		if code, ok := report["exit_code"].(int); ok {
			return code
		}
		return 1
	} else if exportProcess {
		exportOpts.Options = opts
		stats, err = offline.ExportProcess(ctx, exportOpts)
	} else if snapshotsOnly {
		if opts.CaseList != "" || opts.Limit != 0 {
			fmt.Fprintln(os.Stderr, "snapshots always cover the entire ingested database; selection/limit are ingestion options")
			return 1
		}
		snapshotOpts.Options = opts
		stats, err = offline.MaterializeSnapshots(ctx, snapshotOpts)
	} else {
		if snapshotOpts.Cutoff != "" || snapshotOpts.LandmarkDays != 0 || snapshotOpts.Retrospective {
			fmt.Fprintln(os.Stderr, "snapshot options require --snapshots-only")
			return 1
		}
		stats, err = offline.Ingest(ctx, opts)
	}
	b, _ := json.MarshalIndent(stats, "", "  ")
	fmt.Println(string(b))
	if errors.Is(err, context.Canceled) {
		if exportProcess {
			fmt.Fprintln(os.Stderr, err)
			fmt.Fprintln(os.Stderr, "Process export stopped; no new manifest was committed.")
			return 130
		}
		fmt.Fprintln(os.Stderr, "SIPP native materializer stopped; committed input checkpoints and previously published snapshots are retained.")
		return 130
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
