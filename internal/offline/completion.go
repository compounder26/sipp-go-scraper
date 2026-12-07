package offline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

const completionFormat = "sipp-process-completion-v1"
const completionReferenceBody = "\x00reference-report-body"

// CompletionOptions describe an offline, read-only check. Only base archives
// define the population. Output is optional for VerifyCompletion and required
// for WriteCompletionReport. Verification never acquires a database writer lease.
type CompletionOptions struct {
	Archives, Overlays                         []string
	Database, AuditLive, Output                string
	VerifyObjects                              bool
	Workers                                    int
	ReferencePython, ReferenceScript           string
	Diagnostics                                io.Writer
	MainCache                                  string
	mainCache                                  *completionMainCache
	started                                    time.Time
	protectedSourceRoots, protectedSourceFiles []string
	additionalOutputs                          []string // Other fixed-path outputs sharing this source guard.
}

// CompletionReferenceRequired preserves the Python domain for exceptional
// inputs whose semantics are not yet supplied by the native raw evaluator.
type CompletionReferenceRequired struct{ Reason string }

func (e *CompletionReferenceRequired) Error() string {
	return "completion reference required: " + e.Reason
}

func completionFailure(err error) Row {
	class := completionErrorClass(err)
	if class == "" {
		class = "ValueError"
		var pe *os.PathError
		if errors.As(err, &pe) {
			class = "OSError"
			if os.IsNotExist(err) {
				class = "FileNotFoundError"
			}
			if os.IsPermission(err) {
				class = "PermissionError"
			}
		}
	}
	return Row{"format": completionFormat, "coverage_complete": false, "exit_code": 1, "operational_error": class + ":" + err.Error()}
}

func completionPaths(opts CompletionOptions) (CompletionOptions, error) {
	var err error
	opts.Archives = append([]string{}, opts.Archives...)
	opts.Overlays = append([]string{}, opts.Overlays...)
	for _, paths := range [][]string{opts.Archives, opts.Overlays} {
		for i := range paths {
			paths[i], err = resolveDestination(paths[i])
			if err != nil {
				return opts, err
			}
		}
	}
	if opts.Database != "" {
		opts.Database, err = resolveDestination(opts.Database)
		if err != nil {
			return opts, err
		}
	}
	if opts.AuditLive != "" {
		opts.AuditLive, err = resolveDestination(opts.AuditLive)
		if err != nil {
			return opts, err
		}
	}
	return opts, nil
}

func completionWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func completionSamePath(a, b string) bool {
	if filepath.Clean(a) == filepath.Clean(b) || strings.EqualFold(filepath.Clean(a), filepath.Clean(b)) {
		return true
	}
	ai, ae := os.Stat(a)
	bi, be := os.Stat(b)
	return ae == nil && be == nil && os.SameFile(ai, bi)
}

// Validate through existing ancestors before mkdir/open, including sidecar
// names even when the SQLite engine has not created those files yet.
func completionOutputPath(opts CompletionOptions) (string, error) {
	if opts.Output == "" {
		return "", errors.New("completion output is required")
	}
	output, err := resolveDestination(opts.Output)
	if err != nil {
		return "", err
	}
	for _, root := range append(append(append([]string{}, opts.Archives...), opts.Overlays...), opts.protectedSourceRoots...) {
		if completionWithin(root, output) {
			return "", errors.New("completion_output_must_stay_outside_immutable_archives")
		}
	}
	for _, source := range opts.protectedSourceFiles {
		if completionSamePath(source, output) {
			return "", errors.New("completion_output_must_stay_outside_immutable_archives")
		}
	}
	if opts.AuditLive != "" && completionWithin(filepath.Dir(opts.AuditLive), output) {
		return "", errors.New("completion_output_must_stay_outside_audit_sources")
	}
	if opts.Database != "" {
		for _, path := range []string{opts.Database, opts.Database + "-wal", opts.Database + "-shm", opts.Database + "-journal"} {
			resolved, err := resolveDestination(path)
			if err != nil {
				return "", err
			}
			if completionSamePath(resolved, output) {
				return "", errors.New("completion_output_must_not_replace_sqlite_database")
			}
		}
	}
	return output, nil
}

// WriteCompletionReport publishes a complete JSON document atomically. A stop
// never publishes a partial or operational-error document. Source/output safety
// failures return a report to the caller without writing into protected inputs.
func WriteCompletionReport(ctx context.Context, opts CompletionOptions) (Row, error) {
	opts.started = time.Now()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resolved, err := completionPaths(opts)
	if err != nil {
		return completionFailure(err), err
	}
	if resolved.MainCache != "" {
		resolved.MainCache, err = resolveDestination(resolved.MainCache)
		if err != nil {
			return completionFailure(err), err
		}
		for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
			resolved.additionalOutputs = append(resolved.additionalOutputs, resolved.MainCache+suffix)
		}
	}
	if opts.Diagnostics != nil {
		fmt.Fprintln(opts.Diagnostics, "SIPP completion: protecting input/output aliases")
	}
	if err = completionProtectAliases(ctx, &resolved); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return completionFailure(err), err
	}
	output, err := completionOutputPath(resolved)
	if err != nil {
		return completionFailure(err), err
	}
	resolved.Output = output
	if resolved.MainCache != "" {
		for _, path := range resolved.additionalOutputs {
			guard := resolved
			guard.Output = path
			if _, err = completionOutputPath(guard); err != nil {
				return completionFailure(err), err
			}
			if completionSamePath(path, output) {
				err = errors.New("completion cache must not alias report")
				return completionFailure(err), err
			}
		}
		if err = os.MkdirAll(filepath.Dir(resolved.MainCache), 0755); err != nil {
			return completionFailure(err), err
		}
		resolved.mainCache, err = openCompletionMainCache(resolved.MainCache)
		if err != nil {
			return completionFailure(err), err
		}
		defer resolved.mainCache.close()
	}
	report, err := VerifyCompletion(ctx, resolved)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	var reference *CompletionReferenceRequired
	if errors.As(err, &reference) && opts.ReferencePython != "" && opts.ReferenceScript != "" {
		if opts.Diagnostics != nil {
			fmt.Fprintln(opts.Diagnostics, "SIPP completion compatibility fallback: "+reference.Reason)
		}
		report, err = completionReference(ctx, resolved)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
	}
	if err != nil {
		report = completionFailure(err)
	}
	if publishErr := publishCompletionReport(ctx, resolved, report); publishErr != nil {
		if errors.Is(publishErr, context.Canceled) || errors.Is(publishErr, context.DeadlineExceeded) {
			return nil, publishErr
		}
		return completionFailure(publishErr), publishErr
	}
	return report, err
}

// A linked court or metadata file is still an immutable input when its actual
// location lies outside the archive root. Index link targets once before any
// output creation, including nested directory links and existing hardlinks.
func completionProtectAliases(ctx context.Context, opts *CompletionOptions) error {
	var outputs []string
	var outputInfos []os.FileInfo
	for _, path := range append([]string{opts.Output}, opts.additionalOutputs...) {
		output, err := resolveDestination(path)
		if err != nil {
			return err
		}
		outputs = append(outputs, output)
		if info, err := os.Stat(output); err == nil && completionOutputMayHaveHardlinks(output, info) {
			outputInfos = append(outputInfos, info)
		}
	}
	visited := map[string]bool{}
	var walk func(string) error
	walk = func(root string) error {
		canonical, err := resolveDestination(root)
		if err != nil {
			return err
		}
		if visited[canonical] {
			return nil
		}
		visited[canonical] = true
		return filepath.WalkDir(canonical, func(path string, entry fs.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil {
				if path == canonical && os.IsNotExist(walkErr) {
					return nil
				}
				return walkErr
			}
			if entry.Type()&os.ModeSymlink != 0 {
				target, err := resolveDestination(path)
				if os.IsNotExist(err) {
					link, readErr := os.Readlink(path)
					if readErr != nil {
						return readErr
					}
					if !filepath.IsAbs(link) {
						link = filepath.Join(filepath.Dir(path), link)
					}
					target, err = resolveDestination(link)
				}
				if err != nil {
					return err
				}
				info, err := os.Stat(target)
				if os.IsNotExist(err) {
					// Unselected dangling links are ignored by the reference. Their
					// target still cannot become this command's output directory.
					opts.protectedSourceRoots = append(opts.protectedSourceRoots, target)
					for _, output := range outputs {
						if completionWithin(target, output) {
							return errors.New("completion_output_must_stay_outside_immutable_archives")
						}
					}
					return nil
				}
				if err != nil {
					return err
				}
				if info.IsDir() {
					opts.protectedSourceRoots = append(opts.protectedSourceRoots, target)
					for _, output := range outputs {
						if completionWithin(target, output) {
							return errors.New("completion_output_must_stay_outside_immutable_archives")
						}
					}
					return walk(target)
				}
				opts.protectedSourceFiles = append(opts.protectedSourceFiles, target)
				for _, output := range outputs {
					if completionSamePath(target, output) {
						return errors.New("completion_output_must_stay_outside_immutable_archives")
					}
				}
			}
			if len(outputInfos) > 0 && !entry.IsDir() {
				info, err := entry.Info()
				if err != nil {
					return err
				}
				for _, outputInfo := range outputInfos {
					if os.SameFile(outputInfo, info) {
						return errors.New("completion_output_must_stay_outside_immutable_archives")
					}
				}
			}
			return nil
		})
	}
	for _, root := range append(append([]string{}, opts.Archives...), opts.Overlays...) {
		if err := walk(root); err != nil {
			return err
		}
	}
	return nil
}

func completionReference(ctx context.Context, opts CompletionOptions) (Row, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Stage in the already validated output directory. Python receives only this
	// generated name, never an unvalidated user output or a source path to write.
	if _, err := completionOutputPath(opts); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(opts.Output), 0755); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(filepath.Dir(opts.Output), ".completion-reference-*.json")
	if err != nil {
		return nil, err
	}
	temporary := file.Name()
	file.Close()
	defer os.Remove(temporary)
	args := []string{opts.ReferenceScript}
	for _, base := range opts.Archives {
		args = append(args, "--base", base)
	}
	for _, overlay := range opts.Overlays {
		args = append(args, "--overlay", overlay)
	}
	if opts.Database != "" {
		args = append(args, "--database", opts.Database)
	}
	if opts.VerifyObjects {
		args = append(args, "--verify-objects")
	}
	args = append(args, "--output", temporary)
	command := exec.CommandContext(ctx, opts.ReferencePython, args...)
	var stdout bytes.Buffer
	command.Stdout = &stdout
	if err = command.Run(); ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		var exited *exec.ExitError
		if !errors.As(err, &exited) || (exited.ExitCode() != 1 && exited.ExitCode() != 2) {
			return nil, fmt.Errorf("completion reference failed: %w", err)
		}
	}
	raw, err := os.ReadFile(temporary)
	if err != nil {
		return nil, err
	}
	report, err := decodeJSON(raw)
	if err != nil {
		// Python permits NaN and unpaired JSON surrogates. Preserve its exact
		// report bytes rather than round-tripping that domain through encoding/json.
		lines := bytes.Split(bytes.TrimSpace(stdout.Bytes()), []byte{'\n'})
		if len(lines) == 0 {
			return nil, err
		}
		report, err = decodeJSON(lines[len(lines)-1])
		if err != nil {
			return nil, err
		}
		report["format"] = completionFormat
	}
	if report["format"] != completionFormat {
		return nil, errors.New("invalid completion reference report")
	}
	if _, ok := report["coverage_complete"].(bool); !ok {
		return nil, errors.New("invalid completion reference coverage flag")
	}
	number, ok := report["exit_code"].(json.Number)
	if !ok {
		return nil, errors.New("invalid completion reference exit code")
	}
	code, err := number.Int64()
	if err != nil || code < 0 || code > 2 {
		return nil, errors.New("invalid completion reference exit code")
	}
	report["exit_code"] = int(code)
	report[completionReferenceBody] = raw
	return report, nil
}

func publishCompletionReport(ctx context.Context, opts CompletionOptions, report Row) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	output, err := completionOutputPath(opts)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(output), 0755); err != nil {
		return err
	}
	// Recheck after directory creation in case an existing ancestor was an alias.
	checked, err := completionOutputPath(opts)
	if err != nil {
		return err
	}
	if !completionSamePath(output, checked) {
		return errors.New("completion_output_path_changed")
	}
	f, err := os.CreateTemp(filepath.Dir(output), ".completion-*.tmp")
	if err != nil {
		return err
	}
	temporary := f.Name()
	defer os.Remove(temporary)
	defer f.Close()
	if raw, ok := report[completionReferenceBody].([]byte); ok {
		if _, err = f.Write(raw); err != nil {
			return err
		}
	} else {
		encoder := json.NewEncoder(f)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		if err = encoder.Encode(report); err != nil {
			return err
		}
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	checked, err = completionOutputPath(opts)
	if err != nil {
		return err
	}
	if !completionSamePath(output, checked) {
		return errors.New("completion_output_path_changed")
	}
	return os.Rename(temporary, output)
}

type completionDBCase struct {
	casewide           bool
	sources, snapshots [][]any
}

type completionBlob string

func completionSQLValue(value, storage any) any {
	if storage == "blob" {
		if body, ok := value.([]byte); ok {
			return completionBlob(string(body))
		}
		return completionBlob(stringValue(value))
	}
	return value
}

func completionDBTextGuard(values []any) error {
	for _, value := range values {
		if text, ok := value.(string); ok && !utf8.ValidString(text) {
			return &CompletionReferenceRequired{Reason: "SQLite invalid UTF-8 TEXT requires reference decoding"}
		}
	}
	return nil
}

type completionDatabase struct {
	db              *nativesqlite.DB
	path            string
	tables, columns map[string]bool
	metadata        Row
	counts          map[string]int
	examples        []Row
}

func newCompletionDatabase(path string) (*completionDatabase, error) {
	db, err := nativesqlite.Open(path, true)
	if err != nil {
		return nil, completionError{Class: "OperationalError", Message: completionSQLiteMessage(err)}
	}
	d := &completionDatabase{db: db, path: path, tables: map[string]bool{}, columns: map[string]bool{}, metadata: Row{}, counts: map[string]int{}, examples: []Row{}}
	fail := func(err error) (*completionDatabase, error) {
		db.Close()
		return nil, completionError{Class: "OperationalError", Message: completionSQLiteMessage(err)}
	}
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table'")
	if err != nil {
		return fail(err)
	}
	for _, row := range rows {
		if err := completionDBTextGuard(row); err != nil {
			db.Close()
			return nil, err
		}
		d.tables[stringValue(row[0])] = true
	}
	if d.tables["metadata"] {
		rows, err = db.Query("SELECT key,value,typeof(key),typeof(value) FROM metadata")
		if err != nil {
			return fail(err)
		}
		for _, row := range rows {
			if err := completionDBTextGuard(row); err != nil {
				db.Close()
				return nil, err
			}
			if row[2] == "text" {
				key := stringValue(row[0])
				if row[3] == "real" || (row[3] == "blob" && (key == "casewide_export_status" || key == "model_snapshot_status" || key == "process_augmentation_status")) {
					db.Close()
					return nil, &CompletionReferenceRequired{Reason: "SQLite metadata storage type requires reference report serialization"}
				}
				d.metadata[stringValue(row[0])] = completionSQLValue(row[1], row[3])
			}
		}
	}
	rows, err = db.Query("PRAGMA table_info(model_snapshots)")
	if err != nil {
		return fail(err)
	}
	for _, row := range rows {
		if err := completionDBTextGuard(row); err != nil {
			db.Close()
			return nil, err
		}
		d.columns[stringValue(row[1])] = true
	}
	return d, nil
}

func completionSQLiteMessage(err error) string {
	message := err.Error()
	if strings.HasPrefix(message, "SQLite (") {
		if p := strings.Index(message, "): "); p >= 0 {
			return message[p+3:]
		}
	}
	return message
}

var errCompletionChunkLimit = errors.New("completion database chunk exceeds 128 MiB")

func (d *completionDatabase) preload(ctx context.Context, ids []string) (map[string]*completionDBCase, error) {
	result := make(map[string]*completionDBCase, len(ids))
	for _, id := range ids {
		result[id] = &completionDBCase{}
	}
	wanted, args, err := sqliteWantedIDs(ids)
	if err != nil {
		return nil, err
	}
	var bytes int
	read := func(sql string, visit func([]any)) error {
		return d.db.Each(wanted+sql, args, func(row []any) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := completionDBTextGuard(row); err != nil {
				return err
			}
			for _, v := range row {
				length := len(stringValue(v))
				if body, ok := v.([]byte); ok {
					length = len(body)
				}
				bytes += 64 + length*2
			}
			if bytes > 128<<20 {
				return errCompletionChunkLimit
			}
			visit(row)
			return nil
		})
	}
	if d.tables["cases_clean"] {
		err := read("SELECT wanted.value FROM wanted JOIN cases_clean AS candidate ON candidate.case_id=wanted.value", func(row []any) {
			if c := result[stringValue(row[0])]; c != nil {
				c.casewide = true
			}
		})
		if err != nil {
			return nil, err
		}
	}
	if d.tables["source_status"] {
		err := read("SELECT wanted.value,candidate.kind,candidate.body_sha256,candidate.observed_at,candidate.status,typeof(candidate.kind),typeof(candidate.body_sha256),typeof(candidate.observed_at),typeof(candidate.status) FROM wanted JOIN source_status AS candidate ON candidate.case_id=wanted.value", func(row []any) {
			if c := result[stringValue(row[0])]; c != nil {
				values := make([]any, 4)
				for i := range values {
					values[i] = completionSQLValue(row[i+1], row[i+5])
				}
				c.sources = append(c.sources, values)
			}
		})
		if err != nil {
			return nil, err
		}
	}
	if d.columns["case_id"] && d.columns["snapshot_label"] && d.columns["temporal_mode"] && d.columns["prediction_cutoff_utc"] {
		err := read("SELECT wanted.value,candidate.snapshot_label,candidate.prediction_cutoff_utc,typeof(candidate.snapshot_label),typeof(candidate.prediction_cutoff_utc) FROM wanted JOIN model_snapshots AS candidate ON candidate.case_id=wanted.value WHERE candidate.temporal_mode='known_time'", func(row []any) {
			if c := result[stringValue(row[0])]; c != nil {
				c.snapshots = append(c.snapshots, []any{completionSQLValue(row[1], row[3]), completionSQLValue(row[2], row[4])})
			}
		})
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

var completionCoreKinds = map[string]bool{"show_biaya_perkara": true, "show_riwayat_perkara": true, "show_jadwal_sidang": true, "show_penetapan": true, "show_putusan": true}

func (d *completionDatabase) checkCase(cid string, facts CompletionFacts, raw CompletionCaseResult, c *completionDBCase) error {
	d.counts["evaluated_base_cases"]++
	issues := []string{}
	if !c.casewide {
		d.counts["missing_base_casewide_rows"]++
		issues = append(issues, "casewide_row_missing")
	}
	type tuple struct{ kind, sha, stamp any }
	matching, absent := map[tuple]bool{}, map[tuple]bool{}
	var expectedLatest any
	for _, row := range c.sources {
		key := tuple{row[0], row[1], row[2]}
		switch stringValue(row[3]) {
		case "available", "no_data", "no_parsed_rows", "empty_response":
			matching[key] = true
		case "not_advertised":
			absent[key] = true
		}
		var err error
		expectedLatest, err = completionLatest(expectedLatest, row[2])
		if err != nil {
			return err
		}
	}
	kinds := make([]string, 0, len(raw.Coverage))
	for kind := range raw.Coverage {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		if !completionCoreKinds[kind] {
			continue
		}
		source := raw.Coverage[kind]
		missing, prefix := false, ""
		switch source.Status {
		case "verified_response":
			missing = !matching[tuple{kind, source.BodySHA256, source.ObservedAt}]
			prefix = "source_observation_missing:"
		case "verified_not_advertised":
			missing = true
			prefix = "verified_absence_observation_missing:"
			for _, sha := range source.BodySHA256Candidates {
				if absent[tuple{kind, sha, source.ObservedAt}] {
					missing = false
					break
				}
			}
		}
		if missing {
			d.counts["missing_verified_source_observations"]++
			issues = append(issues, prefix+kind)
		}
	}
	registration := Instant(facts.Registration)
	registrationFound := false
	var latest any
	for _, row := range c.snapshots {
		if row[0] == "registration" && row[1] == registration {
			registrationFound = true
		}
		if row[0] == "latest_observation" {
			var err error
			latest, err = completionLatest(latest, row[1])
			if err != nil {
				return err
			}
		}
	}
	if !registrationFound {
		d.counts["missing_registration_snapshots"]++
		issues = append(issues, "registration_snapshot_missing")
	}
	for _, kind := range kinds {
		source := raw.Coverage[kind]
		if completionCoreKinds[kind] && (source.Status == "verified_response" || source.Status == "verified_not_advertised") {
			var err error
			expectedLatest, err = completionLatest(expectedLatest, source.ObservedAt)
			if err != nil {
				return err
			}
		}
	}
	stale := false
	if completionTruthy(expectedLatest) {
		if !completionTruthy(latest) {
			stale = true
		} else {
			greater, err := completionGreater(expectedLatest, latest)
			if err != nil {
				return err
			}
			stale = greater
		}
	}
	if stale {
		d.counts["missing_or_stale_latest_snapshots"]++
		issues = append(issues, "latest_snapshot_missing_or_stale")
	}
	if len(issues) > 0 {
		d.counts["cases_with_database_gaps"]++
		if len(d.examples) < 30 {
			d.examples = append(d.examples, Row{"case_id": cid, "case_number": facts.Number, "issues": issues})
		}
	}
	return nil
}

func completionTruthy(v any) bool {
	switch value := v.(type) {
	case completionBlob:
		return len(value) > 0
	case int:
		return value != 0
	case int64:
		return value != 0
	case float64:
		return value != 0
	case json.Number:
		number, ok := new(big.Rat).SetString(string(value))
		return !ok || number.Sign() != 0
	}
	return truth(v)
}
func completionLatest(a, b any) (any, error) {
	if !completionTruthy(b) {
		return a, nil
	}
	// Numeric observations are an uncommon timestamp/reporting domain. Keep
	// using the independent reference policy for their mixed-type semantics.
	switch b.(type) {
	case int, int64, float64, json.Number:
		return nil, &CompletionReferenceRequired{Reason: "numeric SQLite observation timestamp requires reference storage semantics"}
	}
	if !completionTruthy(a) {
		return b, nil
	}
	greater, err := completionGreater(b, a)
	if err != nil {
		return nil, err
	}
	if greater {
		return b, nil
	}
	return a, nil
}
func completionGreater(a, b any) (bool, error) {
	if x, ok := a.(string); ok {
		if y, ok := b.(string); ok {
			return x > y, nil
		}
	}
	if x, ok := a.(completionBlob); ok {
		if y, ok := b.(completionBlob); ok {
			return x > y, nil
		}
	}
	if x, ok := completionNumeric(a); ok {
		if y, ok := completionNumeric(b); ok {
			return x.Cmp(y) > 0, nil
		}
	}
	return false, &CompletionReferenceRequired{Reason: fmt.Sprintf("SQLite timestamp comparison between %s and %s requires reference", completionReportTypeName(a), completionReportTypeName(b))}
}
func completionNumeric(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case int64:
		return new(big.Rat).SetInt64(n), true
	case float64:
		if math.IsInf(n, 0) || math.IsNaN(n) {
			return nil, false
		}
		return new(big.Rat).SetFloat64(n), true
	case int:
		return new(big.Rat).SetInt64(int64(n)), true
	}
	return nil, false
}
func completionReportTypeName(v any) string {
	switch v.(type) {
	case string:
		return "str"
	case completionBlob:
		return "bytes"
	case int, int64:
		return "int"
	case float64:
		return "float"
	case nil:
		return "NoneType"
	}
	return "object"
}

func (d *completionDatabase) finish() (Row, error) {
	stale := []string{}
	if d.metadata["model_snapshot_status"] != "current" {
		stale = append(stale, "model_snapshot_status_not_current")
	}
	if d.metadata["casewide_export_status"] != "complete" && d.metadata["casewide_export_status"] != "selection_complete" {
		stale = append(stale, "casewide_export_status_not_complete")
	}
	for _, field := range []string{"missing_base_casewide_rows", "missing_verified_source_observations", "missing_registration_snapshots", "missing_or_stale_latest_snapshots", "cases_with_database_gaps"} {
		if _, ok := d.counts[field]; !ok {
			d.counts[field] = 0
		}
	}
	var count any = int64(0)
	if d.tables["cases_clean"] {
		rows, err := d.db.Query("SELECT COUNT(*) FROM cases_clean")
		if err != nil {
			return nil, completionError{Class: "OperationalError", Message: completionSQLiteMessage(err)}
		}
		count = rows[0][0]
	}
	result := Row{"path": d.path, "casewide_rows": count, "metadata_issues": stale, "gap_examples": d.examples, "casewide_export_status": d.metadata["casewide_export_status"], "model_snapshot_status": d.metadata["model_snapshot_status"], "process_augmentation_status": d.metadata["process_augmentation_status"], "export_complete": d.counts["cases_with_database_gaps"] == 0 && len(stale) == 0, "source_verification_scope": "Core five normalized source kinds; conditional ending routes are checked in raw archives."}
	for k, v := range d.counts {
		result[k] = v
	}
	return result, nil
}

func completionExecution(ctx context.Context, archives []string) ([]Row, error) {
	result := []Row{}
	for _, archive := range archives {
		for _, filename := range []string{"process_backfill_progress.json", "browser_process_summary.json", "process_job_status.json"} {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			path := filepath.Join(archive, filename)
			if _, err := os.Stat(path); os.IsNotExist(err) {
				continue
			} else if err != nil {
				return nil, err
			}
			value, err := completionReadJSON(ctx, path)
			if err != nil {
				return nil, err
			}
			mapping, err := completionMapping(value)
			if err != nil {
				return nil, err
			}
			data := mapping.Values
			result = append(result, Row{"archive": archive, "file": filename, "run_finished": completionReportJSONValue(data["run_finished"]), "finished_utc": completionReportJSONValue(data["finished_utc"]), "interrupted": completionReportJSONValue(data["interrupted"]), "selected_cases": completionReportJSONValue(data["selected_cases"]), "reported_complete_base_cohort": completionReportJSONValue(data["complete_base_cohort"])})
		}
	}
	return result, nil
}

func completionReportJSONValue(value any) any {
	if mapping, ok := value.(*completionMap); ok {
		plain := Row{}
		for key, value := range mapping.Values {
			plain[key] = completionReportJSONValue(value)
		}
		return plain
	}
	if items, ok := value.([]any); ok {
		plain := make([]any, len(items))
		for i, value := range items {
			plain[i] = completionReportJSONValue(value)
		}
		return plain
	}
	return value
}

// VerifyCompletion reduces ordered worker results only after each bounded chunk
// has joined. The sole coordinator owns SQLite and every aggregation counter.
func VerifyCompletion(ctx context.Context, opts CompletionOptions) (Row, error) {
	started := opts.started
	if started.IsZero() {
		started = time.Now()
	}
	progress := func(phase string, done, total int, extra any) {
		if opts.Diagnostics == nil {
			return
		}
		elapsed := time.Since(started).Seconds()
		row := Row{"phase": phase, "completed_cases": done, "total_cases": total, "elapsed_seconds": elapsed, "details": extra}
		if done > 0 {
			row["cases_per_second"] = float64(done) / elapsed
			row["eta_seconds"] = float64(total-done) * elapsed / float64(done)
		}
		raw, _ := json.Marshal(row)
		fmt.Fprintln(opts.Diagnostics, "SIPP completion progress: "+string(raw))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Workers < 1 || opts.Workers > 16 {
		return nil, errors.New("workers must be between 1 and 16")
	}
	if len(opts.Archives) == 0 {
		return nil, errors.New("at least one base archive required")
	}
	var err error
	opts, err = completionPaths(opts)
	if err != nil {
		return nil, err
	}
	archives := append(append([]string{}, opts.Archives...), opts.Overlays...)
	for _, archive := range archives {
		if _, err := os.Stat(filepath.Join(archive, "writer.lock")); err == nil {
			return nil, errors.New("active_or_unresolved_archive_writer_lock:" + archive)
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	progress("frame", 0, 0, nil)
	frame, err := buildCompletionFrame(ctx, opts.Archives)
	if err != nil {
		return nil, err
	}
	progress("index", 0, len(frame.Order), nil)
	overlays, err := completionOverlayStores(ctx, opts.Overlays)
	if err != nil {
		return nil, err
	}
	stores := append(frame.Stores, overlays...)
	byID := make(map[string][]CompletionStore, len(frame.Order))
	for _, store := range stores {
		for cid := range store.RecordIDs {
			if _, ok := frame.Facts[cid]; ok {
				byID[cid] = append(byID[cid], store)
			}
		}
		for cid := range store.SideIDs {
			if !store.RecordIDs[cid] {
				if _, ok := frame.Facts[cid]; ok {
					byID[cid] = append(byID[cid], store)
				}
			}
		}
	}
	var database *completionDatabase
	if opts.Database != "" {
		database, err = newCompletionDatabase(opts.Database)
		if err != nil {
			return nil, err
		}
		defer database.db.Close()
	}
	covered := 0
	gaps := []Row{}
	byTab := map[[2]string]int{}
	byCourt := map[string]map[string]int{}
	evaluator := newCompletionEvaluator(newCompletionObjectCache(64<<20, opts.Workers))
	evaluator.mainCache = opts.mainCache
	reference := &completionCaseReference{ctx: ctx, opts: opts}
	defer reference.close()
	lastProgress := time.Time{}
	type evaluated struct {
		value CompletionCaseResult
		err   error
	}
	for after := 0; after < len(frame.Order); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		limit := min(128, len(frame.Order)-after)
		var contexts map[string]*completionDBCase
		var preloadErr error
		for {
			if database != nil {
				contexts, preloadErr = database.preload(ctx, frame.Order[after:after+limit])
			}
			if errors.Is(preloadErr, errCompletionChunkLimit) && limit > 1 {
				limit = max(1, limit/2)
				continue
			}
			break
		}
		if errors.Is(preloadErr, context.Canceled) || errors.Is(preloadErr, context.DeadlineExceeded) {
			return nil, preloadErr
		}
		ids := frame.Order[after : after+limit]
		results := make([]evaluated, len(ids))
		jobs := make(chan int)
		var wg sync.WaitGroup
		for worker := 0; worker < min(opts.Workers, len(ids)); worker++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range jobs {
					if err := ctx.Err(); err != nil {
						results[i].err = err
						continue
					}
					cid := ids[i]
					results[i].value, results[i].err = evaluator.Evaluate(ctx, cid, frame.Facts[cid], byID[cid], opts.VerifyObjects)
					var required *CompletionReferenceRequired
					if errors.As(results[i].err, &required) && opts.ReferencePython != "" && opts.ReferenceScript != "" {
						results[i].value, results[i].err = reference.evaluate(cid, frame.Facts[cid], byID[cid], required.Reason)
					}
				}
			}()
		}
		for i := range ids {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		for i, cid := range ids {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if results[i].err != nil {
				return nil, results[i].err
			}
			// Schema/preload failures are observed only after the first raw case,
			// matching Python's raw-before-database exception precedence.
			if preloadErr != nil {
				var reference *CompletionReferenceRequired
				if errors.As(preloadErr, &reference) {
					return nil, preloadErr
				}
				return nil, completionError{Class: "OperationalError", Message: completionSQLiteMessage(preloadErr)}
			}
			facts, result := frame.Facts[cid], results[i].value
			if database != nil {
				if err := database.checkCase(cid, facts, result, contexts[cid]); err != nil {
					return nil, err
				}
			}
			counts := byCourt[facts.Court]
			if counts == nil {
				counts = map[string]int{}
				byCourt[facts.Court] = counts
			}
			counts["expected_cases"]++
			if result.Covered {
				covered++
				counts["covered_cases"]++
			} else {
				counts["gap_cases"]++
				if len(gaps) < 30 {
					gaps = append(gaps, Row{"case_id": cid, "court_name": facts.Court, "case_number": facts.Number, "missing_kinds": result.Missing, "problems": result.Problems})
				}
			}
			for kind, source := range result.Coverage {
				byTab[[2]string{kind, source.Status}]++
			}
		}
		after += limit
		if err := opts.mainCache.commit(); err != nil {
			return nil, err
		}
		if time.Since(lastProgress) >= 5*time.Second || after == len(frame.Order) {
			reasons := reference.stats()
			count := 0
			for _, n := range reasons {
				count += n
			}
			progress("cases", after, len(frame.Order), Row{"native_cases": after - count, "reference_cases": count, "reference_cases_by_reason": reasons, "object_cache": evaluator.cache.Stats(), "parser_checkpoint": opts.mainCache.stats()})
			lastProgress = time.Now()
		}
	}
	tabKeys := make([][2]string, 0, len(byTab))
	for k := range byTab {
		tabKeys = append(tabKeys, k)
	}
	sort.Slice(tabKeys, func(i, j int) bool {
		if tabKeys[i][0] != tabKeys[j][0] {
			return tabKeys[i][0] < tabKeys[j][0]
		}
		return tabKeys[i][1] < tabKeys[j][1]
	})
	tabCoverage := []Row{}
	for _, k := range tabKeys {
		tabCoverage = append(tabCoverage, Row{"kind": k[0], "status": k[1], "cases": byTab[k]})
	}
	courts := make([]string, 0, len(byCourt))
	for court := range byCourt {
		courts = append(courts, court)
	}
	sort.Strings(courts)
	courtCoverage := []Row{}
	for _, court := range courts {
		row := Row{"court_name": court}
		for k, v := range byCourt[court] {
			row[k] = v
		}
		courtCoverage = append(courtCoverage, row)
	}
	execution, err := completionExecution(ctx, archives)
	if err != nil {
		return nil, err
	}
	rawComplete := opts.VerifyObjects && len(frame.Order) > 0 && covered == len(frame.Order)
	report := Row{"format": completionFormat, "verified_utc": utcNow(), "scope": "Observed base registrations in 2026; required process routes, not national population or feature-value coverage.", "registration_from": "2026-01-01", "registration_to_exclusive": "2027-01-01", "base_archives": opts.Archives, "overlay_archives": opts.Overlays, "verify_objects": opts.VerifyObjects, "expected_base_cases": len(frame.Order), "verified_covered_cases": covered, "missing_or_unknown_cases": len(frame.Order) - covered, "gap_examples": gaps, "tab_coverage": tabCoverage, "court_coverage": courtCoverage, "execution": execution, "raw_route_coverage_complete": rawComplete, "limitations": []string{"Collected responses and confirmed absent advertised routes differ from populated predictor values.", "Original receipt timestamps are retained. This does not establish historical publication, atomic observations, completed hearings or censoring.", "Failed/deferred run metadata cannot erase an independently verified positive response."}, "database_export_complete": nil}
	complete := rawComplete
	if database != nil {
		dbResult, err := database.finish()
		if err != nil {
			return nil, err
		}
		report["database"] = dbResult
		dbComplete := len(frame.Order) > 0 && dbResult["export_complete"] == true
		report["database_export_complete"] = dbComplete
		complete = complete && dbComplete
	}
	report["coverage_complete"] = complete
	report["exit_code"] = 2
	if complete {
		report["exit_code"] = 0
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return report, nil
}
