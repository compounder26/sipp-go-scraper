//go:build windows && amd64

package offline

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

func completionFixture(t *testing.T, count int) (string, []string) {
	t.Helper()
	base := filepath.Join(t.TempDir(), "base")
	court := filepath.Join(base, "courts", "pn-test")
	if err := os.MkdirAll(court, 0755); err != nil {
		t.Fatal(err)
	}
	rows := []Row{}
	ids := []string{}
	for i := 0; i < count; i++ {
		number := string(rune('A'+i)) + "/2026"
		cid := Digest([]byte("pn-test\x00" + number))
		ids = append(ids, cid)
		rows = append(rows, Row{"court_key": "pn-test", "case_id": cid, "case_number": number, "register_date": "2026-01-02"})
	}
	data, _ := json.Marshal(Row{"rows": rows})
	if err := os.WriteFile(filepath.Join(court, "listing_pages.jsonl"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	return base, ids
}

func completionTestDB(t *testing.T, sql string) (string, *nativesqlite.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.sqlite")
	db, err := nativesqlite.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Script(sql); err != nil {
		db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return path, db
}

func TestCompletionEmptyFrameSparseCountersAndOptionalTables(t *testing.T) {
	base, _ := completionFixture(t, 0)
	path, _ := completionTestDB(t, `CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('model_snapshot_status','current'),('casewide_export_status','complete');CREATE TABLE source_status(unrelated);CREATE TABLE cases_clean(unrelated);INSERT INTO cases_clean VALUES('extra');`)
	before, _ := os.ReadFile(path)
	report, err := VerifyCompletion(context.Background(), CompletionOptions{Archives: []string{base}, Database: path, VerifyObjects: true, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	database := report["database"].(Row)
	if _, ok := database["evaluated_base_cases"]; ok {
		t.Fatal("empty frame acquired eager evaluated counter")
	}
	if database["casewide_rows"] != int64(1) || database["export_complete"] != true || report["database_export_complete"] != false || report["exit_code"] != 2 {
		t.Fatalf("unexpected empty report: %#v", report)
	}
	after, _ := os.ReadFile(path)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("read-only verification modified SQLite")
	}
}

func TestCompletionDatabaseBulkChecksPreserveBlobAndSnapshotViews(t *testing.T) {
	path, db := completionTestDB(t, `CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('model_snapshot_status','current'),('casewide_export_status','selection_complete');CREATE TABLE cases_clean(case_id TEXT PRIMARY KEY) WITHOUT ROWID;CREATE TABLE source_status(case_id TEXT,kind,body_sha256,observed_at,status,PRIMARY KEY(case_id,kind)) WITHOUT ROWID;CREATE TABLE snapshots(case_id,snapshot_label,temporal_mode,prediction_cutoff_utc);CREATE VIEW model_snapshots AS SELECT * FROM snapshots;`)
	stamp := "2026-01-02T00:00:00.000000+00:00"
	if err := db.Exec("INSERT INTO cases_clean VALUES(?)", "case"); err != nil {
		t.Fatal(err)
	}
	for kind := range completionCoreKinds {
		if err := db.Exec("INSERT INTO source_status VALUES(?,?,?,?,?)", "case", kind, "sha", stamp, "not_advertised"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec("INSERT INTO snapshots VALUES(?,?,?,?)", "case", "registration", "known_time", Instant("2026-01-02")); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO snapshots VALUES(?,?,?,?)", "case", "latest_observation", "known_time", stamp); err != nil {
		t.Fatal(err)
	}
	check, err := newCompletionDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	defer check.db.Close()
	contexts, err := check.preload(context.Background(), []string{"case"})
	if err != nil {
		t.Fatal(err)
	}
	coverage := map[string]CompletionCoverage{}
	for kind := range completionCoreKinds {
		coverage[kind] = CompletionCoverage{Status: "verified_not_advertised", ObservedAt: stamp, BodySHA256Candidates: []string{"other", "sha"}}
	}
	if err := check.checkCase("case", CompletionFacts{Number: "number", Registration: "2026-01-02"}, CompletionCaseResult{Coverage: coverage}, contexts["case"]); err != nil {
		t.Fatal(err)
	}
	result, err := check.finish()
	if err != nil {
		t.Fatal(err)
	}
	if result["export_complete"] != true {
		t.Fatalf("matching absence/view/without-rowid failed: %#v", result)
	}
	if err := db.Exec("UPDATE source_status SET body_sha256=CAST(body_sha256 AS BLOB) WHERE kind='show_putusan'"); err != nil {
		t.Fatal(err)
	}
	check2, err := newCompletionDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	defer check2.db.Close()
	contexts, err = check2.preload(context.Background(), []string{"case"})
	if err != nil {
		t.Fatal(err)
	}
	if err := check2.checkCase("case", CompletionFacts{Number: "number", Registration: "2026-01-02"}, CompletionCaseResult{Coverage: coverage}, contexts["case"]); err != nil {
		t.Fatal(err)
	}
	result, err = check2.finish()
	if err != nil {
		t.Fatal(err)
	}
	if result["missing_verified_source_observations"] != 1 {
		t.Fatalf("BLOB digest falsely matched TEXT: %#v", result)
	}
}

func TestCompletionGapLimitsSparseCourtsAndExecutionOrdering(t *testing.T) {
	base, _ := completionFixture(t, 35)
	for _, filename := range []string{"process_job_status.json", "browser_process_summary.json", "process_backfill_progress.json"} {
		if err := os.WriteFile(filepath.Join(base, filename), []byte(`{"selected_cases":999,"run_finished":true}`), 0600); err != nil {
			t.Fatal(err)
		}
	}
	report, err := VerifyCompletion(context.Background(), CompletionOptions{Archives: []string{base}, Workers: 8})
	if err != nil {
		t.Fatal(err)
	}
	if report["expected_base_cases"] != 35 || len(report["gap_examples"].([]Row)) != 30 {
		t.Fatalf("wrong frame or truncation: %#v", report)
	}
	court := report["court_coverage"].([]Row)[0]
	if _, ok := court["covered_cases"]; ok {
		t.Fatal("sparse court counter emitted zero covered")
	}
	execution := report["execution"].([]Row)
	want := []string{"process_backfill_progress.json", "browser_process_summary.json", "process_job_status.json"}
	for i, row := range execution {
		if row["file"] != want[i] {
			t.Fatal(execution)
		}
	}
}

func TestCompletionOutputProtectsArchivesAuditDatabaseSidecarsAndHardlinks(t *testing.T) {
	base, _ := completionFixture(t, 0)
	root := t.TempDir()
	database := filepath.Join(root, "database.sqlite")
	if err := os.WriteFile(database, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	audit := filepath.Join(root, "audit", "live-evidence")
	if err := os.MkdirAll(audit, 0755); err != nil {
		t.Fatal(err)
	}
	outputs := []string{filepath.Join(base, "absent", "report.json"), filepath.Join(filepath.Dir(audit), "absent", "report.json"), database, database + "-wal", database + "-shm", database + "-journal"}
	alias := filepath.Join(root, "alias.sqlite")
	if err := os.Link(database, alias); err == nil {
		outputs = append(outputs, alias)
	}
	for _, output := range outputs {
		_, err := WriteCompletionReport(context.Background(), CompletionOptions{Archives: []string{base}, Database: database, AuditLive: audit, Output: output, Workers: 1})
		if err == nil {
			t.Fatalf("accepted protected output %s", output)
		}
	}
	if _, err := os.Stat(filepath.Join(base, "absent")); !os.IsNotExist(err) {
		t.Fatal("protected archive directory created")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(audit), "absent")); !os.IsNotExist(err) {
		t.Fatal("protected audit directory created")
	}
	if raw, _ := os.ReadFile(database); string(raw) != "source" {
		t.Fatal("database modified")
	}
}

func TestCompletionCancellationAndOperationalPublication(t *testing.T) {
	base, _ := completionFixture(t, 0)
	output := filepath.Join(t.TempDir(), "new", "report.json")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := WriteCompletionReport(ctx, CompletionOptions{Archives: []string{base}, Output: output, Workers: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(output)); !os.IsNotExist(err) {
		t.Fatal("canceled verifier created output")
	}
	if err := os.WriteFile(filepath.Join(base, "writer.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	report, err := WriteCompletionReport(context.Background(), CompletionOptions{Archives: []string{base}, Output: output, Workers: 1})
	if err == nil || report["exit_code"] != 1 {
		t.Fatalf("expected operational failure: %#v %v", report, err)
	}
	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatalf("read report: %v; result=%#v verification_error=%v", err, report, err)
	}
	if !strings.Contains(string(raw), "active_or_unresolved_archive_writer_lock:") {
		t.Fatal(string(raw))
	}
	files, _ := filepath.Glob(filepath.Join(filepath.Dir(output), ".completion-*.tmp"))
	if len(files) != 0 {
		t.Fatal("temporary report leaked", files)
	}
}

func TestCompletionOutputProtectsLinkedSourceMetadata(t *testing.T) {
	base, _ := completionFixture(t, 0)
	listing := filepath.Join(base, "courts", "pn-test", "listing_pages.jsonl")
	alias := filepath.Join(t.TempDir(), "listing-alias.json")
	if err := os.Link(listing, alias); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(listing)
	_, err := WriteCompletionReport(context.Background(), CompletionOptions{Archives: []string{base}, Output: alias, Workers: 1})
	if err == nil {
		t.Fatal("hardlinked source output accepted")
	}
	if after, _ := os.ReadFile(listing); !reflect.DeepEqual(before, after) {
		t.Fatal("hardlinked source modified")
	}
	external := filepath.Join(t.TempDir(), "external-court")
	if err := os.MkdirAll(external, 0755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "courts", "linked-court")
	if err := os.Symlink(external, link); err != nil {
		t.Skipf("directory symlink unavailable: %v", err)
	}
	output := filepath.Join(external, "must-not-exist", "report.json")
	_, err = WriteCompletionReport(context.Background(), CompletionOptions{Archives: []string{base}, Output: output, Workers: 1})
	if err == nil {
		t.Fatal("output under linked court accepted")
	}
	if _, err := os.Stat(filepath.Dir(output)); !os.IsNotExist(err) {
		t.Fatal("linked court mutated")
	}
}

func TestCompletionDatabaseLatestScopeAndIssueOrder(t *testing.T) {
	check := &completionDatabase{counts: map[string]int{}, examples: []Row{}}
	stamp := "2026-01-03T00:00:00.000000+00:00"
	coverage := map[string]CompletionCoverage{}
	for kind := range completionCoreKinds {
		coverage[kind] = CompletionCoverage{Status: "verified_response", ObservedAt: stamp, BodySHA256: "sha"}
	}
	coverage["show_mediasi"] = CompletionCoverage{Status: "verified_response", ObservedAt: "2026-12-01T00:00:00.000000+00:00", BodySHA256: "conditional"}
	rows := &completionDBCase{sources: [][]any{{"conditional", "irrelevant", "2026-02-01T00:00:00.000000+00:00", "failed"}}, snapshots: [][]any{{"wrong_label", Instant("2026-01-02")}, {"latest_observation", stamp}}}
	if err := check.checkCase("cid", CompletionFacts{Number: "N", Registration: "2026-01-02"}, CompletionCaseResult{Coverage: coverage}, rows); err != nil {
		t.Fatal(err)
	}
	want := []string{"casewide_row_missing", "source_observation_missing:show_biaya_perkara", "source_observation_missing:show_jadwal_sidang", "source_observation_missing:show_penetapan", "source_observation_missing:show_putusan", "source_observation_missing:show_riwayat_perkara", "registration_snapshot_missing", "latest_snapshot_missing_or_stale"}
	if !reflect.DeepEqual(check.examples[0]["issues"], want) {
		t.Fatalf("wrong gap order: %#v", check.examples)
	}
	check = &completionDatabase{counts: map[string]int{}, examples: []Row{}}
	rows = &completionDBCase{casewide: true, snapshots: [][]any{{"registration", Instant("2026-01-02")}, {"latest_observation", "2026-03-01T00:00:00.000000+00:00"}}}
	if err := check.checkCase("cid", CompletionFacts{Registration: "2026-01-02"}, CompletionCaseResult{Coverage: map[string]CompletionCoverage{"show_mediasi": coverage["show_mediasi"]}}, rows); err != nil {
		t.Fatal(err)
	}
	if check.counts["cases_with_database_gaps"] != 0 {
		t.Fatal("conditional raw time incorrectly staled latest snapshot", check.counts)
	}
}

func TestCompletionNumericTimestampComparisonKeepsSQLitePrecision(t *testing.T) {
	greater, err := completionGreater(int64(9007199254740993), float64(9007199254740992))
	if err != nil || !greater {
		t.Fatalf("lost integer precision: %v %v", greater, err)
	}
	greater, err = completionGreater(int64(-9223372036854775808), float64(-9223372036854775808))
	if err != nil || greater {
		t.Fatalf("wrong int64 minimum comparison: %v %v", greater, err)
	}
	for _, zero := range []any{int(0), int64(0), float64(0), json.Number("0.0")} {
		if completionTruthy(zero) {
			t.Fatalf("numeric zero became true: %T", zero)
		}
		latest, err := completionLatest(nil, zero)
		if err != nil || latest != nil {
			t.Fatalf("zero timestamp included: %v %v", latest, err)
		}
	}
	_, err = completionLatest(nil, int64(9007199254740993))
	var reference *CompletionReferenceRequired
	if !errors.As(err, &reference) {
		t.Fatalf("numeric SQLite domain must preserve reference wrapper precision: %v", err)
	}
}

func TestCompletionPreloadRespectsSQLiteCaseIDCollation(t *testing.T) {
	path, db := completionTestDB(t, `CREATE TABLE cases_clean(case_id TEXT COLLATE NOCASE);CREATE TABLE source_status(case_id TEXT COLLATE NOCASE,kind,body_sha256,observed_at,status);CREATE TABLE model_snapshots(case_id TEXT COLLATE NOCASE,snapshot_label,temporal_mode,prediction_cutoff_utc);INSERT INTO cases_clean VALUES('CASE');INSERT INTO source_status VALUES('CASE','show_putusan','sha','stamp','available');INSERT INTO model_snapshots VALUES('CASE','registration','known_time','stamp');`)
	_ = db
	check, err := newCompletionDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	defer check.db.Close()
	contexts, err := check.preload(context.Background(), []string{"case"})
	if err != nil {
		t.Fatal(err)
	}
	if !contexts["case"].casewide || len(contexts["case"].sources) != 1 || len(contexts["case"].snapshots) != 1 {
		t.Fatalf("bulk membership lost SQLite collation match: %#v", contexts["case"])
	}
}
