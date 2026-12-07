//go:build windows && amd64

package offline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

func temporaryIngester(t *testing.T) *ingester {
	t.Helper()
	db, err := nativesqlite.Open(filepath.Join(t.TempDir(), "out.sqlite"), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	g := &ingester{db: db, allowed: map[string]bool{}}
	if err = g.initialize(); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestBulkSQLiteTypesAndTransactionFailure(t *testing.T) {
	g := temporaryIngester(t)
	if err := g.db.Exec("CREATE TABLE transfer(k TEXT PRIMARY KEY,n INTEGER,v TEXT,z TEXT)"); err != nil {
		t.Fatal(err)
	}
	if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	rows := []Row{{"k": "unicode —", "n": int64(9007199254740993), "v": "a\x00b", "z": nil}, {"k": "min", "n": int64(-9223372036854775808), "v": "", "z": "null"}}
	if err := g.bulkRows("transfer", rows, false); err != nil {
		t.Fatal(err)
	}
	got, err := g.db.Query("SELECT n,v,z,typeof(n),hex(v) FROM transfer WHERE k=?", "unicode —")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]any{{int64(9007199254740993), "a\x00b", nil, "integer", "610062"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("typed values: %#v", got)
	}
	if err = g.bulkRows("table_missing", rows, false); err == nil {
		t.Fatal("missing table did not fail")
	}
	if err = g.db.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	got, err = g.db.Query("SELECT COUNT(*) FROM transfer")
	if err != nil || got[0][0] != int64(0) {
		t.Fatalf("partial transaction escaped: %#v %v", got, err)
	}
}

func TestDatabaseContainmentBeforeDirectoryCreation(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, "base")
	if err := os.MkdirAll(filepath.Join(base, "courts"), 0755); err != nil {
		t.Fatal(err)
	}
	outputDir := filepath.Join(base, "must-not-be-created")
	_, err := Ingest(context.Background(), Options{Archives: []string{base}, Database: filepath.Join(outputDir, "out.sqlite"), Workers: 1, BatchSize: 1})
	if err == nil {
		t.Fatal("database accepted under source")
	}
	if _, e := os.Stat(outputDir); !os.IsNotExist(e) {
		t.Fatal("source directory mutated before rejection")
	}
	audit := filepath.Join(root, "audit", "live-evidence")
	if err = os.MkdirAll(audit, 0755); err != nil {
		t.Fatal(err)
	}
	_, err = Ingest(context.Background(), Options{Archives: []string{base}, AuditLive: audit, Database: filepath.Join(root, "audit", "must-not-exist.sqlite"), Workers: 1, BatchSize: 1})
	if err == nil {
		t.Fatal("database accepted in audit objects root")
	}
	if _, e := os.Stat(filepath.Join(root, "audit", "must-not-exist.sqlite")); !os.IsNotExist(e) {
		t.Fatal("audit source modified")
	}
}

func TestCanceledIngestDoesNotCreateOutput(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, "base")
	os.MkdirAll(filepath.Join(base, "courts"), 0755)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	output := filepath.Join(root, "absent", "out.sqlite")
	_, err := Ingest(ctx, Options{Archives: []string{base}, Database: output, Workers: 1, BatchSize: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want cancellation: %v", err)
	}
	if _, e := os.Stat(filepath.Dir(output)); !os.IsNotExist(e) {
		t.Fatal("canceled preflight created output")
	}
}

func TestDecisionGuardUsesMergedRegistration(t *testing.T) {
	row := Row{"decision_date": "2026-01-02", "observed_at": "2026-10-01T00:00:00.000000+00:00", "eligible_date": 1, "quality_flags": "[]"}
	decisionGuard(row, "2026-01-03")
	if row["eligible_date"] != 0 {
		t.Fatal("decision before canonical registration accepted")
	}
	decisionGuard(row, "")
	if row["eligible_date"] != 1 || row["quality_flags"] != "[]" {
		t.Fatalf("empty registration incorrectly treated as NULL: %#v", row)
	}
}

func TestInvalidMiddleInputLeavesNoRowsOrCheckpoint(t *testing.T) {
	g := temporaryIngester(t)
	court := "PENGADILAN NEGERI TEST"
	makeInput := func(number, path string) preparedInput {
		id := Digest([]byte(court + "\x00" + number))
		return preparedInput{path: path, id: id, sha: "inputsha", result: Normalized{CaseID: id, Case: Row{"case_id": id, "case_number": number, "court_name": court, "registration_date": "2026-01-01"}}}
	}
	first, last := makeInput("1/2026", "first.json"), makeInput("2/2026", "last.json")
	invalid := makeInput("3/2026", "invalid.json")
	invalid.result.Case["classification"] = map[string]any{"bad": "binding"}
	if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	if err := g.applyChunk([]preparedInput{first, invalid, last}); err != nil {
		t.Fatal(err)
	}
	if err := g.db.Exec("COMMIT"); err != nil {
		t.Fatal(err)
	}
	r, err := g.db.Query("SELECT path FROM inputs ORDER BY path")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r, [][]any{{"first.json"}, {"last.json"}}) {
		t.Fatalf("bad checkpoint: %#v", r)
	}
	r, err = g.db.Query("SELECT COUNT(*) FROM cases")
	if err != nil || r[0][0] != int64(2) {
		t.Fatalf("input was partly committed: %#v %v", r, err)
	}
}
