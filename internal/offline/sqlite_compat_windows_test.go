//go:build windows && amd64

package offline

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

func TestSQLitePreflight(t *testing.T) {
	mode, err := probeSQLite()
	if err != nil || mode == sqliteTransferAuto {
		t.Fatalf("preflight: %v %v", mode, err)
	}
	t.Logf("SQLite %s: %s", nativesqlite.Version(), mode)
}

func TestBoundBulkValuesOrderingConflictsAndRollback(t *testing.T) {
	g := temporaryIngester(t)
	g.bulkJSONMode = sqliteTransferBound
	if err := g.db.Exec("CREATE TABLE transfer(k TEXT PRIMARY KEY,n INTEGER,v TEXT,z TEXT,b INTEGER,r REAL)"); err != nil {
		t.Fatal(err)
	}
	rows := []Row{
		{"k": "first", "n": int64(9223372036854775807), "v": "a\x00b — é 😀", "z": nil, "b": true, "r": 1.25},
		{"k": "min", "n": int64(-9223372036854775808), "v": "", "z": "null", "b": false, "r": -2.5},
		{"k": "precise", "n": json.Number("9007199254740993")},
	}
	// More than 999 bound values and multiple output batches, with a short tail.
	for i := 0; i < 1100; i++ {
		rows = append(rows, Row{"k": fmt.Sprintf("extra-%04d", i), "n": int64(i)})
	}
	rows = append(rows, Row{"k": "first", "n": 0, "v": "ignored"})
	if err := g.db.Script("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	if err := g.bulkRows("transfer", rows, false); err != nil {
		t.Fatal(err)
	}
	got, err := g.db.Query("SELECT n,v,z,b,r,typeof(n),hex(v) FROM transfer WHERE k='first'")
	want := [][]any{{int64(9223372036854775807), "a\x00b — é 😀", nil, int64(1), float64(1.25), "integer", "61006220E2809420C3A920F09F9880"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("scalar loss: %#v %v", got, err)
	}
	got, err = g.db.Query("SELECT n FROM transfer ORDER BY rowid LIMIT 4")
	if err != nil || !reflect.DeepEqual(got, [][]any{{int64(9223372036854775807)}, {int64(-9223372036854775808)}, {int64(9007199254740993)}, {int64(0)}}) {
		t.Fatalf("order/int64 loss: %#v %v", got, err)
	}
	if err := g.bulkRows("transfer", []Row{{"k": "first", "v": "replace\x00complete"}, {"k": "first", "v": "last\x00value"}}, true); err != nil {
		t.Fatal(err)
	}
	got, err = g.db.Query("SELECT v,n FROM transfer WHERE k='first'")
	if err != nil || !reflect.DeepEqual(got, [][]any{{"last\x00value", nil}}) {
		t.Fatalf("replace/null semantics: %#v %v", got, err)
	}
	if err := g.bulkRows("transfer", []Row{{"k": "large-1", "v": strings.Repeat("a", 600<<10)}, {"k": "large-2", "v": strings.Repeat("b", 600<<10)}}, false); err != nil {
		t.Fatal(err)
	}
	if err := g.bulkRows("transfer", []Row{{"k": "too-large", "v": strings.Repeat("x", 16<<20)}}, false); err == nil || !strings.Contains(err.Error(), "16 MiB") {
		t.Fatalf("row resource limit lost: %v", err)
	}
	if err := g.db.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	got, err = g.db.Query("SELECT COUNT(*) FROM transfer")
	if err != nil || !reflect.DeepEqual(got, [][]any{{int64(0)}}) {
		t.Fatalf("partial rows survived rollback: %#v %v", got, err)
	}
}

func TestBoundIngestionSnapshotsAndCheckpointResume(t *testing.T) {
	g := temporaryIngester(t)
	g.bulkJSONMode = sqliteTransferBound
	// Legacy records without a court name can carry an arbitrary case ID.
	id := "legacy\x00case"
	input := preparedInput{id: id, path: "legacy.json", sha: "sha", result: Normalized{
		CaseID:  id,
		Case:    Row{"case_id": id, "case_number": "1/2026\x00civil", "registration_date": "2026-01-01"},
		Sources: []Row{{"source_id": "source", "case_id": id, "kind": "show_biaya_perkara", "observed_at": Instant("2026-01-10"), "origin": "base", "status": "available", "row_count": 1, "quality_flags": "[]"}},
		Events:  map[string][]Row{"cost_transactions": {{"row_id": "cost", "event_key": "key", "case_id": id, "source_id": "source", "transaction_date": "2026-01-02", "ledger_stage": "first_instance", "transaction_type": "income", "income_idr": int64(9007199254740993), "quality_flags": "[]"}}},
	}}
	for i := 0; i < 2; i++ {
		if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
			t.Fatal(err)
		}
		if err := g.applyChunk([]preparedInput{input}); err != nil {
			t.Fatal(err)
		}
		if err := g.db.Exec("COMMIT"); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"cases", "source_status", "cost_transactions", "inputs"} {
		got, err := g.db.Query("SELECT COUNT(*) FROM " + table)
		if err != nil || !reflect.DeepEqual(got, [][]any{{int64(1)}}) {
			t.Fatalf("rerun duplicated %s: %#v %v", table, got, err)
		}
	}
	cases, err := loadSnapshotChunk(context.Background(), g.db, "", 64)
	if err != nil || len(cases) != 1 || stringValue(cases[0].caseRow["case_id"]) != id || cases[0].caseRow["case_number"] != "1/2026\x00civil" || len(cases[0].sources) != 1 || len(cases[0].events["cost_transactions"]) != 1 {
		t.Fatalf("snapshot read lost legacy values: %#v %v", cases, err)
	}
	rows, err := computeSnapshotChunk(context.Background(), cases, SnapshotOptions{Options: Options{Workers: 2}})
	if err != nil || len(rows) != 2 {
		t.Fatalf("snapshot calculation: %#v %v", rows, err)
	}
	if err = g.db.Exec(snapshotSchema("compat_snapshots", false)); err != nil {
		t.Fatal(err)
	}
	if err = g.bulkRows("compat_snapshots", rows, false); err != nil {
		t.Fatal(err)
	}
	got, err := g.db.Query("SELECT case_number,all_ledger_income_idr_to_date FROM compat_snapshots WHERE snapshot_label='latest_observation'")
	if err != nil || !reflect.DeepEqual(got, [][]any{{"1/2026\x00civil", int64(9007199254740993)}}) {
		t.Fatalf("snapshot output lost values: %#v %v", got, err)
	}
}

func TestBoundWantedIDsPreserveNULAndDuplicateOrder(t *testing.T) {
	g := temporaryIngester(t)
	for _, ids := range [][]string{nil, {"a\x00b", "a", "a\x00b"}} {
		query, args, err := sqliteWantedIDs(ids)
		if err != nil {
			t.Fatal(err)
		}
		got, err := g.db.Query(query+"SELECT value FROM wanted", args...)
		var want [][]any
		for _, id := range ids {
			want = append(want, []any{id})
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("case-ID loss: %#v %v", got, err)
		}
	}
}
