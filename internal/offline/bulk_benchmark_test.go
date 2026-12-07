//go:build windows && amd64

package offline

// These are isolated writer experiments, not a replacement for bulkRows. The
// benchmark excludes archive reading, normalization, reconciliation, snapshots
// and validators. Its generated mix has the healthy 1,000-case fixture's six
// event-table row counts and also performs a copied-overlay duplicate pass.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

type bulkExperimentTable struct {
	name    string
	columns []string
	rows    []Row
	upsert  bool
}

type bulkExperimentWrite func(*ingester, bulkExperimentTable) (int64, error)

type bulkExperimentVariant struct {
	name  string
	jsonb bool
	write bulkExperimentWrite
}

func bulkExperimentMap(g *ingester, table string, rows []Row, upsert bool) error {
	if len(rows) == 0 {
		return nil
	}
	columnSet := map[string]bool{}
	for _, r := range rows {
		for k := range r {
			columnSet[k] = true
		}
	}
	columns := make([]string, 0, len(columnSet))
	for k := range columnSet {
		columns = append(columns, k)
	}
	sort.Strings(columns)
	extract := make([]string, len(columns))
	for i, c := range columns {
		extract[i] = "json_extract(value,'$." + c + "')"
	}
	verb := "INSERT OR IGNORE INTO "
	if upsert {
		verb = "INSERT OR REPLACE INTO "
	}
	sql := verb + table + "(" + strings.Join(columns, ",") + ") SELECT " + strings.Join(extract, ",") + " FROM json_each(?)"
	var buffer bytes.Buffer
	buffer.WriteByte('[')
	count := 0
	flush := func() error {
		if count == 0 {
			return nil
		}
		buffer.WriteByte(']')
		if err := g.db.Exec(sql, buffer.String()); err != nil {
			return err
		}
		buffer.Reset()
		buffer.WriteByte('[')
		count = 0
		return nil
	}
	for _, row := range rows {
		encoded, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if len(encoded) > 16<<20 {
			return errors.New("single normalized row exceeds 16 MiB SQLite transfer limit")
		}
		if count > 0 && (buffer.Len()+len(encoded) > 1<<20 || count >= 1024) {
			if err = flush(); err != nil {
				return err
			}
		}
		if count > 0 {
			buffer.WriteByte(',')
		}
		buffer.Write(encoded)
		count++
	}
	return flush()
}

func bulkExperimentVariants() []bulkExperimentVariant {
	return []bulkExperimentVariant{
		{"bound_scalar_oracle", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			verb := "INSERT OR IGNORE INTO "
			if table.upsert {
				verb = "INSERT OR REPLACE INTO "
			}
			sql := verb + table.name + "(" + strings.Join(table.columns, ",") + ") VALUES(" + strings.TrimSuffix(strings.Repeat("?,", len(table.columns)), ",") + ")"
			for _, row := range table.rows {
				values := make([]any, len(table.columns))
				for i, column := range table.columns {
					values[i] = row[column]
				}
				encoded, err := json.Marshal(values)
				if err != nil {
					return 0, err
				}
				if len(encoded) > 16<<20 {
					return 0, errors.New("single normalized row exceeds 16 MiB SQLite transfer limit")
				}
				if err := g.db.Exec(sql, values...); err != nil {
					return 0, err
				}
			}
			return 0, nil
		}},
		{"map_json_current", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			// Obtain wire bytes outside the benchmark timer: the existing
			// implementation does not expose its serialized payload length.
			return 0, bulkExperimentMap(g, table.name, table.rows, table.upsert)
		}},
		{"production", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			return 0, g.bulkRows(table.name, table.rows, table.upsert)
		}},
		{"production_json_fallback", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			g.bulkJSONMode = sqliteTransferJSON
			return 0, g.bulkRows(table.name, table.rows, table.upsert)
		}},
		{"production_bound_fallback", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			g.bulkJSONMode = sqliteTransferBound
			return 0, g.bulkRows(table.name, table.rows, table.upsert)
		}},
		{"schema_array_json", false, func(g *ingester, table bulkExperimentTable) (int64, error) {
			return bulkExperimentArrays(g, table, false)
		}},
		{"schema_array_jsonb", true, func(g *ingester, table bulkExperimentTable) (int64, error) {
			return bulkExperimentArrays(g, table, true)
		}},
	}
}

func bulkExperimentCheckCapability(tb testing.TB, g *ingester, variant bulkExperimentVariant) {
	tb.Helper()
	if variant.jsonb {
		if err := bulkExperimentJSONB(g.db); err != nil {
			tb.Skipf("JSONB capability unavailable: %v", err)
		}
	}
	if variant.name == "map_json_current" || variant.name == "production_json_fallback" || variant.name == "schema_array_json" {
		mode, err := chooseSQLiteTransfer(func(sql string, args ...any) ([][]any, error) {
			if strings.Contains(sql, "jsonb_each") {
				return nil, errors.New("no such table: jsonb_each")
			}
			return g.db.Query(sql, args...)
		})
		if err != nil {
			tb.Fatal(err)
		}
		if mode != sqliteTransferJSON {
			tb.Skip("lossless JSON scalar extraction unavailable")
		}
	}
}

// jsonb_each returns nested array values as SQLite's opaque JSONB, so scalar
// extraction need not translate each row back from text. No application code
// constructs JSONB bytes. Ordinary json_each is the compatibility experiment.
// Fixed column lists keep one cached SQL statement per table/variant, unlike
// embedding row literals into a fresh SQL string on every batch.
func bulkExperimentArrays(g *ingester, table bulkExperimentTable, jsonb bool) (int64, error) {
	if len(table.rows) == 0 {
		return 0, nil
	}
	fn, each := "json_extract", "json_each"
	if jsonb {
		fn, each = "jsonb_extract", "jsonb_each"
	}
	selection := make([]string, len(table.columns))
	for i := range table.columns {
		selection[i] = fn + "(value,'$[" + strconv.Itoa(i) + "]')"
	}
	verb := "INSERT OR IGNORE INTO "
	if table.upsert {
		verb = "INSERT OR REPLACE INTO "
	}
	sql := verb + table.name + "(" + strings.Join(table.columns, ",") + ") SELECT " + strings.Join(selection, ",") + " FROM " + each + "(?)"
	var buffer bytes.Buffer
	buffer.WriteByte('[')
	count := 0
	var wire int64
	flush := func() error {
		if count == 0 {
			return nil
		}
		buffer.WriteByte(']')
		wire += int64(buffer.Len())
		if err := g.db.Exec(sql, buffer.String()); err != nil {
			return err
		}
		buffer.Reset()
		buffer.WriteByte('[')
		count = 0
		return nil
	}
	values := make([]any, len(table.columns))
	for _, row := range table.rows {
		for i, column := range table.columns {
			values[i] = row[column]
		}
		encoded, err := json.Marshal(values)
		if err != nil {
			return wire, err
		}
		if len(encoded) > 16<<20 {
			return wire, fmt.Errorf("single normalized row exceeds 16 MiB SQLite transfer limit")
		}
		if count > 0 && (buffer.Len()+len(encoded) > 1<<20 || count >= 1024) {
			if err := flush(); err != nil {
				return wire, err
			}
		}
		if count > 0 {
			buffer.WriteByte(',')
		}
		buffer.Write(encoded)
		count++
	}
	err := flush()
	return wire, err
}

func bulkExperimentDB(tb testing.TB, path string) *ingester {
	tb.Helper()
	db, err := nativesqlite.Open(path, false)
	if err != nil {
		tb.Fatal(err)
	}
	g := &ingester{db: db, allowed: map[string]bool{}}
	if err := g.initialize(); err != nil {
		db.Close()
		tb.Fatal(err)
	}
	return g
}

func bulkExperimentJSONB(db *nativesqlite.DB) error {
	rows, err := db.Query(`SELECT typeof(value),jsonb_extract(value,'$[0]'),hex(jsonb_extract(value,'$[1]')),jsonb_extract(value,'$[2]'),jsonb_extract(value,'$[3]') FROM jsonb_each(?)`, `[[9007199254740993,"a\u0000b",null,-9223372036854775808]]`)
	if err != nil {
		return err
	}
	want := [][]any{{"blob", int64(9007199254740993), "610062", nil, int64(-9223372036854775808)}}
	if !reflect.DeepEqual(rows, want) {
		return fmt.Errorf("JSONB typed capability probe failed: %#v", rows)
	}
	return nil
}

func bulkExperimentColumns(tb testing.TB, db *nativesqlite.DB, name string) []string {
	tb.Helper()
	rows, err := db.Query("PRAGMA table_info(" + name + ")")
	if err != nil {
		tb.Fatal(err)
	}
	columns := make([]string, len(rows))
	for i, row := range rows {
		columns[i] = row[1].(string)
	}
	return columns
}

func bulkExperimentMix(tb testing.TB, db *nativesqlite.DB, cases int) []bulkExperimentTable {
	tb.Helper()
	names := append([]string{"cases", "source_status"}, append(append([]string{}, EventTables...), "inputs")...)
	tables := make([]bulkExperimentTable, len(names))
	byName := map[string]int{}
	for i, name := range names {
		tables[i] = bulkExperimentTable{name: name, columns: bulkExperimentColumns(tb, db, name), upsert: name == "cases" || name == "inputs"}
		byName[name] = i
	}
	add := func(table string, row Row) {
		at := byName[table]
		tables[at].rows = append(tables[at].rows, row)
	}
	const observed = "2026-01-10T01:00:00.000000+00:00"
	court := "PENGADILAN NEGERI NATIVE Ω"
	counts := map[string]int{"cost_transactions": 6, "history_events": 4, "hearing_schedule": 4, "judge_appointments": 4, "first_hearing_settings": 2, "decision_dates": 2}
	sourceRowCounts := map[string]int{Kinds[0]: 6, Kinds[1]: 4, Kinds[2]: 4, Kinds[3]: 6, Kinds[4]: 2}
	kinds := map[string]string{"cost_transactions": Kinds[0], "history_events": Kinds[1], "hearing_schedule": Kinds[2], "judge_appointments": Kinds[3], "first_hearing_settings": Kinds[3], "decision_dates": Kinds[4]}
	for i := 0; i < cases; i++ {
		number := fmt.Sprintf("%d/Pdt.G/2026/PN Native", i+1)
		cid := digestString(court + "\x00" + number)
		path := `C:\fixture\base\courts\native_fixture\cases\` + cid + ".json"
		add("cases", Row{"case_id": cid, "case_number": number, "court_name": court, "court_type": "PN", "classification": "Synthetic Ω & <test>\x00tail", "registration_date": "2026-01-01", "source_url": "https://sipp.native-fixture.invalid/show_detil/" + strconv.Itoa(i+1)})
		for _, kind := range Kinds {
			sid := digestString(cid + "|" + kind)
			add("source_status", Row{"source_id": sid, "case_id": cid, "kind": kind, "observed_at": observed, "origin": "archive", "status": "available", "source_url": "https://sipp.native-fixture.invalid/" + kind + "/" + strconv.Itoa(i+1), "body_sha256": digestString(kind), "source_path": path, "row_count": sourceRowCounts[kind], "quality_flags": "[]"})
		}
		for _, table := range EventTables {
			for j := 0; j < counts[table]; j++ {
				sid := digestString(cid + "|" + kinds[table])
				eventKey := digestString(cid + "|" + table + "|" + strconv.Itoa(j))
				row := Row{"row_id": digestString(sid + "|" + table + "|" + eventKey), "event_key": eventKey, "source_id": sid, "case_id": cid, "observed_at": observed, "quality_flags": "[]"}
				switch table {
				case "cost_transactions":
					row["table_index"], row["ledger_stage"], row["ledger_heading"] = 1, "first_instance", "BIAYA TINGKAT PERTAMA:"
					row["row_number"], row["transaction_date"], row["description"] = j+1, "2026-01-02", "Panjar & biaya Ω — catatan 'kutip'\x00tail"
					row["income_idr"], row["expense_idr"], row["balance_idr"], row["transaction_type"] = nil, int64(7500), int64(342500), "procedural_expense"
					if j == 0 {
						row["income_idr"], row["expense_idr"] = int64(350000+i), nil
						if i == 0 {
							row["income_idr"] = int64(9007199254740993)
						}
					}
				case "history_events":
					row["row_number"], row["event_date"], row["phase"], row["process"] = j+1, "2026-01-06", "Persidangan", "Pemeriksaan bukti & saksi Ω"
					row["event_type"], row["occurrence_status"] = "hearing_stage_recorded", "recorded_event_occurrence_unverified"
				case "hearing_schedule":
					row["row_number"], row["scheduled_date"], row["time_text"], row["start_time"] = j+1, "2026-01-06", "09:00 s/d Selesai", "09:00"
					row["end_time"], row["agenda"], row["room_parties"], row["postponement_reason"] = nil, "Pemeriksaan", "Ruang A", ""
					row["occurrence_status"], row["actual_date"] = "scheduled_occurrence_unverified", nil
				case "judge_appointments":
					row["seat_ordinal"], row["appointment_date"], row["role"], row["active_at_observation"] = j+1, "2026-01-01", "member", 1
					if j == 0 {
						row["role"] = "chair"
					}
				case "first_hearing_settings":
					row["row_number"], row["setting_date"], row["scheduled_date"] = j+1, "2026-01-02", "2026-01-06"
				case "decision_dates":
					row["decision_date"], row["label"], row["eligible_date"] = "2026-01-09", "Tanggal Putusan", 1
				}
				add(table, row)
			}
		}
		add("inputs", Row{"path": path, "sha256": digestString(path), "version": Version, "processed_utc": observed})
	}
	return tables
}

func bulkExperimentImage(tb testing.TB, db *nativesqlite.DB, tables []bulkExperimentTable) map[string][][]any {
	tb.Helper()
	image := map[string][][]any{}
	for _, table := range tables {
		selection := append([]string{}, table.columns...)
		for _, column := range table.columns {
			selection = append(selection, "typeof("+column+")")
		}
		rows, err := db.Query("SELECT " + strings.Join(selection, ",") + " FROM " + table.name + " ORDER BY " + table.columns[0])
		if err != nil {
			tb.Fatal(err)
		}
		image[table.name] = rows
	}
	return image
}

func TestBulkWriterExperimentEquivalence(t *testing.T) {
	var expected map[string][][]any
	for _, variant := range bulkExperimentVariants() {
		t.Run(variant.name, func(t *testing.T) {
			g := bulkExperimentDB(t, ":memory:")
			defer g.db.Close()
			bulkExperimentCheckCapability(t, g, variant)
			tables := bulkExperimentMix(t, g.db, 17)
			// A single row may exceed the ordinary 1 MiB transfer chunk. This
			// checks the same large-row and split behavior as production.
			tables[2].rows[1]["description"] = strings.Repeat("Ω\x00'\\\n", 220000)
			if err := g.db.Exec("CREATE TABLE transfer(k TEXT PRIMARY KEY,n INTEGER,v TEXT,z TEXT,r REAL)"); err != nil {
				t.Fatal(err)
			}
			tables = append(tables, bulkExperimentTable{name: "transfer", columns: []string{"k", "n", "v", "z", "r"}, rows: []Row{
				{"k": "min", "n": int64(-9223372036854775808), "v": "a\x00b", "z": nil, "r": 1.25},
				{"k": "max", "n": int64(9223372036854775807), "v": "", "z": "null", "r": nil},
				{"k": "json_number", "n": json.Number("9007199254740993"), "v": "Unicode — Ω", "z": "[]", "r": -0.5},
				{"k": "zero", "n": 0, "v": "literal \\u0000", "z": "", "r": 0.0},
				{"k": "bool", "n": true, "v": "'quoted'", "r": nil},
			}})
			last := &tables[len(tables)-1]
			for i := 0; i < 2100; i++ {
				last.rows = append(last.rows, Row{"k": fmt.Sprintf("split-%04d", i), "n": i, "v": "small"})
			}
			if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
				t.Fatal(err)
			}
			for pass := 0; pass < 2; pass++ {
				for _, table := range tables {
					if _, err := variant.write(g, table); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := g.db.Exec("COMMIT"); err != nil {
				t.Fatal(err)
			}
			got := bulkExperimentImage(t, g.db, tables)
			if expected == nil {
				expected = got
			} else if !reflect.DeepEqual(got, expected) {
				t.Fatal("schema-array writer changed a stored value, ID or SQLite storage class")
			}
			// A missing-table failure must not publish the earlier inserts.
			if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
				t.Fatal(err)
			}
			failure := bulkExperimentTable{name: "transfer", columns: []string{"k", "n", "v", "z", "r"}, rows: []Row{{"k": "rollback"}}}
			if _, err := variant.write(g, failure); err != nil {
				t.Fatal(err)
			}
			failure.name = "missing_transfer_table"
			if _, err := variant.write(g, failure); err == nil {
				t.Fatal("database failure was ignored")
			}
			if err := g.db.Exec("ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(bulkExperimentImage(t, g.db, tables), got) {
				t.Fatal("failed transaction changed stored rows")
			}
			oversized := bulkExperimentTable{name: "transfer", columns: []string{"k", "n", "v", "z", "r"}, rows: []Row{{"k": "oversize", "v": strings.Repeat("x", 16<<20)}}}
			if _, err := variant.write(g, oversized); err == nil {
				t.Fatal("oversized transfer row was accepted")
			}
			if !reflect.DeepEqual(bulkExperimentImage(t, g.db, tables), got) {
				t.Fatal("oversized row changed stored rows")
			}
		})
	}
}

// BenchmarkBulkWriterAlternatives times encoding plus SQL insertion/duplicate
// conflict handling, including transaction commits and database close. Schema creation, test data
// generation and post-write counts are excluded. Every iteration gets a fresh
// database; memory isolates CPU/ABI cost, WAL adds normal file-backed writes.
// Transactions hold 32 cases, like the normal eight-worker ingestion path. It
// does not model reconciliation SELECTs, listing journals, or sidecars.
func BenchmarkBulkWriterAlternatives(b *testing.B) {
	for _, storage := range []string{"memory", "wal"} {
		for _, variant := range bulkExperimentVariants() {
			b.Run(storage+"/"+variant.name, func(b *testing.B) {
				b.StopTimer()
				seed := bulkExperimentDB(b, ":memory:")
				b.Cleanup(func() { seed.db.Close() })
				bulkExperimentCheckCapability(b, seed, variant)
				tables := bulkExperimentMix(b, seed.db, 1000)
				seed.db.Close()
				var logicalBytes, rows, wire int64
				for _, table := range tables {
					rows += int64(len(table.rows)) * 2
					for _, row := range table.rows {
						for _, value := range row {
							if text, ok := value.(string); ok {
								logicalBytes += int64(len(text)) * 2
							}
						}
					}
				}
				directory := b.TempDir()
				for iteration := 0; iteration < b.N; iteration++ {
					path := ":memory:"
					if storage == "wal" {
						path = filepath.Join(directory, strconv.Itoa(iteration)+".sqlite")
					}
					g := bulkExperimentDB(b, path)
					wire = 0
					b.StartTimer()
					for pass := 0; pass < 2; pass++ {
						for start := 0; start < 1000; start += 32 {
							end := start + 32
							if end > 1000 {
								end = 1000
							}
							if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
								b.Fatal(err)
							}
							for _, table := range tables {
								perCase := len(table.rows) / 1000
								table.rows = table.rows[start*perCase : end*perCase]
								bytes, err := variant.write(g, table)
								if err != nil {
									b.Fatal(err)
								}
								wire += bytes
							}
							if err := g.db.Exec("COMMIT"); err != nil {
								b.Fatal(err)
							}
						}
					}
					b.StopTimer()
					for _, table := range tables {
						count, err := g.db.Query("SELECT COUNT(*) FROM " + table.name)
						if err != nil || len(count) != 1 || count[0][0] != int64(len(table.rows)) {
							b.Fatalf("row count %s: %#v %v", table.name, count, err)
						}
					}
					b.StartTimer()
					if err := g.db.Close(); err != nil {
						b.Fatal(err)
					}
					b.StopTimer()
				}
				if variant.name == "map_json_current" {
					// Count transfer bytes outside the timed path, including every
					// chunk delimiter with the production row/byte split rules.
					for _, table := range tables {
						perCase := len(table.rows) / 1000
						for start := 0; start < 1000; start += 32 {
							end := start + 32
							if end > 1000 {
								end = 1000
							}
							length, count := 1, 0
							for _, row := range table.rows[start*perCase : end*perCase] {
								encoded, err := json.Marshal(row)
								if err != nil {
									b.Fatal(err)
								}
								if count > 0 && (length+len(encoded) > 1<<20 || count >= 1024) {
									wire += int64(length+1) * 2
									length, count = 1, 0
								}
								if count > 0 {
									length++
								}
								length += len(encoded)
								count++
							}
							if count > 0 {
								wire += int64(length+1) * 2
							}
						}
					}
				}
				b.SetBytes(logicalBytes)
				if wire > 0 {
					b.ReportMetric(float64(wire), "wire_B/op")
				}
				b.ReportMetric(float64(rows), "rows/op")
				b.ReportAllocs()
			})
		}
	}
}
