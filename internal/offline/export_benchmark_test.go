//go:build windows && amd64

package offline

// This is an isolated transport experiment, not a production CSV exporter.
// REAL/BLOB interchange and Python's embedded-newline CSV behavior require
// separate production work. The guarded fixture is checked byte-for-byte
// against its already completed Python export after every timed iteration.

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

var exportExperimentTables = []struct {
	name string
	join bool
}{
	{"cases", false}, {"source_status", true}, {"cost_transactions", true},
	{"history_events", true}, {"hearing_schedule", true}, {"judge_appointments", true},
	{"first_hearing_settings", true}, {"decision_dates", true}, {"quality_events", false},
	{"listing_observations", true}, {"model_snapshots", false},
}

const exportExperimentBatchRows = 256
const exportExperimentMaxRowBytes = 64 << 10

type exportExperimentPlan struct {
	name, direct, jsonRow, jsonBatch string
	columns                          []string
	maxJSONBytes                     int64
}

// BenchmarkExportTransportFixture reads an existing isolated database in
// read-only mode. It performs all eleven complete CSV exports, including
// dynamic headers, the reference joins, UTF-8 BOM, CRLF, flush and close.
// No archive or database is created/modified. Ordinary go test skips it.
//
// $env:SIPP_EXPORT_BENCHMARK='1'
// $env:SIPP_EXPORT_DATABASE='<module>/research/.tmp/native-*/repeat-1/native/sipp_process.sqlite'
// go test ./internal/offline -run '^$' -bench '^BenchmarkExportTransportFixture$' -benchtime 1x -count 3 -benchmem
func BenchmarkExportTransportFixture(b *testing.B) {
	if os.Getenv("SIPP_EXPORT_BENCHMARK") != "1" {
		b.Skip("set SIPP_EXPORT_BENCHMARK=1 for an isolated completed fixture")
	}
	b.StopTimer()
	tempRoot := exportExperimentCanonical(b, filepath.Join("..", "..", "research", ".tmp"))
	database := exportExperimentCanonical(b, os.Getenv("SIPP_EXPORT_DATABASE"))
	relative, err := filepath.Rel(tempRoot, database)
	if err != nil || relative == "." || !completionWithin(tempRoot, database) || !strings.HasPrefix(strings.Split(relative, string(os.PathSeparator))[0], "native-") || filepath.Base(database) != "sipp_process.sqlite" {
		b.Fatal("database must be an explicit research/.tmp/native-*/.../sipp_process.sqlite fixture")
	}
	info, err := os.Stat(database)
	if err != nil || !info.Mode().IsRegular() {
		b.Fatalf("database must name an existing regular file: %v", err)
	}
	oracle := exportExperimentCanonical(b, filepath.Join(filepath.Dir(database), "csv"))
	if !completionWithin(tempRoot, oracle) {
		b.Fatal("CSV oracle escapes isolated temporary root")
	}
	db, err := nativesqlite.Open(database, true)
	if err != nil {
		b.Fatal(err)
	}
	plans, err := exportExperimentPlans(db, true)
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		b.Fatal(err)
	}
	expected := make(map[string][sha256.Size]byte)
	var expectedBytes int64
	for _, plan := range plans {
		path := filepath.Join(oracle, plan.name+".csv")
		data, err := os.ReadFile(path)
		if err != nil {
			b.Fatal(err)
		}
		if !bytes.HasPrefix(data, []byte{0xef, 0xbb, 0xbf}) || !bytes.Contains(data, []byte("\r\n")) {
			b.Fatalf("reference CSV lacks BOM/CRLF: %s", path)
		}
		expected[plan.name] = sha256.Sum256(data)
		expectedBytes += int64(len(data))
		b.Logf("table=%s columns=%d max_JSON_row_bytes=%d", plan.name, len(plan.columns), plan.maxJSONBytes)
	}
	for _, variant := range []struct {
		name, transport string
		workers         int
	}{
		{"each", "each", 1}, {"json_row", "json_row", 1}, {"json_batch_256", "json_batch", 1},
		{"each_parallel_8", "each", 8}, {"json_row_parallel_8", "json_row", 8}, {"json_batch_256_parallel_8", "json_batch", 8},
	} {
		b.Run(variant.name, func(b *testing.B) {
			b.StopTimer()
			scratch, err := os.MkdirTemp(tempRoot, "native-export-profile-")
			if err != nil {
				b.Fatal(err)
			}
			// Resolve and check the fresh scratch root before registering recursive
			// removal; it is a sibling of archives, never inside an input fixture.
			scratch = exportExperimentCanonical(b, scratch)
			if filepath.Dir(scratch) != tempRoot || !strings.HasPrefix(filepath.Base(scratch), "native-export-profile-") {
				b.Fatal("unexpected scratch path")
			}
			b.Cleanup(func() {
				if err := os.RemoveAll(scratch); err != nil {
					b.Error(err)
				}
			})
			b.SetBytes(expectedBytes)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StartTimer()
				err = exportExperimentRun(database, scratch, variant.transport, variant.workers)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				for name, digest := range expected {
					data, err := os.ReadFile(filepath.Join(scratch, name+".csv"))
					if err != nil {
						b.Fatal(err)
					}
					if sha256.Sum256(data) != digest {
						b.Fatalf("%s differs from Python oracle (bytes=%d); transport is not semantically viable on this fixture", name, len(data))
					}
				}
			}
		})
	}
}

func exportExperimentCanonical(b *testing.B, path string) string {
	b.Helper()
	if path == "" {
		b.Fatal("explicit isolated database path required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		b.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		b.Fatal(err)
	}
	return filepath.Clean(resolved)
}

func exportExperimentQuote(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func exportExperimentPlans(db *nativesqlite.DB, checkSize bool) ([]exportExperimentPlan, error) {
	plans := make([]exportExperimentPlan, 0, len(exportExperimentTables))
	for _, table := range exportExperimentTables {
		plan := exportExperimentPlan{name: table.name}
		var expressions []string
		err := db.Each("PRAGMA table_info("+exportExperimentQuote(table.name)+")", nil, func(row []any) error {
			name, ok := row[1].(string)
			if !ok {
				return fmt.Errorf("unexpected PRAGMA header %T", row[1])
			}
			plan.columns = append(plan.columns, name)
			expressions = append(expressions, "e."+exportExperimentQuote(name))
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(plan.columns) == 0 {
			return nil, fmt.Errorf("missing fixture table %s", table.name)
		}
		from := " FROM " + exportExperimentQuote(table.name) + " e"
		if table.join {
			from += " LEFT JOIN cases c USING(case_id)"
			plan.columns = append(plan.columns, "case_number", "court_name")
			expressions = append(expressions, "c.case_number", "c.court_name")
		}
		plan.direct = "SELECT " + strings.Join(expressions, ",") + from
		plan.jsonRow = "SELECT json_array(" + strings.Join(expressions, ",") + ")" + from
		// LIMIT and OFFSET preserve the reference scan order while bounding each
		// decoded batch to 256 full rows. The fixture-only size preflight caps
		// each JSON row at 64 KiB, so aggregate payload stays below 17 MiB.
		// Oversize rows are rejected explicitly, never truncated or omitted.
		plan.jsonBatch = "SELECT json_group_array(json(payload)) FROM (" + strings.Replace(plan.jsonRow, ") FROM ", ") AS payload FROM ", 1) + " LIMIT 256 OFFSET ?)"
		if checkSize {
			query := "SELECT COALESCE(MAX(length(CAST(payload AS BLOB))),0) FROM (" + strings.Replace(plan.jsonRow, ") FROM ", ") AS payload FROM ", 1) + ")"
			err := db.Each(query, nil, func(row []any) error {
				plan.maxJSONBytes = row[0].(int64)
				if plan.maxJSONBytes > exportExperimentMaxRowBytes {
					return fmt.Errorf("fixture %s JSON row exceeds 64 KiB batch safety bound", plan.name)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
		plans = append(plans, plan)
	}
	return plans, nil
}

func exportExperimentRun(database, directory, transport string, workers int) error {
	if workers == 1 {
		db, err := nativesqlite.Open(database, true)
		if err != nil {
			return err
		}
		defer db.Close()
		plans, err := exportExperimentPlans(db, false)
		if err != nil {
			return err
		}
		for _, plan := range plans {
			if err := exportExperimentWrite(db, directory, plan, transport); err != nil {
				return err
			}
		}
		return nil
	}
	// One handle belongs to each goroutine for its entire lifetime. There are
	// no SQLite writers and no cross-goroutine handle/statement sharing.
	jobs := make(chan int, len(exportExperimentTables))
	for index := range exportExperimentTables {
		jobs <- index
	}
	close(jobs)
	errors := make(chan error, workers)
	var group sync.WaitGroup
	for i := 0; i < workers; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			db, err := nativesqlite.Open(database, true)
			if err != nil {
				errors <- err
				return
			}
			defer db.Close()
			plans, err := exportExperimentPlans(db, false)
			if err != nil {
				errors <- err
				return
			}
			for index := range jobs {
				if err := exportExperimentWrite(db, directory, plans[index], transport); err != nil {
					errors <- err
					return
				}
			}
		}()
	}
	group.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			return err
		}
	}
	return nil
}

func exportExperimentWrite(db *nativesqlite.DB, directory string, plan exportExperimentPlan, transport string) (result error) {
	file, err := os.Create(filepath.Join(directory, plan.name+".csv"))
	if err != nil {
		return err
	}
	defer func() {
		if err := file.Close(); result == nil {
			result = err
		}
	}()
	if _, err := file.Write([]byte{0xef, 0xbb, 0xbf}); err != nil {
		return err
	}
	writer := csv.NewWriter(file)
	writer.UseCRLF = true
	if err := writer.Write(plan.columns); err != nil {
		return err
	}
	record := make([]string, len(plan.columns))
	write := func(row []any) error {
		if len(row) != len(record) {
			return fmt.Errorf("%s: expected %d fields, got %d", plan.name, len(record), len(row))
		}
		for i, value := range row {
			switch value := value.(type) {
			case nil:
				record[i] = ""
			case string:
				record[i] = value
			case int64:
				record[i] = strconv.FormatInt(value, 10)
			case json.Number:
				record[i] = value.String()
			case float64:
				record[i] = strconv.FormatFloat(value, 'g', -1, 64)
			default:
				return fmt.Errorf("unexpected CSV value %T", value)
			}
		}
		return writer.Write(record)
	}
	switch transport {
	case "each":
		err = db.Each(plan.direct, nil, write)
	case "json_row":
		err = db.Each(plan.jsonRow, nil, func(row []any) error {
			var values []any
			if err := exportExperimentDecode(row[0], &values); err != nil {
				return err
			}
			return write(values)
		})
	case "json_batch":
		for offset := 0; ; offset += exportExperimentBatchRows {
			count := 0
			err = db.Each(plan.jsonBatch, []any{offset}, func(row []any) error {
				var values [][]any
				if err := exportExperimentDecode(row[0], &values); err != nil {
					return err
				}
				count = len(values)
				for _, value := range values {
					if err := write(value); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil || count < exportExperimentBatchRows {
				break
			}
		}
	default:
		err = fmt.Errorf("unknown transport %q", transport)
	}
	if err != nil {
		return err
	}
	writer.Flush()
	return writer.Error()
}

func exportExperimentDecode(raw any, target any) error {
	text, ok := raw.(string)
	if !ok {
		return fmt.Errorf("JSON transport returned %T", raw)
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber() // JSON integer digits never pass through float64.
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("trailing JSON data: %v", err)
	}
	return nil
}
