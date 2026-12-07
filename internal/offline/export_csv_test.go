package offline

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

func TestProcessCSVCell(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"null", nil, ""},
		{"text", "a\x00b\rc\nd\r\nλ", "a\x00b\rc\nd\r\nλ"},
		{"minimum integer", int64(math.MinInt64), "-9223372036854775808"},
		{"maximum integer", int64(math.MaxInt64), "9223372036854775807"},
		{"exact integer beyond float", int64(9007199254740993), "9007199254740993"},
		{"zero", float64(0), "0.0"},
		{"negative zero", math.Copysign(0, -1), "-0.0"},
		{"integral real", float64(42), "42.0"},
		{"shortest decimal", float64(0.1), "0.1"},
		{"decimal lower boundary", float64(1e-4), "0.0001"},
		{"exponential lower boundary", float64(1e-5), "1e-05"},
		{"below decimal boundary", math.Nextafter(1e-4, 0), "9.999999999999999e-05"},
		{"decimal upper boundary", float64(1e15), "1000000000000000.0"},
		{"below exponential boundary", math.Nextafter(1e16, 0), "9999999999999998.0"},
		{"exponential upper boundary", float64(1e16), "1e+16"},
		{"large negative", float64(-1.25e100), "-1.25e+100"},
		{"minimum subnormal", math.SmallestNonzeroFloat64, "5e-324"},
		{"maximum real", math.MaxFloat64, "1.7976931348623157e+308"},
		{"positive infinity", math.Inf(1), "inf"},
		{"negative infinity", math.Inf(-1), "-inf"},
		{"NaN", math.NaN(), "nan"},
		{"negative NaN", math.Copysign(math.NaN(), -1), "nan"},
		{"empty blob", []byte{}, "b''"},
		{"nil blob", []byte(nil), "b''"},
		{"blob quote choice", []byte("don't"), `b"don't"`},
		{"blob both quotes", []byte("'\""), `b'\'"'`},
		{"blob double quote", []byte(`a"b`), `b'a"b'`},
		{"blob escapes", []byte{0, '\t', '\n', '\r', '\\', '\b', '\f', 0x1f, 0x20, 0x7e, 0x7f, 0x80, 0xff}, `b'\x00\t\n\r\\\x08\x0c\x1f ~\x7f\x80\xff'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := processCSVCell(test.value)
			if err != nil || got != test.want {
				t.Fatalf("processCSVCell(%#v) = %q, %v; want %q", test.value, got, err, test.want)
			}
		})
	}
	for _, value := range []any{string([]byte{0xff}), true, int(1), struct{}{}} {
		if _, err := processCSVCell(value); err == nil {
			t.Fatalf("expected invalid or unsupported value to fail: %#v", value)
		}
	}
}

func TestProcessCSVRecordPreservesBytes(t *testing.T) {
	tests := []struct {
		name   string
		fields []string
		want   string
	}{
		{"zero fields", nil, "\r\n"},
		{"one empty field", []string{""}, "\"\"\r\n"},
		{"two empty fields", []string{"", ""}, ",\r\n"},
		{"ordinary fields", []string{" plain ", "a\x00b", "λ"}, " plain ,a\x00b,λ\r\n"},
		{"comma", []string{"a,b"}, "\"a,b\"\r\n"},
		{"quote", []string{"a\"b"}, "\"a\"\"b\"\r\n"},
		{"CR", []string{"a\rb"}, "\"a\rb\"\r\n"},
		{"LF", []string{"a\nb"}, "\"a\nb\"\r\n"},
		{"CRLF", []string{"a\r\nb"}, "\"a\r\nb\"\r\n"},
		{"mixed newlines", []string{"\r\n\r\n\n\r", "a\x00\"b"}, "\"\r\n\r\n\n\r\",\"a\x00\"\"b\"\r\n"},
		{"long field", []string{strings.Repeat("x\"\r\n", 20000)}, "\"" + strings.Repeat("x\"\"\r\n", 20000) + "\"\r\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			writer := bufio.NewWriterSize(&output, 17)
			if err := processCSVRecord(writer, test.fields); err != nil {
				t.Fatal(err)
			}
			if err := writer.Flush(); err != nil {
				t.Fatal(err)
			}
			if got := output.String(); got != test.want {
				t.Fatalf("CSV bytes differ: got %q; want %q", got, test.want)
			}
		})
	}
	if err := processCSVRecord(bufio.NewWriter(&bytes.Buffer{}), []string{string([]byte{0xff})}); err == nil {
		t.Fatal("invalid UTF-8 header did not fail")
	}
}

type processCSVFailWriter struct{ err error }

func (writer processCSVFailWriter) Write([]byte) (int, error) { return 0, writer.err }

func TestProcessCSVWriteErrors(t *testing.T) {
	want := errors.New("write failure")
	for _, field := range []string{"plain", "quoted,field", strings.Repeat(`"`, 100)} {
		writer := bufio.NewWriterSize(processCSVFailWriter{want}, 16)
		err := processCSVRecord(writer, []string{field})
		if err == nil {
			err = writer.Flush()
		}
		if !errors.Is(err, want) {
			t.Fatalf("write error = %v; want %v", err, want)
		}
	}
}

func TestProcessCSVQueries(t *testing.T) {
	wantNames := []string{"cases", "source_status", "cost_transactions", "history_events", "hearing_schedule", "judge_appointments", "first_hearing_settings", "decision_dates", "quality_events", "listing_observations", "model_snapshots"}
	if len(processExportTables) != len(wantNames) {
		t.Fatalf("table count = %d; want %d", len(processExportTables), len(wantNames))
	}
	for index, name := range wantNames {
		if processExportTables[index].name != name {
			t.Fatalf("table %d = %q; want %q", index, processExportTables[index].name, name)
		}
		want := "SELECT * FROM " + name
		if name != "cases" && name != "quality_events" && name != "model_snapshots" {
			want = "SELECT e.*,c.case_number,c.court_name FROM " + name + " e LEFT JOIN cases c USING(case_id)"
		}
		if got := processCSVQuery(index); got != want {
			t.Fatalf("query for %s = %q; want %q", name, got, want)
		}
	}
}

func TestProcessCSVCanceledBeforeOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	directory := t.TempDir()
	counts, err := writeProcessCSVs(ctx, filepath.Join(directory, "missing.sqlite"), directory, 8)
	if !errors.Is(err, context.Canceled) || counts != nil {
		t.Fatalf("canceled export = %v, %v", counts, err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("canceled export created output: %v, %v", entries, err)
	}
	if _, err := writeProcessCSVTable(ctx, nil, directory, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled table = %v", err)
	}
}

func processCSVTestDatabase(t *testing.T, script string) string {
	t.Helper()
	if runtime.GOOS != "windows" || runtime.GOARCH != "amd64" {
		t.Skip("native SQLite requires Windows x64")
	}
	path := filepath.Join(t.TempDir(), "export.sqlite")
	db, err := nativesqlite.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Script(script); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestProcessCSVsDynamicHeadersEmptyTablesAndJoins(t *testing.T) {
	script := `CREATE TABLE cases(case_id TEXT,case_number TEXT,court_name TEXT,base TEXT,calc TEXT GENERATED ALWAYS AS (base || '!') VIRTUAL);
INSERT INTO cases(case_id,case_number,court_name,base) VALUES('c1','Case 1','Court','a');
CREATE TABLE source_status(case_id TEXT,case_number TEXT,"odd,header" TEXT,calc TEXT GENERATED ALWAYS AS ("odd,header" || '!') VIRTUAL);
INSERT INTO source_status(case_id,case_number,"odd,header") VALUES('c1','own','first'),('orphan','own2','second');`
	for _, table := range processExportTables[2:] {
		script += "CREATE TABLE " + table.name + "(case_id TEXT,value);\n"
	}
	database := processCSVTestDatabase(t, script)
	before, err := os.ReadFile(database)
	if err != nil {
		t.Fatal(err)
	}
	var reference map[string][]byte
	for _, workers := range []int{0, 1, 2, 8, 99} {
		directory := t.TempDir()
		counts, err := writeProcessCSVs(context.Background(), database, directory, workers)
		if err != nil {
			t.Fatal(err)
		}
		wantCounts := make(map[string]int64, len(processExportTables))
		files := make(map[string][]byte, len(processExportTables))
		for _, table := range processExportTables {
			wantCounts[table.name] = 0
			got, err := os.ReadFile(filepath.Join(directory, table.name+".csv"))
			if err != nil {
				t.Fatal(err)
			}
			want := "case_id,value\r\n"
			if table.join {
				want = "case_id,value,case_number,court_name\r\n"
			}
			if table.name == "cases" {
				wantCounts[table.name] = 1
				want = "case_id,case_number,court_name,base,calc\r\nc1,Case 1,Court,a,a!\r\n"
			}
			if table.name == "source_status" {
				wantCounts[table.name] = 2
				want = "case_id,case_number,\"odd,header\",calc,case_number,court_name\r\nc1,own,first,first!,Case 1,Court\r\norphan,own2,second,second!,,\r\n"
			}
			want = "\xef\xbb\xbf" + want
			if string(got) != want {
				t.Fatalf("workers=%d %s: got %q; want %q", workers, table.name, got, want)
			}
			files[table.name] = got
		}
		if !reflect.DeepEqual(counts, wantCounts) {
			t.Fatalf("counts = %v; want %v", counts, wantCounts)
		}
		if reference != nil && !reflect.DeepEqual(files, reference) {
			t.Fatalf("workers=%d changed output", workers)
		}
		reference = files
	}
	after, err := os.ReadFile(database)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("read-only export changed database: %v", err)
	}
}

func TestProcessCSVEarliestTableError(t *testing.T) {
	database := processCSVTestDatabase(t, `CREATE TABLE cases(case_id TEXT,case_number TEXT,court_name TEXT);`)
	for _, workers := range []int{1, 2, 8} {
		_, err := writeProcessCSVs(context.Background(), database, t.TempDir(), workers)
		if err == nil || !strings.HasPrefix(err.Error(), "export source_status:") {
			t.Fatalf("workers=%d returned %v; want first failed table source_status", workers, err)
		}
	}
	processCSVAssertUnlocked(t, database)
}

func processCSVAssertUnlocked(t *testing.T, database string) {
	t.Helper()
	db, err := nativesqlite.Open(database, false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// An exclusive transaction fails if any worker retained its read lock.
	if err := db.Exec("BEGIN EXCLUSIVE"); err != nil {
		t.Fatalf("worker read transaction remained active: %v", err)
	}
	if err := db.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
}

func TestProcessCSVCancellationJoinsWorkers(t *testing.T) {
	// A physical-table cross join streams on both old and current SQLite.
	// Older planners fully materialize the recursive view previously used here
	// before its first row, preventing this test from reaching row cancellation.
	// Ten billion rows cannot finish before cancellation; other missing tables
	// produce errors that cancellation must dominate.
	database := processCSVTestDatabase(t, `CREATE TABLE digits(n INTEGER);
INSERT INTO digits VALUES(0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
CREATE VIEW cases AS
SELECT printf('%d%d%d%d%d%d%d%d%d%d',a.n,b.n,c.n,d.n,e.n,f.n,g.n,h.n,i.n,j.n) AS case_id,
'number' AS case_number,'court' AS court_name
FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e
CROSS JOIN digits f CROSS JOIN digits g CROSS JOIN digits h CROSS JOIN digits i CROSS JOIN digits j;`)
	directory := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := writeProcessCSVs(ctx, database, directory, 8)
		done <- err
	}()
	started := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join(directory, "cases.csv")); err == nil {
			started = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !started {
			t.Fatalf("export did not start: %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation did not dominate table errors: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("workers did not stop after cancellation")
	}
	processCSVAssertUnlocked(t, database)
}

func TestProcessCSVInvalidTextAndExistingOutputFail(t *testing.T) {
	database := processCSVTestDatabase(t, `CREATE TABLE cases(case_id TEXT,case_number TEXT,court_name TEXT); INSERT INTO cases VALUES('id',CAST(x'ff' AS TEXT),'court');`)
	_, err := writeProcessCSVs(context.Background(), database, t.TempDir(), 8)
	if err == nil || !strings.Contains(err.Error(), "export cases: row 1 field 2: SQLite text is not valid UTF-8") {
		t.Fatalf("invalid UTF-8 error = %v", err)
	}
	directory := t.TempDir()
	path := filepath.Join(directory, "cases.csv")
	want := []byte("existing output")
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	_, err = writeProcessCSVs(context.Background(), database, directory, 8)
	if err == nil || !strings.HasPrefix(err.Error(), "export cases:") {
		t.Fatalf("existing file error = %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("existing output was changed: %q, %v", got, err)
	}
}
