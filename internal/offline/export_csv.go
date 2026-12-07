package offline

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

// Keep this order aligned with export_csv_tables in sipp_process_tables.py.
// It also determines which error is returned when several tables fail.
var processExportTables = []struct {
	name string
	join bool
}{
	{"cases", false},
	{"source_status", true},
	{"cost_transactions", true},
	{"history_events", true},
	{"hearing_schedule", true},
	{"judge_appointments", true},
	{"first_hearing_settings", true},
	{"decision_dates", true},
	{"quality_events", false},
	{"listing_observations", true},
	{"model_snapshots", false},
}

// writeProcessCSVs streams the eleven reference exports into a fresh staging
// directory supplied by the caller. Each worker owns one read-only SQLite
// connection and transaction. It retains at most one SQL row at a time; an
// individual SQLite cell or row may itself be arbitrarily large.
func writeProcessCSVs(ctx context.Context, database, stagingDir string, workers int) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if workers < 1 {
		workers = 1
	}
	if workers > 8 {
		workers = 8
	}
	type tableResult struct {
		count int64
		err   error
	}
	results := make([]tableResult, len(processExportTables))
	var group sync.WaitGroup
	for owner := 0; owner < workers; owner++ {
		group.Add(1)
		go func(owner int) {
			defer group.Done()
			// Static ownership makes every result slot exclusive to this worker.
			// Keep attempting its other tables after a table failure so a later
			// failure cannot hide an earlier reference-order failure.
			workerFailure := func(err error) {
				if err == nil {
					return
				}
				for index := owner; index < len(results); index += workers {
					if results[index].err == nil {
						results[index].err = err
					}
				}
			}
			if err := ctx.Err(); err != nil {
				workerFailure(err)
				return
			}
			db, err := nativesqlite.Open(database, true)
			if err != nil {
				workerFailure(err)
				return
			}
			begun := false
			defer func() {
				if begun {
					if err := db.Exec("ROLLBACK"); err != nil {
						workerFailure(fmt.Errorf("end read transaction: %w", err))
					}
				}
				if err := db.Close(); err != nil {
					workerFailure(fmt.Errorf("close read connection: %w", err))
				}
			}()
			if err := db.Exec("BEGIN"); err != nil {
				workerFailure(fmt.Errorf("begin read transaction: %w", err))
				return
			}
			begun = true
			for index := owner; index < len(results); index += workers {
				if err := ctx.Err(); err != nil {
					results[index].err = err
					continue
				}
				results[index].count, results[index].err = writeProcessCSVTable(ctx, db, stagingDir, index)
			}
		}(owner)
	}
	group.Wait()
	// Cancellation dominates table and teardown failures, after all workers
	// have finished and released their handles and output files.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(results))
	for index, result := range results {
		name := processExportTables[index].name
		if result.err != nil {
			return nil, fmt.Errorf("export %s: %w", name, result.err)
		}
		counts[name] = result.count
	}
	return counts, nil
}

func processCSVQuery(index int) string {
	table := processExportTables[index]
	if table.join {
		return "SELECT e.*,c.case_number,c.court_name FROM " + table.name + " e LEFT JOIN cases c USING(case_id)"
	}
	return "SELECT * FROM " + table.name
}

func writeProcessCSVTable(ctx context.Context, db *nativesqlite.DB, directory string, index int) (count int64, result error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	query := processCSVQuery(index)
	columns, err := db.Columns(query)
	if err != nil {
		return 0, err
	}
	file, err := os.OpenFile(filepath.Join(directory, processExportTables[index].name+".csv"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, err
	}
	writer := bufio.NewWriterSize(file, 64<<10)
	defer func() {
		if err := writer.Flush(); result == nil {
			result = err
		}
		if err := file.Close(); result == nil {
			result = err
		}
	}()
	if _, err := writer.WriteString("\xef\xbb\xbf"); err != nil {
		return 0, err
	}
	if err := processCSVRecord(writer, columns); err != nil {
		return 0, err
	}
	err = db.Each(query, nil, func(row []any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(row) != len(columns) {
			return fmt.Errorf("expected %d fields, got %d", len(columns), len(row))
		}
		for field, value := range row {
			text, err := processCSVCell(value)
			if err != nil {
				return fmt.Errorf("row %d field %d: %w", count+1, field+1, err)
			}
			if field > 0 {
				if err := writer.WriteByte(','); err != nil {
					return err
				}
			}
			if err := processCSVField(writer, text, len(row) == 1); err != nil {
				return err
			}
		}
		if _, err := writer.WriteString("\r\n"); err != nil {
			return err
		}
		count++
		return nil
	})
	if err != nil {
		return count, err
	}
	return count, ctx.Err()
}

func processCSVCell(value any) (string, error) {
	switch value := value.(type) {
	case nil:
		return "", nil
	case string:
		if !utf8.ValidString(value) {
			return "", fmt.Errorf("SQLite text is not valid UTF-8")
		}
		return value, nil
	case int64:
		return strconv.FormatInt(value, 10), nil
	case float64:
		switch {
		case math.IsNaN(value):
			return "nan", nil
		case math.IsInf(value, 1):
			return "inf", nil
		case math.IsInf(value, -1):
			return "-inf", nil
		default:
			return pythonFloat(value), nil
		}
	case []byte:
		return processCSVBytes(value), nil
	default:
		return "", fmt.Errorf("unsupported SQLite CSV value %T", value)
	}
}

// Python bytes repr chooses double quotes only when that avoids escaping a
// single quote. Non-ASCII bytes use lowercase hex rather than UTF-8 decoding.
func processCSVBytes(value []byte) string {
	quote := byte('\'')
	if bytes.IndexByte(value, '\'') >= 0 && bytes.IndexByte(value, '"') < 0 {
		quote = '"'
	}
	const hex = "0123456789abcdef"
	var text strings.Builder
	text.Grow(len(value) + 3)
	text.WriteByte('b')
	text.WriteByte(quote)
	for _, b := range value {
		switch b {
		case '\\':
			text.WriteString(`\\`)
		case '\t':
			text.WriteString(`\t`)
		case '\n':
			text.WriteString(`\n`)
		case '\r':
			text.WriteString(`\r`)
		default:
			if b == quote {
				text.WriteByte('\\')
				text.WriteByte(b)
			} else if b >= 0x20 && b < 0x7f {
				text.WriteByte(b)
			} else {
				text.WriteString(`\x`)
				text.WriteByte(hex[b>>4])
				text.WriteByte(hex[b&15])
			}
		}
	}
	text.WriteByte(quote)
	return text.String()
}

func processCSVRecord(writer *bufio.Writer, fields []string) error {
	for index, field := range fields {
		if !utf8.ValidString(field) {
			return fmt.Errorf("CSV header field %d is not valid UTF-8", index+1)
		}
		if index > 0 {
			if err := writer.WriteByte(','); err != nil {
				return err
			}
		}
		if err := processCSVField(writer, field, len(fields) == 1); err != nil {
			return err
		}
	}
	_, err := writer.WriteString("\r\n")
	return err
}

// Unlike encoding/csv's UseCRLF mode, Python's writer preserves every embedded
// CR and LF byte. Only record terminators are CRLF. A lone empty field must be
// quoted to distinguish it from a record containing zero fields.
func processCSVField(writer *bufio.Writer, field string, single bool) error {
	if strings.IndexAny(field, ",\"\r\n") < 0 && !(single && field == "") {
		_, err := writer.WriteString(field)
		return err
	}
	if err := writer.WriteByte('"'); err != nil {
		return err
	}
	for {
		index := strings.IndexByte(field, '"')
		if index < 0 {
			if _, err := writer.WriteString(field); err != nil {
				return err
			}
			break
		}
		if _, err := writer.WriteString(field[:index]); err != nil {
			return err
		}
		if _, err := writer.WriteString(`""`); err != nil {
			return err
		}
		field = field[index+1:]
	}
	return writer.WriteByte('"')
}
