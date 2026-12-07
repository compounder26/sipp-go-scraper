package offline

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

type sqliteTransferMode int

const (
	sqliteTransferAuto sqliteTransferMode = iota
	sqliteTransferJSONB
	sqliteTransferJSON
	sqliteTransferBound
)

func (mode sqliteTransferMode) String() string {
	switch mode {
	case sqliteTransferJSONB:
		return "JSONB row transfer"
	case sqliteTransferJSON:
		return "JSON row transfer"
	case sqliteTransferBound:
		return "bound-parameter row transfer (JSON scalar compatibility)"
	default:
		return "unprobed row transfer"
	}
}

type sqliteQuery func(string, ...any) ([][]any, error)

// Stay within the historical SQLite variable limit on older Windows releases.
const sqliteMaxBoundVariables = 999

// Each caller has a bounded chunk (at most 128 IDs). Binding also covers legacy
// inputs whose case IDs contain NULs instead of being canonical ASCII hashes.
func sqliteWantedIDs(ids []string) (string, []any, error) {
	if len(ids) > sqliteMaxBoundVariables {
		return "", nil, fmt.Errorf("SQLite case ID chunk exceeds %d parameters", sqliteMaxBoundVariables)
	}
	if len(ids) == 0 {
		return "WITH wanted(value) AS (SELECT NULL WHERE 0) ", nil, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return "WITH wanted(value) AS (VALUES " + strings.TrimSuffix(strings.Repeat("(?),", len(ids)), ",") + ") ", args, nil
}

// Probe the actual bulk expression, including the nested row conversion. JSON
// extraction is an optional optimization: some inbox SQLite versions truncate
// escaped NULs even though native text binding preserves every byte.
func chooseSQLiteTransfer(query sqliteQuery) (sqliteTransferMode, error) {
	for _, candidate := range []struct {
		mode              sqliteTransferMode
		fn, each, storage string
	}{
		{sqliteTransferJSONB, "jsonb_extract", "jsonb_each", "blob"},
		{sqliteTransferJSON, "json_extract", "json_each", "text"},
	} {
		sql := fmt.Sprintf(`SELECT typeof(value),%s(value,'$[0]'),%s(value,'$[1]'),%s(value,'$[2]'),hex(%s(value,'$[3]')),%s(value,'$[4]'),%s(value,'$[5]'),%s(value,'$[6]'),%s(value,'$[7]') FROM %s(?)`,
			candidate.fn, candidate.fn, candidate.fn, candidate.fn, candidate.fn, candidate.fn, candidate.fn, candidate.fn, candidate.each)
		rows, err := query(sql, `[[9223372036854775807,-9223372036854775808,9007199254740993,"a\u0000b",null,true,1.25,"Indonesia — é 😀"]]`)
		if err != nil {
			if strings.Contains(err.Error(), "no such function: "+candidate.fn) || strings.Contains(err.Error(), "no such table: "+candidate.each) {
				continue
			}
			return sqliteTransferAuto, err
		}
		want := [][]any{{candidate.storage, int64(9223372036854775807), int64(-9223372036854775808), int64(9007199254740993), "610062", nil, int64(1), float64(1.25), "Indonesia — é 😀"}}
		if reflect.DeepEqual(rows, want) {
			return candidate.mode, nil
		}
	}
	return sqliteTransferBound, nil
}

// Check required operations on an in-memory database before modifying output.
// Scalar JSON extraction is deliberately not required; chooseSQLiteTransfer
// selects a lossless writer for this machine instead.
func probeSQLite() (sqliteTransferMode, error) {
	db, err := nativesqlite.Open(":memory:", false)
	if err != nil {
		return sqliteTransferAuto, err
	}
	defer db.Close()
	fail := func(operation string, rows [][]any, err error) (sqliteTransferMode, error) {
		if err != nil {
			return sqliteTransferAuto, fmt.Errorf("native SQLite %s %s probe: %w", nativesqlite.Version(), operation, err)
		}
		return sqliteTransferAuto, fmt.Errorf("native SQLite %s %s probe failed: %#v", nativesqlite.Version(), operation, rows)
	}
	args := []any{int64(9223372036854775807), int64(-9223372036854775808), int64(9007199254740993), "a\x00b", nil, float64(1.25), true}
	rows, err := db.Query("SELECT ?,?,?,hex(?),?,?,?", args...)
	want := [][]any{{args[0], args[1], args[2], "610062", nil, args[5], int64(1)}}
	if err != nil || !reflect.DeepEqual(rows, want) {
		return fail("native scalar binding", rows, err)
	}
	// Snapshot readers serialize native scalars with json_object, then decode
	// in Go. Verify this direction independently of JSON scalar extraction.
	rows, err = db.Query("SELECT json_object('hi',?,'lo',?,'p',?,'s',?,'n',?,'r',?,'b',?)", args...)
	if err != nil || len(rows) != 1 || len(rows[0]) != 1 {
		return fail("snapshot JSON", rows, err)
	}
	row, err := decodeJSON([]byte(stringValue(rows[0][0])))
	expected := Row{"hi": json.Number("9223372036854775807"), "lo": json.Number("-9223372036854775808"), "p": json.Number("9007199254740993"), "s": args[3], "n": nil, "r": json.Number("1.25"), "b": json.Number("1")}
	if err != nil || !reflect.DeepEqual(row, expected) {
		return fail("snapshot JSON", rows, err)
	}
	mode, err := chooseSQLiteTransfer(db.Query)
	if err != nil {
		return fail("row transfer", nil, err)
	}
	return mode, nil
}
