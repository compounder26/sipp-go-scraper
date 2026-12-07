package offline

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestSQLiteTransferCapabilitySelection(t *testing.T) {
	exact := func(storage string) [][]any {
		return [][]any{{storage, int64(9223372036854775807), int64(-9223372036854775808), int64(9007199254740993), "610062", nil, int64(1), float64(1.25), "Indonesia — é 😀"}}
	}
	broken := exact("text")
	broken[0][4] = "61" // Historical JSON escaped-NUL truncation.
	dbError := errors.New("SQLite (7): out of memory")
	missing := errors.New("SQLite (1): no such table: jsonb_each")
	for _, test := range []struct {
		name              string
		jsonb, json       [][]any
		jsonbErr, jsonErr error
		want              sqliteTransferMode
		wantErr           error
		calls             int
	}{
		{"jsonb", exact("blob"), nil, nil, nil, sqliteTransferJSONB, nil, 1},
		{"older JSON", nil, exact("text"), missing, nil, sqliteTransferJSON, nil, 2},
		{"JSONB semantic mismatch", broken, exact("text"), nil, nil, sqliteTransferJSON, nil, 2},
		{"legacy truncation", nil, broken, missing, nil, sqliteTransferBound, nil, 2},
		{"no extraction functions", nil, nil, missing, errors.New("SQLite (1): no such function: json_extract"), sqliteTransferBound, nil, 2},
		{"JSONB operational error", nil, nil, dbError, nil, sqliteTransferAuto, dbError, 1},
		{"JSON operational error", nil, nil, missing, dbError, sqliteTransferAuto, dbError, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			got, err := chooseSQLiteTransfer(func(sql string, args ...any) ([][]any, error) {
				calls++
				if len(args) != 1 || !strings.Contains(args[0].(string), `\u0000`) {
					t.Fatal("probe lost escaped-NUL input")
				}
				if strings.Contains(sql, "jsonb_each") {
					return test.jsonb, test.jsonbErr
				}
				return test.json, test.jsonErr
			})
			if got != test.want || !errors.Is(err, test.wantErr) || calls != test.calls {
				t.Fatalf("got %v %v calls=%d", got, err, calls)
			}
		})
	}
	for _, bad := range [][][]any{nil, {{}}, {{"text"}}} {
		if mode, err := chooseSQLiteTransfer(func(string, ...any) ([][]any, error) { return bad, nil }); err != nil || mode != sqliteTransferBound {
			t.Fatalf("malformed probe %#v: %v %v", bad, mode, err)
		}
	}
}

func TestSQLiteWantedIDsBoundaries(t *testing.T) {
	ids := []string{"a\x00b", "a", "a\x00b"}
	sql, args, err := sqliteWantedIDs(ids)
	if err != nil || sql != "WITH wanted(value) AS (VALUES (?),(?),(?)) " || !reflect.DeepEqual(args, []any{ids[0], ids[1], ids[2]}) {
		t.Fatalf("query=%s args=%#v error=%v", sql, args, err)
	}
	if _, _, err := sqliteWantedIDs(make([]string, 1000)); err == nil {
		t.Fatal("unbounded parameter list accepted")
	}
}
