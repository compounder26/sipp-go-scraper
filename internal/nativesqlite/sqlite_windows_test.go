//go:build windows && amd64

package nativesqlite

import (
	"bytes"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"testing"
)

func TestBindingsTransactionsAndWAL(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "test.sqlite"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Script("PRAGMA journal_mode=WAL; CREATE TABLE values_test(k TEXT PRIMARY KEY,n INTEGER,v TEXT,z TEXT,r REAL)"); err != nil {
		t.Fatal(err)
	}
	if err = db.Exec("INSERT INTO values_test VALUES(?,?,?,?,?)", "Unicode — Indonesia", int64(-123), "a\x00b", nil, 1.25); err != nil {
		t.Fatal(err)
	}
	r, err := db.Query("SELECT * FROM values_test WHERE k=?", "Unicode — Indonesia")
	if err != nil {
		t.Fatal(err)
	}
	if len(r) != 1 || r[0][1] != int64(-123) || r[0][2] != "a\x00b" || r[0][3] != nil || r[0][4] != 1.25 {
		t.Fatalf("roundtrip: %#v", r)
	}
	if err = db.Script("BEGIN IMMEDIATE;INSERT INTO values_test(k)VALUES('rollback');ROLLBACK;"); err != nil {
		t.Fatal(err)
	}
	r, err = db.Query("SELECT COUNT(*) FROM values_test")
	if err != nil || r[0][0] != int64(1) {
		t.Fatalf("rollback: %#v %v", r, err)
	}
	if err = db.Exec("INSERT INTO values_test(k)VALUES(?)", "Unicode — Indonesia"); err == nil {
		t.Fatal("duplicate accepted")
	}
}

func TestExactNativeScalarsAndOwnedBlobs(t *testing.T) {
	db, err := Open(":memory:", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	values := []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat64, math.MaxFloat64, 1.2345678901234567, math.Inf(1), math.Inf(-1)}
	random := rand.New(rand.NewSource(47))
	for i := 0; i < 1024; i++ {
		value := math.Float64frombits(random.Uint64())
		if !math.IsNaN(value) {
			values = append(values, value)
		}
	}
	for _, value := range values {
		rows, e := db.Query("SELECT typeof(?),?", value, value)
		if e != nil {
			t.Fatal(e)
		}
		got, ok := rows[0][1].(float64)
		if rows[0][0] != "real" || !ok || math.Float64bits(got) != math.Float64bits(value) {
			t.Fatalf("binary64 %#x -> %#v", math.Float64bits(value), rows)
		}
	}
	rows, err := db.Query("SELECT typeof(?),?", math.NaN(), math.NaN())
	if err != nil || !reflect.DeepEqual(rows, [][]any{{"null", nil}}) {
		t.Fatalf("SQLite NaN semantics: %v %v", rows, err)
	}
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	rows, err = db.Query("SELECT CAST(? AS BLOB),x'',NULL,'',?", string(all), string(all))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Query("SELECT zeroblob(4096)"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rows[0][0].([]byte), all) || rows[0][1].([]byte) == nil || len(rows[0][1].([]byte)) != 0 || rows[0][2] != nil || rows[0][3] != "" || rows[0][4] != string(all) {
		t.Fatalf("storage classes or ownership lost: %#v", rows)
	}
}

func TestFreshColumnNamesAndAutomaticReprepare(t *testing.T) {
	db, err := Open(":memory:", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Script("CREATE TABLE changing(a TEXT);INSERT INTO changing VALUES('one');"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Query("SELECT * FROM changing"); err != nil {
		t.Fatal(err)
	}
	if err = db.Exec("ALTER TABLE changing ADD COLUMN b TEXT DEFAULT 'two'"); err != nil {
		t.Fatal(err)
	}
	names, err := db.Columns("SELECT * FROM changing")
	if err != nil || !reflect.DeepEqual(names, []string{"a", "b"}) {
		t.Fatalf("stale columns: %v %v", names, err)
	}
	rows, err := db.Query("SELECT * FROM changing")
	if err != nil || !reflect.DeepEqual(rows, [][]any{{"one", "two"}}) {
		t.Fatalf("stale row width: %v %v", rows, err)
	}
	names, err = db.Columns(`SELECT a AS "", b AS "λ", a AS "λ" FROM changing WHERE 0`)
	if err != nil || !reflect.DeepEqual(names, []string{"", "λ", "λ"}) {
		t.Fatalf("empty-result aliases: %v %v", names, err)
	}
	if _, err = db.Columns("SELECT 1\x00"); err == nil {
		t.Fatal("SQL NUL accepted")
	}
}

func TestColumnNamesRefreshExternalSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "external.sqlite")
	first, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err = first.Script("CREATE TABLE changing(a TEXT); INSERT INTO changing VALUES('one');"); err != nil {
		t.Fatal(err)
	}
	if _, err = first.Columns("SELECT * FROM changing"); err != nil {
		t.Fatal(err)
	}
	second, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err = second.Exec("ALTER TABLE changing ADD COLUMN b TEXT DEFAULT 'two'"); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"SELECT * FROM changing", "SELECT * FROM changing WHERE 0"} {
		names, err := first.Columns(query)
		if err != nil || !reflect.DeepEqual(names, []string{"a", "b"}) {
			t.Fatalf("external schema: %v %v", names, err)
		}
	}
	if _, err = first.Columns("DELETE FROM changing"); err == nil {
		t.Fatal("metadata query executed a write")
	}
	rows, err := first.Query("SELECT COUNT(*) FROM changing")
	if err != nil || rows[0][0] != int64(1) {
		t.Fatalf("metadata changed data: %v %v", rows, err)
	}
}
