//go:build windows && amd64

// Package nativesqlite is a small, single-owner wrapper for Windows' inbox
// SQLite. It requires neither CGO nor a downloaded SQLite implementation.
package nativesqlite

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"syscall"
	"unsafe"
)

var lib = syscall.NewLazyDLL("winsqlite3.dll")
var openDB = lib.NewProc("sqlite3_open_v2")
var closeDB = lib.NewProc("sqlite3_close_v2")
var prepare = lib.NewProc("sqlite3_prepare_v2")
var step = lib.NewProc("sqlite3_step")
var reset = lib.NewProc("sqlite3_reset")
var clearBindings = lib.NewProc("sqlite3_clear_bindings")
var finalize = lib.NewProc("sqlite3_finalize")
var bindNull = lib.NewProc("sqlite3_bind_null")
var bindInt = lib.NewProc("sqlite3_bind_int64")
var bindDouble = lib.NewProc("sqlite3_bind_double")
var bindText = lib.NewProc("sqlite3_bind_text")
var colType = lib.NewProc("sqlite3_column_type")
var colText = lib.NewProc("sqlite3_column_text")
var colBytes = lib.NewProc("sqlite3_column_bytes")
var colInt = lib.NewProc("sqlite3_column_int64")
var colDouble = lib.NewProc("sqlite3_column_double")
var colBlob = lib.NewProc("sqlite3_column_blob")
var colCount = lib.NewProc("sqlite3_column_count")
var colName = lib.NewProc("sqlite3_column_name")
var stmtReadOnly = lib.NewProc("sqlite3_stmt_readonly")
var errMessage = lib.NewProc("sqlite3_errmsg")
var busyTimeout = lib.NewProc("sqlite3_busy_timeout")
var execSQL = lib.NewProc("sqlite3_exec")
var freeMem = lib.NewProc("sqlite3_free")
var version = lib.NewProc("sqlite3_libversion")

// DB must be owned by a single goroutine. Statements are retained until Close.
type DB struct {
	handle     uintptr
	statements map[string]uintptr
}

func cstring(s string) ([]byte, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, errors.New("SQLite text contains NUL")
	}
	return append([]byte(s), 0), nil
}

func readCString(p uintptr) string {
	if p == 0 {
		return ""
	}
	n := 0
	for *(*byte)(unsafe.Pointer(p + uintptr(n))) != 0 {
		n++
	}
	return string(unsafe.Slice((*byte)(unsafe.Pointer(p)), n))
}

func Version() string { p, _, _ := version.Call(); return readCString(p) }

func Open(path string, readOnly bool) (*DB, error) {
	if err := lib.Load(); err != nil {
		return nil, err
	}
	b, err := cstring(path)
	if err != nil {
		return nil, err
	}
	var handle uintptr
	flags := uintptr(0x10006) // READWRITE | CREATE | FULLMUTEX
	if readOnly {
		flags = 0x10001
	}
	code, _, _ := openDB.Call(uintptr(unsafe.Pointer(&b[0])), uintptr(unsafe.Pointer(&handle)), flags, 0)
	runtime.KeepAlive(b)
	db := &DB{handle: handle, statements: make(map[string]uintptr)}
	if code != 0 {
		err = db.failure(code)
		db.Close()
		return nil, err
	}
	busyTimeout.Call(handle, 5000)
	return db, nil
}

func (db *DB) failure(code uintptr) error {
	p, _, _ := errMessage.Call(db.handle)
	return fmt.Errorf("SQLite (%d): %s", code, readCString(p))
}

// Script executes trusted SQL containing multiple statements.
func (db *DB) Script(sql string) error {
	b, err := cstring(sql)
	if err != nil {
		return err
	}
	var message uintptr
	code, _, _ := execSQL.Call(db.handle, uintptr(unsafe.Pointer(&b[0])), 0, 0, uintptr(unsafe.Pointer(&message)))
	runtime.KeepAlive(b)
	if message != 0 {
		defer freeMem.Call(message)
	}
	if code != 0 {
		return db.failure(code)
	}
	return nil
}

func (db *DB) statement(sql string, args []any) (uintptr, error) {
	s := db.statements[sql]
	if s == 0 {
		b, err := cstring(sql)
		if err != nil {
			return 0, err
		}
		code, _, _ := prepare.Call(db.handle, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&s)), 0)
		runtime.KeepAlive(b)
		if code != 0 {
			return 0, db.failure(code)
		}
		db.statements[sql] = s
	}
	reset.Call(s)
	clearBindings.Call(s)
	for i, arg := range args {
		var code uintptr
		index := uintptr(i + 1)
		switch value := arg.(type) {
		case nil:
			code, _, _ = bindNull.Call(s, index)
		case int:
			code, _, _ = bindInt.Call(s, index, uintptr(int64(value)))
		case int64:
			code, _, _ = bindInt.Call(s, index, uintptr(value))
		case float64:
			// Proc.Call mirrors amd64 arguments into integer and XMM registers.
			code, _, _ = bindDouble.Call(s, index, uintptr(math.Float64bits(value)))
		case json.Number:
			v, err := value.Int64()
			if err != nil {
				return 0, fmt.Errorf("non-integral SQLite integer: %s", value)
			}
			code, _, _ = bindInt.Call(s, index, uintptr(v))
		case bool:
			v := uintptr(0)
			if value {
				v = 1
			}
			code, _, _ = bindInt.Call(s, index, v)
		default:
			var text string
			switch v := arg.(type) {
			case string:
				text = v
			default:
				return 0, fmt.Errorf("unsupported SQLite value %T", arg)
			}
			// SQLITE_TRANSIENT makes SQLite copy bytes before the Go call returns;
			// explicit length retains embedded NULs in column values.
			b := append([]byte(text), 0)
			code, _, _ = bindText.Call(s, index, uintptr(unsafe.Pointer(&b[0])), uintptr(len(text)), ^uintptr(0))
			runtime.KeepAlive(b)
		}
		if code != 0 {
			reset.Call(s)
			return 0, db.failure(code)
		}
	}
	return s, nil
}

func (db *DB) Exec(sql string, args ...any) error {
	s, err := db.statement(sql, args)
	if err != nil {
		return err
	}
	defer reset.Call(s)
	code, _, _ := step.Call(s)
	if code != 101 {
		return db.failure(code)
	}
	return nil
}

func (db *DB) Each(sql string, args []any, visit func([]any) error) error {
	s, err := db.statement(sql, args)
	if err != nil {
		return err
	}
	defer reset.Call(s)
	var n uintptr
	first := true
	for {
		code, _, _ := step.Call(s)
		if code == 101 {
			return nil
		}
		if code != 100 {
			return db.failure(code)
		}
		if first {
			// sqlite3_step may automatically reprepare a cached statement after
			// a schema change. Its new row width is available only afterward.
			n, _, _ = colCount.Call(s)
			first = false
		}
		row := make([]any, int(n))
		for i := range row {
			typ, _, _ := colType.Call(s, uintptr(i))
			switch typ {
			case 5:
				row[i] = nil
			case 1:
				v, _, _ := colInt.Call(s, uintptr(i))
				row[i] = int64(v)
			case 2:
				// Proc.Call returns an amd64 floating result's XMM0 bits in r2.
				_, bits, _ := colDouble.Call(s, uintptr(i))
				row[i] = math.Float64frombits(uint64(bits))
			case 4:
				p, _, _ := colBlob.Call(s, uintptr(i))
				length, _, _ := colBytes.Call(s, uintptr(i))
				body := make([]byte, int(length))
				if length > 0 {
					if p == 0 {
						return db.failure(7)
					}
					copy(body, unsafe.Slice((*byte)(unsafe.Pointer(p)), int(length)))
				}
				row[i] = body
			default:
				p, _, _ := colText.Call(s, uintptr(i))
				length, _, _ := colBytes.Call(s, uintptr(i))
				v := ""
				if length > 0 {
					v = string(unsafe.Slice((*byte)(unsafe.Pointer(p)), int(length)))
				}
				row[i] = v
			}
		}
		if err = visit(row); err != nil {
			return err
		}
	}
}

// Columns steps a fresh read-only result query once to obtain current metadata,
// including zero-row queries and schemas changed by another connection. Callers
// needing the same schema for later rows should keep a read transaction open.
func (db *DB) Columns(sql string) ([]string, error) {
	b, err := cstring(sql)
	if err != nil {
		return nil, err
	}
	var s uintptr
	code, _, _ := prepare.Call(db.handle, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&s)), 0)
	runtime.KeepAlive(b)
	if s != 0 {
		defer finalize.Call(s)
	}
	if code != 0 {
		return nil, db.failure(code)
	}
	if s == 0 {
		return nil, errors.New("SQLite query has no statement")
	}
	readOnly, _, _ := stmtReadOnly.Call(s)
	if readOnly == 0 {
		return nil, errors.New("Columns requires a read-only result query")
	}
	code, _, _ = step.Call(s)
	if code != 100 && code != 101 {
		return nil, db.failure(code)
	}
	n, _, _ := colCount.Call(s)
	columns := make([]string, int(n))
	for i := range columns {
		p, _, _ := colName.Call(s, uintptr(i))
		columns[i] = readCString(p)
	}
	return columns, nil
}

func (db *DB) Query(sql string, args ...any) ([][]any, error) {
	var rows [][]any
	err := db.Each(sql, args, func(row []any) error { rows = append(rows, row); return nil })
	return rows, err
}

func (db *DB) Close() error {
	if db == nil || db.handle == 0 {
		return nil
	}
	for _, s := range db.statements {
		finalize.Call(s)
	}
	db.statements = nil
	code, _, _ := closeDB.Call(db.handle)
	db.handle = 0
	if code != 0 {
		return fmt.Errorf("SQLite close failed: %d", code)
	}
	return nil
}
