//go:build !windows || !amd64

package nativesqlite

import "errors"

type DB struct{}

var unsupported = errors.New("native SQLite ingestion currently requires Windows x64")

func Version() string                                   { return "unsupported platform" }
func Open(string, bool) (*DB, error)                    { return nil, unsupported }
func (*DB) Script(string) error                         { return unsupported }
func (*DB) Exec(string, ...any) error                   { return unsupported }
func (*DB) Each(string, []any, func([]any) error) error { return unsupported }
func (*DB) Query(string, ...any) ([][]any, error)       { return nil, unsupported }
func (*DB) Columns(string) ([]string, error)            { return nil, unsupported }
func (*DB) Close() error                                { return nil }
