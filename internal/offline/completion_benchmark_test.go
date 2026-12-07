//go:build windows && amd64

package offline

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// BenchmarkCompletionFixture profiles the same guarded, object-backed entry
// point as the completion CLI. It never generates/copies archives or opens a
// database writer. Reuse a completed isolated full-pipeline fixture and, when
// supplied, its completed temporary database. Ordinary go test/bench skips it.
//
//	$env:SIPP_COMPLETION_BENCHMARK = '1'
//	$env:SIPP_COMPLETION_FIXTURE = '<module>/research/.tmp/native-*/native-fixture/fixture.json'
//	$env:SIPP_COMPLETION_DATABASE = '<module>/research/.tmp/native-*/repeat-1/native/sipp_process.sqlite'
//	go test ./internal/offline -run '^$' -bench '^BenchmarkCompletionFixture$' -benchtime 1x -cpuprofile .testtmp/completion.cpu
func BenchmarkCompletionFixture(b *testing.B) {
	if os.Getenv("SIPP_COMPLETION_BENCHMARK") != "1" {
		b.Skip("set SIPP_COMPLETION_BENCHMARK=1 to profile an isolated completed fixture")
	}
	b.StopTimer()
	tempRoot := completionBenchmarkCanonical(b, filepath.Join("..", "..", "research", ".tmp"))
	fixturePath := completionBenchmarkIsolated(b, tempRoot, os.Getenv("SIPP_COMPLETION_FIXTURE"))
	if filepath.Base(fixturePath) != "fixture.json" {
		b.Fatal("SIPP_COMPLETION_FIXTURE must name fixture.json")
	}
	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		b.Fatal(err)
	}
	var fixture struct {
		Version   string   `json:"version"`
		Directory string   `json:"directory"`
		Base      string   `json:"base"`
		Overlays  []string `json:"overlays"`
		AuditLive string   `json:"audit_live"`
		Selected  string   `json:"selected"`
		Cases     int      `json:"cases"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		b.Fatal(err)
	}
	if fixture.Version != "native-differential-fixture-v1" && fixture.Version != "native-real-archived-sample-v1" {
		b.Fatalf("unsupported isolated fixture version %q", fixture.Version)
	}
	if fixture.Cases < 1 {
		b.Fatal("fixture must contain a nonempty complete base cohort")
	}
	fixtureRoot := filepath.Dir(fixturePath)
	if !strings.EqualFold(completionBenchmarkCanonical(b, fixture.Directory), fixtureRoot) {
		b.Fatal("fixture directory must equal the fixture.json parent")
	}
	source := func(path string) string {
		resolved := completionBenchmarkIsolated(b, tempRoot, path)
		if !completionWithin(fixtureRoot, resolved) {
			b.Fatalf("fixture source escapes its isolated directory: %s", path)
		}
		return resolved
	}
	opts := CompletionOptions{Archives: []string{source(fixture.Base)}, VerifyObjects: true, Workers: 8}
	for _, overlay := range fixture.Overlays {
		opts.Overlays = append(opts.Overlays, source(overlay))
	}
	if fixture.AuditLive != "" {
		opts.AuditLive = source(fixture.AuditLive)
	}
	if fixture.Selected != "" {
		_ = source(fixture.Selected) // Validate, but never narrow the base population.
	}
	if path := os.Getenv("SIPP_COMPLETION_DATABASE"); path != "" {
		opts.Database = completionBenchmarkIsolated(b, tempRoot, path)
		info, err := os.Stat(opts.Database)
		if err != nil || !info.Mode().IsRegular() {
			b.Fatalf("SIPP_COMPLETION_DATABASE must name an existing temporary database: %v", err)
		}
	}
	if value := os.Getenv("SIPP_COMPLETION_WORKERS"); value != "" {
		opts.Workers, err = strconv.Atoi(value)
		if err != nil || opts.Workers < 1 || opts.Workers > 16 {
			b.Fatal("SIPP_COMPLETION_WORKERS must be between 1 and 16")
		}
	}
	// Keep publication in workspace scratch: the Windows sandbox's system temp
	// directory does not support this command's atomic rename. MkdirTemp creates
	// a fresh sibling of the fixtures, outside all immutable archive roots.
	scratch, err := os.MkdirTemp(tempRoot, "native-completion-profile-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := os.RemoveAll(scratch); err != nil {
			b.Error(err)
		}
	})
	opts.Output = filepath.Join(scratch, "completion.json")
	b.Logf("fixture=%s database=%s cases=%d workers=%d", fixturePath, opts.Database, fixture.Cases, opts.Workers)
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		report, err := WriteCompletionReport(context.Background(), opts)
		if err != nil {
			b.Fatal(err)
		}
		if report["expected_base_cases"] != fixture.Cases || report["coverage_complete"] != true || report["raw_route_coverage_complete"] != true || report["exit_code"] != 0 {
			b.Fatalf("fixture did not pass full completion verification: %#v", report)
		}
		if opts.Database != "" && report["database_export_complete"] != true {
			b.Fatalf("fixture database did not pass completion verification: %#v", report)
		}
	}
}

func completionBenchmarkCanonical(b *testing.B, path string) string {
	b.Helper()
	if path == "" {
		b.Fatal("isolated fixture paths must be explicit")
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

func completionBenchmarkIsolated(b *testing.B, tempRoot, path string) string {
	b.Helper()
	resolved := completionBenchmarkCanonical(b, path)
	relative, err := filepath.Rel(tempRoot, resolved)
	if err != nil || !completionWithin(tempRoot, resolved) || relative == "." || !strings.HasPrefix(strings.Split(relative, string(os.PathSeparator))[0], "native-") {
		b.Fatalf("benchmark input must stay below research/.tmp/native-*: %s", path)
	}
	return resolved
}
