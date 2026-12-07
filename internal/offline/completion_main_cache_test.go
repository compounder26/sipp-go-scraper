//go:build windows && amd64

package offline

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompletionParserCheckpointRevalidatesBodiesAndReceipts(t *testing.T) {
	root := t.TempDir()
	raw := []byte(`<table><tr><td>Nomor Perkara</td><td>ABC</td></tr></table>`)
	receipt := completionRawReceipt(t, root, raw)
	cachePath := filepath.Join(t.TempDir(), "parser.sqlite")
	cache, err := openCompletionMainCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	evaluate := func(cache *completionMainCache, number string) (*completionMain, error) {
		e := newCompletionEvaluator(nil)
		e.mainCache = cache
		return e.checkedMain(context.Background(), receipt, root, CompletionFacts{Number: number})
	}
	if _, err = evaluate(cache, "ABC"); err != nil {
		t.Fatal(err)
	}
	if err = cache.close(); err != nil {
		t.Fatal(err)
	}
	cache, err = openCompletionMainCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.close()
	receipt["retrieved_utc"] = "2026-10-15T01:00:00Z"
	proof, err := evaluate(cache, "ABC")
	if err != nil || proof.ObservedAt != "2026-10-15T01:00:00.000000+00:00" || cache.hits != 1 {
		t.Fatalf("%+v %v hits=%d", proof, err, cache.hits)
	}
	if _, err = evaluate(cache, "WRONG"); err == nil || err.Error() != "main_explicit_case_number_identity_mismatch" {
		t.Fatal(err)
	}
	receipt["decoded_body_sha256"] = strings.Repeat("0", 64)
	if _, err = evaluate(cache, "ABC"); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatal(err)
	}
	receipt["decoded_body_sha256"] = Digest(raw)
	if err = os.WriteFile(filepath.Join(root, receipt["body_gzip"].(string)), []byte("corrupt gzip"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = evaluate(cache, "ABC"); err == nil {
		t.Fatal("checkpoint accepted corrupt source body")
	}
	// A corrupted facts payload cannot reuse it.
	if err := cache.db.Exec("UPDATE main_facts SET facts='corrupt'"); err != nil {
		t.Fatal(err)
	}
	if facts, err := cache.get(Digest(raw), receipt["url"].(string)); err != nil || facts != nil {
		t.Fatalf("%+v %v", facts, err)
	}
	// Different binary semantics cannot reuse it.
	cache.version += "changed"
	if facts, err := cache.get(Digest(raw), receipt["url"].(string)); err != nil || facts != nil {
		t.Fatalf("%+v %v", facts, err)
	}
}

func TestCompletionParserCheckpointCrashRecovery(t *testing.T) {
	if path := os.Getenv("SIPP_TEST_PARSER_CACHE_CRASH"); path != "" {
		cache, err := openCompletionMainCache(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.db.Script("PRAGMA cache_size=1;"); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 8; i++ {
			facts := completionMainFacts{Numbers: map[string]bool{strings.Repeat("x", 20000): true}, Advertised: map[string]bool{}}
			if err := cache.put(string(rune('a'+i)), "base", facts); err != nil {
				t.Fatal(err)
			}
		}
		// Simulate a hard exit of this isolated cache owner. No task subprocess
		// or production database exists in this helper.
		os.Exit(0)
	}
	path := filepath.Join(t.TempDir(), "cache.sqlite")
	cache, err := openCompletionMainCache(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.put("committed", "base", completionMainFacts{Numbers: map[string]bool{"ABC": true}, Advertised: map[string]bool{}}); err != nil {
		t.Fatal(err)
	}
	if err := cache.close(); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestCompletionParserCheckpointCrashRecovery$")
	child.Env = append(os.Environ(), "SIPP_TEST_PARSER_CACHE_CRASH="+path)
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("%s: %v", output, err)
	}
	if info, err := os.Stat(path + "-journal"); err != nil || info.Size() == 0 {
		t.Fatalf("missing crash journal: %v", err)
	}
	cache, err = openCompletionMainCache(path)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.close()
	if facts, err := cache.get("committed", "base"); err != nil || facts == nil {
		t.Fatalf("committed facts lost: %+v %v", facts, err)
	}
	if facts, err := cache.get("a", "base"); err != nil || facts != nil {
		t.Fatalf("uncommitted facts reused: %+v %v", facts, err)
	}
}

func TestCompletionParserCheckpointProtectsSourcesAndReport(t *testing.T) {
	base, _ := completionFixture(t, 0)
	output := filepath.Join(t.TempDir(), "completion.json")
	for _, path := range []string{filepath.Join(base, "cache.sqlite"), output, filepath.Join(base, "courts", "pn-test", "listing_pages.jsonl")} {
		_, err := WriteCompletionReport(context.Background(), CompletionOptions{Archives: []string{base}, Output: output, MainCache: path, Workers: 1})
		if err == nil {
			t.Fatalf("accepted protected cache %s", path)
		}
	}
}

func TestCompletionOutputSingleLinkProof(t *testing.T) {
	file := filepath.Join(t.TempDir(), "output")
	if err := os.WriteFile(file, []byte("proof"), 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if completionOutputMayHaveHardlinks(file, info) {
		t.Fatal("single-link output still requires source file stats")
	}
	alias := file + "-alias"
	if err := os.Link(file, alias); err != nil {
		t.Fatal(err)
	}
	if !completionOutputMayHaveHardlinks(file, info) {
		t.Fatal("multiply linked output lost hardlink guard")
	}
}
