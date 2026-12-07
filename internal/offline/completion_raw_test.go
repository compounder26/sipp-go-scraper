package offline

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func completionRawReceipt(t *testing.T, root string, raw []byte) Row {
	t.Helper()
	sha := Digest(raw)
	path := filepath.Join(root, sha+".gz")
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	if _, e := gz.Write(raw); e != nil {
		t.Fatal(e)
	}
	if e := gz.Close(); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(path, b.Bytes(), 0600); e != nil {
		t.Fatal(e)
	}
	return Row{"body_gzip": sha + ".gz", "decoded_body_sha256": sha, "decoded_bytes": json.Number(fmt.Sprint(len(raw))), "retrieved_utc": "2026-10-14T01:00:00Z", "status": json.Number("200"), "method": "GET", "url": "https://fixture.test/detail/old"}
}
func TestCompletionRawGuardsAndCacheClaims(t *testing.T) {
	root := t.TempDir()
	e := newCompletionEvaluator(newCompletionObjectCache(4<<20, 8))
	r := completionRawReceipt(t, root, []byte("x"))
	for _, tc := range []struct {
		claim   any
		problem string
	}{{nil, "receipt_decoded_length_missing"}, {"1", "receipt_decoded_length_missing"}, {json.Number("1.0"), "receipt_decoded_length_missing"}, {json.Number("1e0"), "receipt_decoded_length_missing"}, {json.Number("-1"), "receipt_decoded_length_missing"}, {true, ""}, {false, "body_length_mismatch"}, {json.Number("1"), ""}} {
		r["decoded_bytes"] = tc.claim
		b, _, err := e.checkedBody(context.Background(), r, root, false)
		if tc.problem == "" {
			if err != nil {
				t.Fatalf("%v: %v", tc.claim, err)
			}
			b.cleanup()
		} else if err == nil || err.Error() != tc.problem {
			t.Fatalf("claim=%v err=%v want=%s", tc.claim, err, tc.problem)
		}
	}
	r["decoded_bytes"] = json.Number("1")
	r["decoded_body_sha256"] = strings.Repeat("0", 64)
	if _, _, err := e.checkedBody(context.Background(), r, root, false); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatal(err)
	}
	r["decoded_body_sha256"] = Digest([]byte("x"))
	r["status"] = "200"
	if _, _, err := e.checkedBody(context.Background(), r, root, false); err == nil || err.Error() != "unsuccessful_source_status:200" {
		t.Fatal(err)
	}
	r["status"] = json.Number("0")
	r["method"] = "BROWSER"
	if b, _, err := e.checkedBody(context.Background(), r, root, true); err != nil {
		t.Fatal(err)
	} else {
		b.cleanup()
	}
	if _, _, err := e.checkedBody(context.Background(), r, root, false); err == nil {
		t.Fatal("browser fragment accepted")
	}
}
func TestCompletionRawUnicodeGuards(t *testing.T) {
	root := t.TempDir()
	e := newCompletionEvaluator(nil)
	for _, tc := range []struct{ text, problem string }{{"é500 Internal Server Error", ""}, {"500\u00a0Internal Server Error", "source_error_response"}, {"type\u00a0=\u00a0password", "challenge_or_authentication_response"}, {"verİfİkasİ keamanan", "challenge_or_authentication_response"}, {"\u00a0", ""}} {
		r := completionRawReceipt(t, root, []byte(tc.text))
		b, _, err := e.checkedBody(context.Background(), r, root, false)
		if tc.problem == "" {
			if err != nil {
				t.Fatalf("%q: %v", tc.text, err)
			}
			b.cleanup()
		} else if err == nil || err.Error() != tc.problem {
			t.Fatalf("%q: %v", tc.text, err)
		}
	}
}
func TestCompletionRawCanonicalMainAndAnchorRoutes(t *testing.T) {
	root := t.TempDir()
	e := newCompletionEvaluator(nil)
	number := "1/Pdt.G/2026/PN Fixture"
	facts := CompletionFacts{Number: number}
	raw := `<table><tr><td>Nomor Perkara</td><td>Penggugat</td><td>Status</td></tr><tr><td>Nomor Perkara:</td><td>:</td><td>` + number + `</td></tr></table><a href="#tabs1">Data <b>Umum</b></a><a href="#tabs2" href="#tabs3">Putusan</a><script>$("#tabs3").load("../show_mediasi/fresh");</script>`
	r := completionRawReceipt(t, root, []byte(raw))
	p, err := e.checkedMain(context.Background(), r, root, facts)
	if err != nil {
		t.Fatal(err)
	}
	if p.Unresolved || !p.Advertised["show_mediasi"] || p.Advertised["show_putusan"] {
		t.Fatalf("%+v", p)
	}
	r = completionRawReceipt(t, root, []byte(raw+`<table><tr><td>Nomor Perkara</td><td>other</td></tr></table>`))
	if _, err = e.checkedMain(context.Background(), r, root, facts); err == nil || err.Error() != "main_explicit_case_number_identity_mismatch" {
		t.Fatal(err)
	}
	// Python replacement decoding emits a replacement per invalid byte.
	number = "\ufffd\ufffd"
	r = completionRawReceipt(t, root, append(append([]byte(`<table><tr><td>Nomor Perkara</td><td>`), 0xff, 0xff), []byte(`</td></tr></table>`)...))
	if _, err = e.checkedMain(context.Background(), r, root, CompletionFacts{Number: number}); err != nil {
		t.Fatal(err)
	}
}

func TestCompletionRawURLJoinPreservesPythonPaths(t *testing.T) {
	for _, tc := range []struct{ base, ref, want string }{{"https://base/x", "//host/show_putusan/../inline", "https://host/show_putusan/../inline"}, {"https://host/show_putusan/../inline", "#frag", "https://host/show_putusan/../inline#frag"}, {"https://host/show_putusan/../inline", "?q=x", "https://host/show_putusan/../inline?q=x"}, {"https://host/detail/old", "../show_mediasi/fresh", "https://host/show_mediasi/fresh"}} {
		got, err := completionURLJoin(tc.base, tc.ref)
		if err != nil || got != tc.want {
			t.Fatalf("join(%q,%q)=%q,%v want %q", tc.base, tc.ref, got, err, tc.want)
		}
	}
}
func TestCompletionRawRuntimeParserExceptionsDelegate(t *testing.T) {
	root := t.TempDir()
	e := newCompletionEvaluator(nil)
	number := "ABC"
	canonical := `<table><tr><td>Nomor Perkara</td><td>ABC</td></tr></table>`
	for _, raw := range []string{`<textarea>` + canonical + `</textarea>`, canonical + `<plaintext><a href="#tabs1">Putusan</a>`, canonical + `<script><!--<script></script><a href="#tabs1">Putusan</a>`} {
		r := completionRawReceipt(t, root, []byte(raw))
		_, err := e.checkedMain(context.Background(), r, root, CompletionFacts{Number: number})
		var ref *CompletionReferenceRequired
		if !errors.As(err, &ref) {
			t.Fatalf("expected runtime parser delegation: %v", err)
		}
	}
}

func TestCompletionLargeDiscardedMarkupStaysNative(t *testing.T) {
	// The former cumulative 128-bytes-per-token guard rejected this ordinary
	// long table despite retaining only one identity row.
	raw := `<table><tr><td>Nomor Perkara</td><td>ABC</td></tr>` + strings.Repeat(`<tr><td>ignored</td><td>ordinary data</td></tr>`, 20000) + `</table>`
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, []byte(raw))
	e := newCompletionEvaluator(nil)
	if _, err := e.checkedMain(context.Background(), receipt, root, CompletionFacts{Number: "ABC"}); err != nil {
		t.Fatal(err)
	}
	// A retained anchor context still has a resource bound.
	body := &completionBody{raw: []byte(`<a href="#tabs1">` + strings.Repeat(`word<b>x</b>`, 160000) + `</a>`)}
	_, _, _, err := completionMainMarkup(context.Background(), body)
	var required *CompletionReferenceRequired
	if !errors.As(err, &required) {
		t.Fatalf("retained state limit lost: %v", err)
	}
}

func TestCompletionRawPythonNumericRounding(t *testing.T) {
	if !completionNumericEqual(json.Number("200.00000000000000001"), 200) {
		t.Fatal("Python float status rounding lost")
	}
	if completionTruth(json.Number("1e-9999")) {
		t.Fatal("Python underflow truthiness lost")
	}
	if completionTruth(json.Number("-0.000")) {
		t.Fatal("negative zero truthiness lost")
	}
	root := t.TempDir()
	e := newCompletionEvaluator(nil)
	r := completionRawReceipt(t, root, []byte(`<title>ordinary page</title><table><tr><td>Nomor Perkara</td><td>ABC</td></tr></table>`))
	if _, err := e.checkedMain(context.Background(), r, root, CompletionFacts{Number: "ABC"}); err != nil {
		t.Fatalf("ordinary title requires native path: %v", err)
	}
}

func TestCompletionRawJSONReplacementCharactersStayNative(t *testing.T) {
	root := t.TempDir()
	for i, raw := range []string{`{"literal":"�","�":"value"}`, `{"escaped":"\ufffd","\uFFFD":"value"}`, `{"pair":"\ud800\udc00"}`, `{"literal_escape":"\\ud800"}`} {
		if err := completionJSONPreflight([]byte(raw)); err != nil {
			t.Fatalf("valid JSON preflight %q: %v", raw, err)
		}
		path := filepath.Join(root, fmt.Sprintf("valid-%d.json", i))
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := completionReadJSON(context.Background(), path); err != nil {
			t.Fatalf("valid JSON unexpectedly delegated %q: %v", raw, err)
		}
	}
	for _, raw := range [][]byte{[]byte(`{"unpaired":"\ud800"}`), []byte(`{"unpaired":"\udc00"}`), []byte(`{"unpaired":"\ud800\u0041"}`), []byte(`{"unpaired":"\ud800\\udc00"}`), append([]byte(`{"invalid":"`), 0xff, '"', '}')} {
		var reference *CompletionReferenceRequired
		if err := completionJSONPreflight(raw); !errors.As(err, &reference) {
			t.Fatalf("unsafe raw JSON was not delegated: %q: %v", raw, err)
		}
	}
	// Journal entry points must use the same original-byte preflight, while
	// legitimate replacement characters remain ordinary identity text.
	base := filepath.Join(root, "base")
	court := filepath.Join(base, "courts", "fixture")
	if err := os.MkdirAll(court, 0700); err != nil {
		t.Fatal(err)
	}
	number := "�/2026"
	cid := digestString("COURT\x00" + number)
	page := Row{"rows": []any{Row{"case_id": cid, "court_key": "COURT", "case_number": number, "register_date": "2026-01-01"}}}
	raw, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(court, "listing_pages.jsonl")
	if err = os.WriteFile(journal, raw, 0600); err != nil {
		t.Fatal(err)
	}
	frame, err := buildCompletionFrame(context.Background(), []string{base})
	if err != nil || len(frame.Order) != 1 || frame.Order[0] != cid {
		t.Fatalf("legitimate U+FFFD journal did not stay native: %+v %v", frame, err)
	}
	if err = os.WriteFile(journal, []byte(`{"rows":[],"ignored":"\ud800"}`), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = buildCompletionFrame(context.Background(), []string{base})
	var reference *CompletionReferenceRequired
	if !errors.As(err, &reference) {
		t.Fatalf("journal unpaired surrogate not delegated: %v", err)
	}
}
func TestCompletionRawLargeBodySpillsWithoutDomainLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("large synthetic streaming fixture")
	}
	root := t.TempDir()
	path := filepath.Join(root, "large.gz")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	hash := sha256.New()
	block := bytes.Repeat([]byte("x"), 1<<20)
	for i := 0; i < 65; i++ {
		if _, err = gz.Write(block); err != nil {
			t.Fatal(err)
		}
		hash.Write(block)
	}
	if err = gz.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r := Row{"body_gzip": "large.gz", "decoded_body_sha256": hex.EncodeToString(hash.Sum(nil)), "decoded_bytes": json.Number(fmt.Sprint(65 << 20)), "status": json.Number("200"), "retrieved_utc": "2026-10-14T01:00:00Z"}
	cache := newCompletionObjectCache(64<<20, 8)
	e := newCompletionEvaluator(cache)
	b, _, err := e.checkedBody(context.Background(), r, root, false)
	if err != nil {
		t.Fatal(err)
	}
	if b.size != 65<<20 || b.temp == "" || len(b.raw) != 0 {
		t.Fatalf("large object not spooled: %+v", b)
	}
	temp := b.temp
	b.cleanup()
	if _, err = os.Stat(temp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("spool survives cleanup: %v", err)
	}
	if stats := cache.Stats(); stats.Bytes != 0 || stats.Entries != 0 {
		t.Fatalf("oversized body retained: %+v", stats)
	}
}
func TestCompletionRawCancellationAndDuplicateJSONKeys(t *testing.T) {
	cache := newCompletionObjectCache(1<<20, 1)
	cache.gate <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	root := t.TempDir()
	r := completionRawReceipt(t, root, []byte("x"))
	if _, err := cache.body(ctx, r, root); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	<-cache.gate
	dec := json.NewDecoder(strings.NewReader(`{"tabs":{"a":{"status":"old"},"b":{},"a":{"status":"new"}}}`))
	dec.UseNumber()
	v, err := completionDecode(dec)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := completionMapping(v)
	tabs, _ := completionMapping(m.Values["tabs"])
	if strings.Join(tabs.Keys, ",") != "a,b" {
		t.Fatalf("duplicate key order=%v", tabs.Keys)
	}
	a, _ := completionMapping(tabs.Values["a"])
	if a.Values["status"] != "new" {
		t.Fatal(a)
	}
}

func TestCompletionRawConcurrentCacheChecksEveryReceipt(t *testing.T) {
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, bytes.Repeat([]byte("ordinary content "), 4096))
	cache := newCompletionObjectCache(4<<20, 8)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			claim := Row{}
			for key, value := range receipt {
				claim[key] = value
			}
			if i%3 == 0 {
				claim["decoded_body_sha256"] = strings.Repeat("0", 64)
			}
			body, err := cache.body(context.Background(), claim, root)
			if i%3 == 0 {
				if err == nil || err.Error() != "body_hash_mismatch" {
					t.Errorf("bad claim accepted: %v", err)
				}
			} else if err != nil {
				t.Errorf("valid claim: %v", err)
			} else if Digest(body.raw) != receipt["decoded_body_sha256"] {
				t.Error("wrong shared content")
			}
		}(i)
	}
	close(start)
	wg.Wait()
	stats := cache.Stats()
	// Invalid owners may have to retry, but only one valid load is retained.
	if stats.Loads < 1 || stats.Loads > 9 || stats.Entries != 1 || stats.Bytes > stats.LimitBytes {
		t.Fatalf("unexpected bounded cache state: %+v", stats)
	}
}

func TestCompletionRawFlightWaitsCancelAndBadOwnerDoesNotPoison(t *testing.T) {
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, []byte("ordinary content"))
	bad := Row{}
	for key, value := range receipt {
		bad[key] = value
	}
	bad["decoded_body_sha256"] = strings.Repeat("0", 64)
	cache := newCompletionObjectCache(4<<20, 1)
	cache.gate <- struct{}{}
	first := make(chan error, 1)
	go func() { _, err := cache.body(context.Background(), bad, root); first <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		flights := len(cache.flights)
		cache.mu.Unlock()
		if flights == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("owner did not enter flight")
		}
		time.Sleep(time.Millisecond)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	waiter := make(chan error, 1)
	go func() { _, err := cache.body(waitCtx, receipt, root); waiter <- err }()
	cancel()
	if err := <-waiter; !errors.Is(err, context.Canceled) {
		t.Fatalf("flight waiter did not cancel: %v", err)
	}
	valid := make(chan error, 1)
	go func() { _, err := cache.body(context.Background(), receipt, root); valid <- err }()
	<-cache.gate
	if err := <-first; err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatalf("owner claim changed: %v", err)
	}
	if err := <-valid; err != nil {
		t.Fatalf("owner failure poisoned a valid waiter: %v", err)
	}
	if stats := cache.Stats(); stats.Loads != 2 || stats.Entries != 1 {
		t.Fatalf("unexpected owner/retry loads: %+v", stats)
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.flights) != 0 || len(cache.gate) != 0 {
		t.Fatal("flight or gate token leaked")
	}
}

func TestCompletionRawConcurrentSpillsHavePrivateLifetimes(t *testing.T) {
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, bytes.Repeat([]byte("x"), (2<<20)+1))
	cache := newCompletionObjectCache(64<<20, 8)
	type loaded struct {
		body *completionBody
		err  error
	}
	results := make(chan loaded, 2)
	for i := 0; i < 2; i++ {
		go func() { body, err := cache.body(context.Background(), receipt, root); results <- loaded{body, err} }()
	}
	one, two := <-results, <-results
	for _, result := range []loaded{one, two} {
		if result.err != nil {
			t.Fatal(result.err)
		}
		defer result.body.cleanup()
	}
	if one.body.temp == "" || two.body.temp == "" || one.body.temp == two.body.temp {
		t.Fatal("spilled bodies share a temporary lifetime")
	}
	one.body.cleanup()
	rd, err := two.body.open()
	if err != nil {
		t.Fatalf("first consumer deleted second consumer's body: %v", err)
	}
	rd.Close()
	if stats := cache.Stats(); stats.Loads != 2 || stats.Entries != 0 {
		t.Fatalf("spilled content was retained: %+v", stats)
	}
}

func TestCompletionRawEmptyMemoryAndSpillUseByteWhitespace(t *testing.T) {
	root := t.TempDir()
	for i, raw := range [][]byte{nil, []byte(" \t\n\r\v\f"), []byte("\xc2\xa0"), []byte("\x1c"), []byte("\x00"), []byte("\xff"), append(bytes.Repeat([]byte(" "), 32<<10), 'x'), bytes.Repeat([]byte(" "), 64<<10)} {
		want := i == 0 || i == 1 || i == 7
		path := filepath.Join(root, fmt.Sprintf("%d", i))
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		for _, body := range []completionBody{{raw: raw}, {temp: path}} {
			got, err := body.empty(context.Background())
			if err != nil || got != want {
				t.Fatalf("case=%d spilled=%v empty=%v err=%v want=%v", i, body.temp != "", got, err, want)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := body.empty(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("case=%d ignored cancellation: %v", i, err)
			}
		}
	}
}

func TestCompletionRawCacheClaimsPrecedeChallengeOnMissAndHit(t *testing.T) {
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, []byte("captcha"))
	cache := newCompletionObjectCache(4<<20, 8)
	evaluator := newCompletionEvaluator(cache)
	for repeat := 0; repeat < 2; repeat++ {
		for _, tc := range []struct {
			field   string
			value   any
			problem string
		}{
			{"decoded_body_sha256", strings.Repeat("0", 64), "body_hash_mismatch"},
			{"decoded_bytes", json.Number("1"), "body_length_mismatch"},
			{"decoded_bytes", receipt["decoded_bytes"], "challenge_or_authentication_response"},
		} {
			claim := Row{}
			for key, value := range receipt {
				claim[key] = value
			}
			claim[tc.field] = tc.value
			if _, _, err := evaluator.checkedBody(context.Background(), claim, root, false); err == nil || err.Error() != tc.problem {
				t.Fatalf("repeat=%d claim=%s: %v want=%s", repeat, tc.field, err, tc.problem)
			}
		}
	}
	if stats := cache.Stats(); stats.Loads != 3 || stats.Entries != 1 {
		t.Fatalf("miss/hit paths were not exercised: %+v", stats)
	}
}

func TestCompletionRawCanceledOwnerReleasesFlightForWaiter(t *testing.T) {
	root := t.TempDir()
	receipt := completionRawReceipt(t, root, []byte("ordinary content"))
	cache := newCompletionObjectCache(4<<20, 1)
	cache.gate <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	owner := make(chan error, 1)
	go func() { _, err := cache.body(ctx, receipt, root); owner <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		flights := len(cache.flights)
		cache.mu.Unlock()
		if flights == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("owner did not enter flight")
		}
		time.Sleep(time.Millisecond)
	}
	waiter := make(chan error, 1)
	go func() { _, err := cache.body(context.Background(), receipt, root); waiter <- err }()
	cancel()
	if err := <-owner; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner did not cancel: %v", err)
	}
	<-cache.gate
	if err := <-waiter; err != nil {
		t.Fatalf("owner cancellation poisoned waiter: %v", err)
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.flights) != 0 || len(cache.gate) != 0 {
		t.Fatal("canceled owner leaked a flight or token")
	}
}
