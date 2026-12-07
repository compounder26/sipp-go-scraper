package offline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func normalizeCachedFixture(t *testing.T, normalizer *Normalizer, f normalizationFixture) Normalized {
	t.Helper()
	raw, err := json.Marshal(f.record)
	if err != nil {
		t.Fatal(err)
	}
	n, err := normalizer.NormalizeCase(f.path, raw, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNormalizerCachePreservesRowsAndObservationGuards(t *testing.T) {
	f := newNormalizationFixture(t)
	detail := obj(f.record["detail"])
	judges := fixtureTable([]string{"Tanggal Penetapan", "Nama Hakim/Majelis Hakim", "Posisi", "Aktif"}, []string{"1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"}, []string{"1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"})
	detail["fragments"] = []any{
		Row{"kind": "show_penetapan", "receipt": f.receipt(t, judges)},
		Row{"kind": "show_jadwal_sidang", "receipt": f.receipt(t, fixtureTable([]string{"1", "12 Jan 2026", "09:00", "Hearing"}))},
		Row{"kind": "show_putusan", "receipt": f.receipt(t, fixtureTable([]string{"Tanggal Putusan", "11 Jan 2026"}))},
	}
	normalizer := NewNormalizer(1 << 20)
	for i := 0; i < 3; i++ {
		// The outer observation drives schedule parsing. Receipt time separately
		// drives the source observation and decision registration/date guard.
		detail["retrieved_utc"] = []string{"2026-01-10", "2026-01-13", "2026-01-14"}[i]
		for _, fragment := range array(detail["fragments"]) {
			obj(obj(fragment)["receipt"])["retrieved_utc"] = []string{"2026-01-10", "2026-01-12", "2026-01-13"}[i]
		}
		if i == 2 {
			obj(f.record["listing"])["register_date"] = "2026-01-12"
		}
		want := normalizeFixture(t, f)
		got := normalizeCachedFixture(t, normalizer, f)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("iteration %d cached normalization differs\ngot: %#v\nwant: %#v", i, got, want)
		}
		rows := got.Events["judge_appointments"]
		if len(rows) != 2 || rows[0]["event_key"] == rows[1]["event_key"] {
			t.Fatalf("cache lost repeated seats: %#v", rows)
		}
		wantEligible := []int{0, 1, 0}[i]
		if got.Events["decision_dates"][0]["eligible_date"] != wantEligible {
			t.Fatalf("iteration %d retained another case's decision guard", i)
		}
		wantFlags := []string{`["future_at_observation"]`, `[]`, `[]`}[i]
		if got.Events["hearing_schedule"][0]["quality_flags"] != wantFlags {
			t.Fatalf("iteration %d retained another observation's schedule guard", i)
		}
	}
	stats := normalizer.CacheStats()
	if stats.Loads != 4 || stats.Hits != 8 || stats.Entries != 4 {
		t.Fatalf("unexpected cache reuse: %+v", stats)
	}
}

func TestNormalizerNewRunAndStandaloneReadChangedObjects(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := f.receipt(t, fixtureTable([]string{"Tanggal Putusan", "9 Jan 2026"}))
	obj(f.record["detail"])["fragments"] = []any{Row{"kind": "show_putusan", "receipt": receipt}}
	firstRun := NewNormalizer(1 << 20)
	_ = normalizeCachedFixture(t, firstRun, f)
	other := f.receipt(t, "changed body")
	compressed, err := os.ReadFile(filepath.Join(f.root, pyStr(other["body_gzip"])))
	if err != nil {
		t.Fatal(err)
	}
	// This edit occurs between runs. Same-run edits are outside the immutable
	// archive contract and deliberately do not invalidate an existing cache.
	if err := os.WriteFile(filepath.Join(f.root, pyStr(receipt["body_gzip"])), compressed, 0600); err != nil {
		t.Fatal(err)
	}
	want := normalizeFixture(t, f)
	got := normalizeCachedFixture(t, NewNormalizer(1<<20), f)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("a new normalizer borrowed verification from a previous run")
	}
	if sourceByKind(got, "show_putusan")["quality_flags"] != `["body_hash_mismatch"]` {
		t.Fatalf("changed object escaped verification: %#v", got)
	}
	for _, budget := range []int{0, -1} {
		disabled := NewNormalizer(budget)
		if !reflect.DeepEqual(normalizeCachedFixture(t, disabled, f), want) || disabled.CacheStats().Entries != 0 {
			t.Fatalf("disabled cache %d changed normalization", budget)
		}
	}
}

func TestObjectCacheRechecksClaimsAndDoesNotCacheFailures(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := f.receipt(t, "verified")
	n := NewNormalizer(1 << 20)
	if _, err := n.verifiedObject(receipt, f.root); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		field string
		value any
		want  string
	}{{"decoded_body_sha256", "wrong", "body_hash_mismatch"}, {"decoded_bytes", 1, "body_length_mismatch"}, {"decoded_bytes", "8", "body_length_mismatch"}} {
		bad := Row{}
		for key, value := range receipt {
			bad[key] = value
		}
		bad[test.field] = test.value
		if _, err := n.verifiedObject(bad, f.root); err == nil || err.Error() != test.want {
			t.Fatalf("cached %s mismatch = %v; want %s", test.field, err, test.want)
		}
	}
	if stats := n.CacheStats(); stats.Loads != 1 || stats.Hits != 3 {
		t.Fatalf("claim checks reread a cached object: %+v", stats)
	}
	fresh := NewNormalizer(1 << 20)
	bad := f.receipt(t, "first claim bad")
	sha := bad["decoded_body_sha256"]
	bad["decoded_body_sha256"] = "wrong"
	if _, err := fresh.verifiedObject(bad, f.root); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatalf("first bad claim = %v", err)
	}
	if fresh.CacheStats().Entries != 0 || len(fresh.objects.pending) != 0 {
		t.Fatal("a failed receipt retained cache state")
	}
	bad["decoded_body_sha256"] = sha
	if _, err := fresh.verifiedObject(bad, f.root); err != nil || fresh.CacheStats().Entries != 1 {
		t.Fatalf("valid receipt after bad claim = %v", err)
	}
}

func TestObjectCacheIsolatesRootsAndEveryNewLogicalPath(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := f.receipt(t, "verified content")
	n := NewNormalizer(1 << 20)
	if _, err := n.verifiedObject(receipt, f.root); err != nil {
		t.Fatal(err)
	}
	other := newNormalizationFixture(t)
	otherReceipt := other.receipt(t, "different content")
	wrongBody, err := os.ReadFile(filepath.Join(other.root, pyStr(otherReceipt["body_gzip"])))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other.root, pyStr(receipt["body_gzip"])), wrongBody, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := n.verifiedObject(receipt, other.root); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatalf("another root borrowed claimed SHA verification: %v", err)
	}
	newPath := Row{}
	for key, value := range receipt {
		newPath[key] = value
	}
	newPath["body_gzip"] = "objects/new-path.gz"
	if err := os.WriteFile(filepath.Join(f.root, "objects", "new-path.gz"), wrongBody, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := n.verifiedObject(newPath, f.root); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatalf("a new path borrowed claimed SHA verification: %v", err)
	}
	newPath["body_gzip"] = "objects/missing.gz"
	_, _, want := verifyBodyResolved(newPath, f.root)
	if _, err := n.verifiedObject(newPath, f.root); err == nil || err.Error() != want.Error() {
		t.Fatalf("missing path changed error: %v; want %v", err, want)
	}
	newPath["body_gzip"] = filepath.Join(other.root, pyStr(receipt["body_gzip"]))
	if _, err := n.verifiedObject(newPath, f.root); err == nil || err.Error() != "body_path_outside_source_root" {
		t.Fatalf("outside absolute path borrowed claimed SHA verification: %v", err)
	}
	link := filepath.Join(f.root, "objects", "outside-link.gz")
	if err := os.Symlink(filepath.Join(other.root, pyStr(receipt["body_gzip"])), link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	newPath["body_gzip"] = "objects/outside-link.gz"
	if _, err := n.verifiedObject(newPath, f.root); err == nil || err.Error() != "body_path_outside_source_root" {
		t.Fatalf("outside symlink borrowed claimed SHA verification: %v", err)
	}
}

func TestObjectCacheDeduplicatesConcurrentLoads(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := f.receipt(t, "<p>"+strings.Repeat("data ", 200000)+"</p>")
	n := NewNormalizer(8 << 20)
	const workers = 32
	start := make(chan struct{})
	results := make(chan *verifiedObject, workers)
	errors := make(chan error, workers)
	var ready sync.WaitGroup
	ready.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			ready.Done()
			<-start
			body, err := n.verifiedObject(receipt, f.root)
			results <- body
			errors <- err
		}()
	}
	ready.Wait()
	close(start)
	var first *verifiedObject
	for i := 0; i < workers; i++ {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
		body := <-results
		if first == nil {
			first = body
		} else if body != first {
			t.Fatal("concurrent readers decoded separate objects")
		}
	}
	if stats := n.CacheStats(); stats.Loads != 1 || stats.Entries != 1 || len(n.objects.pending) != 0 {
		t.Fatalf("concurrent cache stats = %+v", stats)
	}
}

func TestObjectCacheFlightWaitersValidateTheirOwnClaims(t *testing.T) {
	for _, badLeader := range []bool{false, true} {
		f := newNormalizationFixture(t)
		receipt := f.receipt(t, "flight verified content")
		badReceipt := Row{}
		for key, value := range receipt {
			badReceipt[key] = value
		}
		badReceipt["decoded_body_sha256"] = "wrong"
		n := NewNormalizer(1 << 20)
		key := objectLogicalKey{f.root, filepath.Join(f.root, pyStr(receipt["body_gzip"]))}
		flight := &objectFlight{done: make(chan struct{})}
		n.objects.pending[key] = flight
		validResult, badResult := make(chan error, 1), make(chan error, 1)
		go func() { _, err := n.verifiedObject(receipt, f.root); validResult <- err }()
		go func() { _, err := n.verifiedObject(badReceipt, f.root); badResult <- err }()
		deadline := time.Now().Add(5 * time.Second)
		for n.CacheStats().Misses != 2 {
			if time.Now().After(deadline) {
				t.Fatal("waiters did not join controlled flight")
			}
			runtime.Gosched()
		}
		body, err := loadObject(receipt, f.root)
		if err != nil {
			t.Fatal(err)
		}
		body.parsed = parseHTML(body.raw)
		leaderReceipt := receipt
		if badLeader {
			leaderReceipt = badReceipt
		}
		leaderErr := checkBodyReceipt(leaderReceipt, len(body.raw), body.sha)
		n.objects.mu.Lock()
		flight.body = body
		if leaderErr == nil {
			n.objects.retain(key, body)
		}
		delete(n.objects.pending, key)
		close(flight.done)
		n.objects.mu.Unlock()
		if err := <-validResult; err != nil {
			t.Fatalf("valid waiter inherited leader claim: %v", err)
		}
		if err := <-badResult; err == nil || err.Error() != "body_hash_mismatch" {
			t.Fatalf("bad waiter inherited leader claim: %v", err)
		}
		if n.CacheStats().Entries != 1 {
			t.Fatal("valid waiter did not retain the verified object")
		}
	}
}

func TestObjectCacheBoundsEntriesAndParsedMemory(t *testing.T) {
	f := newNormalizationFixture(t)
	n := NewNormalizer(6000)
	for i := 1; i <= 40; i++ {
		receipt := f.receipt(t, "<table><tr><td>"+strings.Repeat(" ", 10000)+strings.Repeat("x", i)+strings.Repeat(" ", 10000)+"</td></tr></table>")
		if _, err := n.verifiedObject(receipt, f.root); err != nil {
			t.Fatal(err)
		}
		if stats := n.CacheStats(); stats.Bytes > stats.LimitBytes || stats.Entries != 0 {
			t.Fatalf("oversized object retained: %+v", stats)
		}
	}
	for i := 1; i <= 40; i++ {
		if _, err := n.verifiedObject(f.receipt(t, strings.Repeat("x", i)), f.root); err != nil {
			t.Fatal(err)
		}
		stats := n.CacheStats()
		if stats.Bytes > stats.LimitBytes || stats.Entries > 5 || len(n.objects.pending) != 0 || n.objects.lru.Len() != stats.Entries {
			t.Fatalf("cache bound failed: %+v", stats)
		}
	}
	if n.CacheStats().Evictions == 0 {
		t.Fatal("bounded cache did not evict old logical paths")
	}
}

func TestObjectCacheCountsParsedSliceStorage(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := f.receipt(t, "<table>"+strings.Repeat("<tr><td>x</td></tr>", 1000)+"</table>")
	n := NewNormalizer(48 << 10)
	for i := 0; i < 2; i++ {
		body, err := n.verifiedObject(receipt, f.root)
		if err != nil {
			t.Fatal(err)
		}
		if cap(body.raw) >= n.objects.limit {
			t.Fatal("fixture does not distinguish raw-body and parsed-memory accounting")
		}
		if n.CacheStats().Entries != 0 {
			t.Fatal("parsed row/slice memory was omitted from the cache budget")
		}
	}
	if n.CacheStats().Loads != 2 {
		t.Fatal("an oversized parsed object was cached")
	}
}

func TestNormalizerAuditLiveBypassesArchiveCache(t *testing.T) {
	f := newNormalizationFixture(t)
	listing := obj(f.record["listing"])
	record := Row{}
	for key, value := range listing {
		record[key] = value
	}
	record["identity_verified"] = true
	record["finished_utc"] = "2026-01-10"
	record["fragments"] = []any{Row{"kind": "detail", "receipt": obj(f.record["detail"])["detail_receipt"]}}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	n := NewNormalizer(1 << 20)
	want, wantErr := NormalizeCase(f.path, raw, true)
	got, gotErr := n.NormalizeCase(f.path, raw, true)
	if wantErr != nil || gotErr != nil || !reflect.DeepEqual(got, want) || n.CacheStats().Loads != 0 {
		t.Fatalf("audit live used archive cache: %v %v %+v", wantErr, gotErr, n.CacheStats())
	}
}
