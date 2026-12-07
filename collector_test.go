package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig(dir string) Config {
	return Config{Output: dir, From: "2026-01-01", To: "2026-10-07", Workers: 8, PerHost: 2, CasesPerCourt: 2, MinInterval: time.Millisecond, Timeout: 2 * time.Second, Duration: 15 * time.Second, MaxBytes: 1000000, Attachments: true}
}

type fakeSIPP struct {
	mu                sync.Mutex
	sessions          map[string]string
	contexts          map[string]string
	jars              map[string]map[string]bool
	sequence          int
	ignoredFilter     bool
	requireBoundToken bool
	failCase          string
	extraTabs         bool
	processTabs       bool
	costBody          *string
	failFallback      bool
	origin            string
	requestCounts     map[string]int
}

func fakeServer(t *testing.T) (*fakeSIPP, *httptest.Server) {
	t.Helper()
	f := &fakeSIPP{sessions: map[string]string{}, contexts: map[string]string{}, jars: map[string]map[string]bool{}, requestCounts: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	f.origin = server.URL
	t.Cleanup(server.Close)
	return f, server
}
func (f *fakeSIPP) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requestCounts[r.URL.Path]++
	if r.URL.Path == "/robots.txt" {
		http.NotFound(w, r)
		return
	}
	sid := ""
	if cookie, e := r.Cookie("sid"); e == nil {
		sid = cookie.Value
	}
	if sid == "" {
		f.sequence++
		sid = fmt.Sprint(f.sequence)
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: sid, Path: "/"})
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	switch {
	case r.URL.Path == "/search/form":
		fmt.Fprint(w, `<form method="post" action="/list_perkara/search_detail"><select name="tgl_pendaftaran_select"><option value="1" selected>Sama</option><option value="6">Antara</option></select><input name="from_tgl_pendaftaran"><input name="to_tgl_pendaftaran"><select name="no_perkara_select"><option value="1">Sama Dengan</option></select><input name="no_perkara"><input type="checkbox" name="bad" value="ignored"><input type="hidden" name="enc" value="token"></form>`)
	case r.URL.Path == "/list_perkara/search_detail":
		r.ParseForm()
		if r.Form.Get("bad") != "" {
			http.Error(w, "unchecked control submitted", 400)
			return
		}
		f.sessions[sid] = r.Form.Get("from_tgl_pendaftaran")
		if f.sessions[sid] == "01/01/2100" && !f.ignoredFilter {
			fmt.Fprint(w, `<script>var totalPage=0;</script>`)
			return
		}
		if strings.HasPrefix(r.Form.Get("no_perkara"), "3/") {
			fmt.Fprint(w, f.list(2))
			return
		}
		fmt.Fprint(w, f.list(1))
	case strings.HasPrefix(r.URL.Path, "/list_perkara/page/"):
		if f.sessions[sid] != "01/01/2026" {
			fmt.Fprint(w, `<script>var totalPage=999;</script>`)
			return
		}
		fmt.Fprint(w, f.list(2))
	case strings.HasPrefix(r.URL.Path, "/show_detil/"):
		if f.requireBoundToken && f.sessions[sid] != "01/01/2026" {
			http.Redirect(w, r, "/", 302)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/show_detil/")
		f.contexts[sid] = id
		if f.jars[id] == nil {
			f.jars[id] = map[string]bool{}
		}
		f.jars[id][sid] = true
		http.Redirect(w, r, "/index.php/detil_perkara", 302)
	case r.URL.Path == "/index.php/detil_perkara":
		id := f.contexts[sid]
		fmt.Fprintf(w, `<a href="#tabs1">Data</a><a href="#tabs2">History</a><a href="#tabs3">Judgment</a><div id="usual2"><table><tr><td>Nomor Perkara</td><td>%s/Pdt.G/2026/PA.Test</td></tr></table></div><script>$('#tabs2').load('%s/show_riwayat_perkara/%s');$('#tabs3').load('%s/show_putusan/%s');</script>`, id, f.origin, id, f.origin, id)
		if f.extraTabs {
			fmt.Fprintf(w, `<a href="#tabs4">Costs</a><a href="#tabs5">Order</a><script>$('#tabs4').load('%s/show_biaya_perkara/%s');$('#tabs5').load('%s/show_penetapan/%s');</script>`, f.origin, id, f.origin, id)
		}
		if f.processTabs {
			fmt.Fprintf(w, `<a href="#tabs6">Schedule</a><script>$('#tabs6').load('%s/show_jadwal_sidang/%s');</script>`, f.origin, id)
		}
	case strings.HasPrefix(r.URL.Path, "/show_riwayat_perkara/"):
		f.contexts[sid] = strings.TrimPrefix(r.URL.Path, "/show_riwayat_perkara/")
		http.Redirect(w, r, "/index.php/history", 302)
	case r.URL.Path == "/index.php/history":
		fmt.Fprintf(w, `<table><tr><td>Nomor Perkara</td><td>%s/Pdt.G/2026/PA.Test</td></tr><tr><td>Tanggal Pendaftaran</td><td>02 Jan 2026</td></tr></table>`, f.contexts[sid])
	case strings.HasPrefix(r.URL.Path, "/show_putusan/"):
		id := strings.TrimPrefix(r.URL.Path, "/show_putusan/")
		if id == f.failCase {
			http.NotFound(w, r)
			return
		}
		f.contexts[sid] = id
		http.Redirect(w, r, "/index.php/putusan", 302)
	case r.URL.Path == "/index.php/putusan":
		if f.extraTabs && f.contexts[sid] == "2" {
			fmt.Fprint(w, `<table><tr><td>Status Putusan</td><td>Dicabut</td></tr></table>`)
			return
		}
		fmt.Fprintf(w, `<table><tr><td>Nomor Perkara</td><td>%s/Pdt.G/2026/PA.Test</td></tr><tr><td>Tanggal Putusan</td><td>15 Feb 2026</td></tr></table>`, f.contexts[sid])
		if f.extraTabs {
			fmt.Fprint(w, `<table><tr><td>Status Putusan</td><td>Dikabulkan</td></tr></table>`)
		}
	case strings.HasPrefix(r.URL.Path, "/show_penetapan/"):
		if f.failFallback {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `<table><tr><td>Tanggal Pencabutan</td><td>15 Feb 2026</td></tr></table>`)
	case strings.HasPrefix(r.URL.Path, "/show_biaya_perkara/"):
		if f.costBody != nil {
			fmt.Fprint(w, *f.costBody)
			return
		}
		fmt.Fprint(w, `<table><tr><td>Biaya</td><td>12345</td></tr></table>`)
	case strings.HasPrefix(r.URL.Path, "/show_jadwal_sidang/"):
		fmt.Fprint(w, `<table><tr><td>1</td><td>22 Okt 2026</td><td>10:00</td><td>Sidang pertama</td></tr></table>`)
	default:
		fmt.Fprintf(w, `<h1>PENGADILAN AGAMA TEST</h1><script>popup_form('%s/search/form')</script>%s`, f.origin, f.list(1))
	}
}
func (f *fakeSIPP) list(page int) string {
	ids := []int{1, 2}
	if page == 2 {
		ids = []int{3}
	}
	s := `<script>var totalPage=3;function next(pageNumber){window.open('` + f.origin + `/list_perkara/page/'+pageNumber+'/token/key/col/2');}</script><table>`
	for _, i := range ids {
		s += fmt.Sprintf(`<tr><td>%d</td><td>%d/Pdt.G/2026/PA.Test</td><td>02 Jan 2026</td><td>Cerai Gugat</td><td>Disamarkan</td><td>Persidangan</td><td>1 Hari</td><td><a href="%s/show_detil/%d">detil</a></td></tr>`, i, i, f.origin, i)
	}
	return s + `</table>`
}
func testRun(t *testing.T, server *httptest.Server, output, runID string, overrides ...func(*Config)) (map[string]any, *Engine) {
	t.Helper()
	cfg := testConfig(output)
	for _, override := range overrides {
		override(&cfg)
	}
	engine := newEngine(cfg)
	engine.allowLocal = true
	u, _ := url.Parse(server.URL)
	engine.gate(u).interval = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	engine.cancel = cancel
	defer engine.transport.CloseIdleConnections()
	report, err := run(ctx, engine, []Court{{Name: "PENGADILAN AGAMA TEST", Branch: "agama", Type: "PA", URL: server.URL}}, output, runID)
	if err != nil {
		t.Fatal(err)
	}
	return report, engine
}
func TestConcurrentCasesHaveIndependentSessionsAndResume(t *testing.T) {
	f, server := fakeServer(t)
	dir := t.TempDir()
	report, _ := testRun(t, server, dir, "first")
	if report["complete_case_details"] != 3 || report["complete_selected_scope"] != true {
		t.Fatalf("unexpected result: %s", jsonString(report))
	}
	f.mu.Lock()
	seen := map[string]string{}
	for id, jars := range f.jars {
		for sid := range jars {
			if other := seen[sid]; other != "" && other != id {
				t.Fatalf("shared cookie session %s across %s/%s", sid, id, other)
			}
			seen[sid] = id
		}
	}
	before := f.requestCounts["/show_detil/1"]
	f.mu.Unlock()
	again, _ := testRun(t, server, dir, "resume")
	if again["reused_case_details"] != 3 || again["complete_case_details"] != 0 {
		t.Fatalf("not resumed: %s", jsonString(again))
	}
	if f.requestCounts["/show_detil/1"] != before {
		t.Fatal("complete case fetched again")
	}
}

func TestSurvivalProfileSkipsExtrasAndResolvesTermination(t *testing.T) {
	f, server := fakeServer(t)
	f.extraTabs = true
	dir := t.TempDir()
	override := func(c *Config) { c.Profile = "survival"; c.Attachments = false }
	report, _ := testRun(t, server, dir, "survival", override)
	if report["complete_case_details"] != 3 || report["complete_selected_scope"] != true {
		t.Fatal(jsonString(report))
	}
	for path, count := range f.requestCounts {
		if strings.HasPrefix(path, "/show_biaya_perkara/") || strings.HasPrefix(path, "/show_penetapan/") && path != "/show_penetapan/2" {
			t.Fatalf("unnecessary tab fetched %s: %d", path, count)
		}
	}
	if f.requestCounts["/show_penetapan/2"] != 1 {
		t.Fatal("unresolved withdrawal did not fetch its procedural evidence")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "courts", "*", "cases", "*.json"))
	for _, file := range files {
		var r CaseRecord
		b, _ := os.ReadFile(file)
		json.Unmarshal(b, &r)
		if r.Complete || !r.ScopeComplete || !r.Detail.SurvivalComplete || recordReady(r, "full") {
			t.Fatal("profile completeness conflated with all-tabs completeness")
		}
	}
	again, _ := testRun(t, server, dir, "resume", override)
	if again["reused_case_details"] != 3 {
		t.Fatal("survival checkpoints not reused")
	}
}

func TestSurvivalFallbackFailureRemainsIncomplete(t *testing.T) {
	f, server := fakeServer(t)
	f.extraTabs = true
	f.failFallback = true
	report, _ := testRun(t, server, t.TempDir(), "fallback_failure", func(c *Config) { c.Profile = "survival"; c.Attachments = false })
	if report["complete_case_details"] != 2 || report["failed_case_jobs"] != 1 || report["complete_selected_scope"] != false {
		t.Fatal(jsonString(report))
	}
}

func TestSpareWorkersReallocatedAfterCourtsFinish(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Workers = 16
	cfg.AutoBalance = true
	cfg.MaxPerHost = 8
	e := newEngine(cfg)
	defer e.transport.CloseIdleConnections()
	states := []*State{}
	for i := 0; i < 8; i++ {
		states = append(states, &State{Court: Court{URL: fmt.Sprintf("https://court%d.go.id/", i)}})
	}
	rebalance(states, e)
	if states[0].caseLimit != 2 || e.hostConcurrency.Load() != 2 {
		t.Fatal("initial fair allocation incorrect")
	}
	for i := 2; i < 8; i++ {
		states[i].finished = true
	}
	rebalance(states, e)
	if states[0].caseLimit != 8 || e.hostConcurrency.Load() != 8 {
		t.Fatal("spare capacity not reallocated to remaining courts")
	}
	states[1].finished = true
	rebalance(states, e)
	if states[0].caseLimit != 8 || e.hostConcurrency.Load() != 8 {
		t.Fatal("automatic maximum exceeded")
	}
}

func TestAutoBalanceFillsPoolForOneCourt(t *testing.T) {
	_, server := fakeServer(t)
	report, _ := testRun(t, server, t.TempDir(), "balanced", func(c *Config) { c.AutoBalance = true; c.MaxPerHost = 8 })
	summary := report["courts"].([]Summary)[0]
	if summary.PeakActiveCases != 2 || !summary.DetailProbeVerified || report["complete_case_details"] != 3 {
		t.Fatalf("spare workers not dispatched: %s", jsonString(report))
	}
}

func TestBacklogAllocationGrowsEarlyAndShrinksWithRemainingWork(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Workers, cfg.MaxPerHost, cfg.AutoBalance = 32, 16, true
	e := newEngine(cfg)
	defer e.transport.CloseIdleConnections()
	states := []*State{}
	for i := 0; i < 8; i++ {
		total := 200
		if i == 0 {
			total = 18000
		}
		states = append(states, &State{Store: &Store{}, Summary: Summary{StartTotal: &total}})
	}
	rebalance(states, e)
	if states[0].caseLimit != 16 || states[0].Store.HTTPConcurrency.Load() != 16 || states[1].caseLimit != 4 {
		t.Fatal("large backlog did not receive early capacity while retaining small-court capacity")
	}
	states[0].Summary.Reused = 17990
	rebalance(states, e)
	if states[0].caseLimit != 4 || states[0].Store.HTTPConcurrency.Load() != 4 {
		t.Fatal("completed and reused records still inflated the backlog")
	}
	states[0].Summary.Reused = 0
	e.cfg.MaxCases = 40
	rebalance(states, e)
	for _, s := range states {
		if s.caseLimit != 4 || s.Store.HTTPConcurrency.Load() != 4 {
			t.Fatal("pilot case cap ignored in allocation")
		}
	}
}

func TestGrowingHostLimitWakesAlreadyQueuedRequests(t *testing.T) {
	g := &hostGate{interval: time.Millisecond, minimum: time.Millisecond}
	var limit atomic.Int64
	limit.Store(1)
	if err := g.acquireDynamic(context.Background(), func() int { return int(limit.Load()) }, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- g.acquireDynamic(ctx, func() int { return int(limit.Load()) }, 0) }()
	limit.Store(2)
	if err := <-done; err != nil {
		t.Fatal("queued request retained obsolete cap", err)
	}
	g.release(200, time.Millisecond, "")
	g.release(200, time.Millisecond, "")
}
func TestFailureIsPerCaseAndPartialTabsResume(t *testing.T) {
	f, server := fakeServer(t)
	f.failCase = "2"
	dir := t.TempDir()
	report, _ := testRun(t, server, dir, "failed")
	if report["complete_case_details"] != 2 || report["failed_case_jobs"] != 1 || report["complete_selected_scope"] != false {
		t.Fatalf("failure stopped unrelated cases: %s", jsonString(report))
	}
	f.mu.Lock()
	f.failCase = ""
	history := f.requestCounts["/show_riwayat_perkara/2"]
	f.mu.Unlock()
	again, e := testRun(t, server, dir, "resume")
	if again["complete_case_details"] != 1 || again["reused_case_details"] != 2 || again["complete_selected_scope"] != true {
		t.Fatalf("resume result: %s", jsonString(again))
	}
	if e.metrics.CachedTabs.Load() != 1 || f.requestCounts["/show_riwayat_perkara/2"] != history {
		t.Fatal("successful partial tab was not reused")
	}
}
func TestIgnoredFilterCannotProduceCases(t *testing.T) {
	f, server := fakeServer(t)
	f.ignoredFilter = true
	report, _ := testRun(t, server, t.TempDir(), "ignored")
	if report["complete_case_details"] != 0 || report["court_counts_discovered"] != 0 {
		t.Fatalf("ignored filter passed: %s", jsonString(report))
	}
	for path := range f.requestCounts {
		if strings.HasPrefix(path, "/show_detil/") {
			t.Fatal("case requested before filter proved")
		}
	}
}

func TestSessionBoundTokensResolveInAnIndependentJar(t *testing.T) {
	f, server := fakeServer(t)
	f.requireBoundToken = true
	dir := t.TempDir()
	report, _ := testRun(t, server, dir, "rebound")
	if report["complete_case_details"] != 3 || report["failed_case_jobs"] != 0 {
		t.Fatalf("token recovery failed: %s", jsonString(report))
	}
	files, _ := filepath.Glob(filepath.Join(dir, "courts", "*", "cases", "*.json"))
	for _, file := range files {
		b, _ := os.ReadFile(file)
		var r CaseRecord
		json.Unmarshal(b, &r)
		if r.Detail == nil || r.Detail.TokenResolution == nil || r.Detail.Receipt.CaseID != r.Listing.ID {
			t.Fatal("missing token-rebinding or case-journal evidence")
		}
	}
}
func TestRobotsAndAccessErrorsCannotBeBypassed(t *testing.T) {
	var detailRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			fmt.Fprint(w, "User-agent: AcademicSippArchive\nDisallow: /private\n")
			return
		}
		detailRequests++
		fmt.Fprint(w, "ok")
	}))
	defer server.Close()
	cfg := testConfig(t.TempDir())
	engine := newEngine(cfg)
	engine.allowLocal = true
	store, e := newStore(cfg.Output)
	if e != nil {
		t.Fatal(e)
	}
	defer store.close()
	_, e = engine.session(store).fetch(context.Background(), "GET", server.URL+"/private", nil, "case_detail")
	if e == nil || !strings.Contains(e.Error(), "robots_disallowed") || detailRequests != 0 {
		t.Fatalf("robots failure: %v requests=%d", e, detailRequests)
	}
}

func TestUnresolvedRobotsStopsBeforeCaseRequest(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		body   string
	}{
		{"forbidden", http.StatusForbidden, "Forbidden"},
		{"challenge", http.StatusOK, "<html><title>Verify you are human</title></html>"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requested int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/robots.txt" {
					requested++
					http.NotFound(w, r)
					return
				}
				w.WriteHeader(tt.status)
				fmt.Fprint(w, tt.body)
			}))
			defer server.Close()
			cfg := testConfig(t.TempDir())
			engine := newEngine(cfg)
			engine.allowLocal = true
			store, err := newStore(cfg.Output)
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			_, err = engine.session(store).fetch(context.Background(), "GET", server.URL+"/case", nil, "case_detail")
			want := fmt.Sprintf("robots_unresolved_http_%d", tt.status)
			if err == nil || err.Error() != want || requested != 0 {
				t.Fatalf("wanted %q and zero case requests; got %v and %d", want, err, requested)
			}
		})
	}
}
func TestHostRateLimitAndCancellation(t *testing.T) {
	g := &hostGate{interval: time.Millisecond, minimum: time.Millisecond}
	if e := g.acquire(context.Background(), 2, 0); e != nil {
		t.Fatal(e)
	}
	g.release(429, time.Millisecond, "120")
	g.mu.Lock()
	cooldown := time.Until(g.cooldown)
	g.mu.Unlock()
	if cooldown < 119*time.Second {
		t.Fatal("Retry-After ignored")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if e := g.acquire(ctx, 2, 0); e == nil {
		t.Fatal("cancel ignored")
	}
	g.mu.Lock()
	g.cooldown = time.Time{}
	g.mu.Unlock()
	if e := g.acquire(context.Background(), 2, 0); e != nil {
		t.Fatal(e)
	}
	g.release(403, time.Millisecond, "")
	if e := g.acquire(context.Background(), 2, 0); e == nil {
		t.Fatal("403 did not stop host")
	}
}

func TestZeroSpacingRetainsFailureBackoffAndRobotsDelay(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.MinInterval = 0
	e := newEngine(cfg)
	defer e.transport.CloseIdleConnections()
	u, _ := url.Parse("https://sipp.example.go.id/")
	g := e.gate(u)
	if g.interval != 0 {
		t.Fatal("zero spacing retained an artificial startup delay")
	}
	if err := g.acquire(context.Background(), 2, 0); err != nil {
		t.Fatal(err)
	}
	g.release(503, time.Millisecond, "")
	if g.interval < 500*time.Millisecond {
		t.Fatal("zero spacing disabled failure backoff")
	}
	g.interval = 0
	if err := g.acquire(context.Background(), 2, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	g.release(200, time.Millisecond, "")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := g.acquire(ctx, 2, 100*time.Millisecond); err == nil {
		t.Fatal("robots delay bypassed by zero spacing")
	}
}

func TestZeroSpacingDoesNotThrottleSlowSuccessfulResponses(t *testing.T) {
	g := &hostGate{}
	for i := 0; i < 32; i++ {
		if err := g.acquire(context.Background(), 2, 0); err != nil {
			t.Fatal(err)
		}
		g.release(200, 4*time.Second, "")
	}
	if g.interval != 0 {
		t.Fatal("slow successful responses introduced fixed spacing")
	}
}

func TestTruncatedSuccessResponseTriggersFailureBackoff(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000")
		fmt.Fprint(w, "truncated")
	}))
	defer server.Close()
	cfg := testConfig(t.TempDir())
	cfg.MinInterval = 0
	e := newEngine(cfg)
	e.allowLocal = true
	defer e.transport.CloseIdleConnections()
	s, err := newStore(cfg.Output)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	p, err := e.session(s).raw(context.Background(), "GET", server.URL, nil, "truncated_fixture", 0)
	if err == nil || p.Receipt.Status != 200 || p.Receipt.Error == "" {
		t.Fatal("truncated response did not retain failure receipt")
	}
	u, _ := url.Parse(server.URL)
	if e.gate(u).interval < 500*time.Millisecond {
		t.Fatal("body read failure was treated as a successful request")
	}
}

func TestHTTPConcurrencyIsParallelAndBounded(t *testing.T) {
	var active, maximum atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			http.NotFound(w, r)
			return
		}
		n := active.Add(1)
		defer active.Add(-1)
		for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
		}
		time.Sleep(30 * time.Millisecond)
		fmt.Fprint(w, "ok")
	}))
	defer server.Close()
	cfg := testConfig(t.TempDir())
	cfg.Workers = 3
	cfg.PerHost = 2
	e := newEngine(cfg)
	e.allowLocal = true
	defer e.transport.CloseIdleConnections()
	u, _ := url.Parse(server.URL)
	e.gate(u).interval = time.Millisecond
	s, err := newStore(cfg.Output)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.session(s).fetch(context.Background(), "GET", server.URL+"/data", nil, "test")
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if maximum.Load() != 2 {
		t.Fatalf("expected two overlapping requests, observed %d", maximum.Load())
	}
}

func TestDeadlineStopsSlowResponseBodies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, "started")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	cfg := testConfig(t.TempDir())
	e := newEngine(cfg)
	e.allowLocal = true
	defer e.transport.CloseIdleConnections()
	u, _ := url.Parse(server.URL)
	e.gate(u).interval = time.Millisecond
	s, err := newStore(cfg.Output)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = e.session(s).fetch(ctx, "GET", server.URL+"/slow", nil, "test")
	if err == nil || time.Since(start) > time.Second {
		t.Fatalf("deadline not enforced: %v %v", err, time.Since(start))
	}
}
func TestUnlimitedCollectionRemainsCancellable(t *testing.T) {
	parent, stop := context.WithCancel(context.Background())
	defer stop()
	ctx, cancel := collectionContext(parent, 0)
	defer cancel()
	if _, deadline := ctx.Deadline(); deadline || ctx.Err() != nil {
		t.Fatal("unlimited collection unexpectedly has a deadline or is cancelled")
	}
	stop()
	if ctx.Err() != context.Canceled {
		t.Fatal("parent cancellation did not propagate")
	}
	bounded, finish := collectionContext(context.Background(), time.Millisecond)
	defer finish()
	select {
	case <-bounded.Done():
		if bounded.Err() != context.DeadlineExceeded {
			t.Fatal(bounded.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("explicit collection deadline did not fire")
	}
}

func TestCorruptCheckpointIsRejected(t *testing.T) {
	s, e := newStore(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer s.close()
	r := Receipt{URL: "https://sipp.example.go.id/", Status: 200}
	if e = s.save([]byte("original"), &r); e != nil {
		t.Fatal(e)
	}
	r.SHA = "wrong"
	if _, e = s.body(r); e == nil {
		t.Fatal("corrupt checkpoint accepted")
	}
	r.BodyPath = "../outside.gz"
	if _, e = s.body(r); e == nil {
		t.Fatal("outside path accepted")
	}
}
