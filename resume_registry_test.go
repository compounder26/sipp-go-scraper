package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSkipCompleteCourtMakesZeroRequestsAndDetectsCorruption(t *testing.T) {
	f, server := fakeServer(t)
	dir := t.TempDir()
	profile := func(c *Config) { c.Profile = "survival"; c.Attachments = false; c.SkipCompleteCourts = true }
	r, _ := testRun(t, server, dir, "first", profile)
	if r["complete_selected_scope"] != true {
		t.Fatal(jsonString(r))
	}
	f.mu.Lock()
	before := jsonString(f.requestCounts)
	f.mu.Unlock()
	for _, run := range []string{"skip1", "skip2"} {
		r, _ = testRun(t, server, dir, run, profile)
		if r["skipped_complete_courts"] != 1 || r["reused_case_details"] != 3 || r["complete_selected_scope"] != true {
			t.Fatal(jsonString(r))
		}
		f.mu.Lock()
		after := jsonString(f.requestCounts)
		f.mu.Unlock()
		if before != after {
			t.Fatal("completed court was requested again")
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "courts", "*", "cases", "*.json"))
	if err := os.WriteFile(files[0], []byte(`{}`), 0644); err != nil {
		t.Fatal(err)
	}
	r, _ = testRun(t, server, dir, "repair", profile)
	if r["skipped_complete_courts"] != 0 || r["complete_case_details"] != 1 || r["reused_case_details"] != 2 || r["complete_selected_scope"] != true {
		t.Fatal(jsonString(r))
	}
}

// Filtered pagination on some real deployments drops the filter. A complete
// registry census must exclude older registrations from case jobs while keeping
// them in listing evidence and completeness checks.
func TestRegistryFallbackSelectsOnlyCohortAndResumes(t *testing.T) {
	f, _ := fakeServer(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || strings.HasPrefix(r.URL.Path, "/list_perkara/page/") {
			page := 1
			if strings.HasPrefix(r.URL.Path, "/list_perkara/page/") {
				page = 2
			}
			text := f.list(page)
			if page == 1 {
				text = strings.Replace(text, "02 Jan 2026", "02 Jan 2025", 1)
			}
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprintf(w, `<h1>PENGADILAN AGAMA TEST</h1>%s`, text)
			return
		}
		f.serve(w, r)
	}))
	defer server.Close()
	f.origin = server.URL
	dir := t.TempDir()
	settings := func(c *Config) {
		c.RegistryFallback = true
		c.SkipCompleteCourts = true
		c.Profile = "survival"
		c.Attachments = false
	}
	r, _ := testRun(t, server, dir, "registry", settings)
	if r["complete_selected_scope"] != true || r["complete_case_details"] != 2 || r["saved_listing_records"] != 2 || r["reported_filtered_case_total"] != 0 || r["reported_full_registry_total"] != 3 {
		t.Fatal(jsonString(r))
	}
	s := r["courts"].([]Summary)[0]
	if s.ControlVerified || s.RegistryListed != 3 || s.Scope != "full_registry_locally_selected_registration_range" {
		t.Fatal(s)
	}
	if f.requestCounts["/show_detil/1"] != 0 {
		t.Fatal("out-of-cohort detail collected")
	}
	r, _ = testRun(t, server, dir, "registry-resume", settings)
	if r["skipped_complete_courts"] != 1 {
		t.Fatal(jsonString(r))
	}
}

func Test429RetriesSameRequestAfterCooldown(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "90")
			w.WriteHeader(429)
			return
		}
		fmt.Fprint(w, "success")
	}))
	defer server.Close()
	cfg := testConfig(t.TempDir())
	e := newEngine(cfg)
	e.allowLocal = true
	defer e.transport.CloseIdleConnections()
	store, err := newStore(cfg.Output)
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	u, _ := url.Parse(server.URL)
	g := e.gate(u)
	// Observe and then elapse the production cooldown without a 90-second test.
	checked := make(chan bool, 1)
	go func() {
		for i := 0; i < 500; i++ {
			g.mu.Lock()
			if !g.cooldown.IsZero() {
				ok := time.Until(g.cooldown) > 85*time.Second
				g.cooldown = time.Now()
				g.mu.Unlock()
				checked <- ok
				return
			}
			g.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
		checked <- false
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	p, err := e.session(store).retryRaw(ctx, "GET", server.URL, nil, "case_detail", 0)
	if err != nil || p.Receipt.Status != 200 || calls.Load() != 2 || !<-checked {
		t.Fatalf("request not retried with cooldown: %v %d %d", err, p.Receipt.Status, calls.Load())
	}
}

func TestPublishedAjaxSearchAndTabsRequireBrowserHeaders(t *testing.T) {
	f, _ := fakeServer(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/search/form" || strings.HasPrefix(r.URL.Path, "/show_riwayat_perkara/") || strings.HasPrefix(r.URL.Path, "/show_putusan/") {
			if r.Header.Get("X-Requested-With") != "XMLHttpRequest" || !strings.HasPrefix(r.Referer(), f.origin) {
				w.WriteHeader(201)
				return
			}
		}
		f.serve(w, r)
	}))
	defer server.Close()
	f.origin = server.URL
	r, _ := testRun(t, server, t.TempDir(), "ajax", func(c *Config) { c.Profile = "survival"; c.Attachments = false })
	if r["complete_selected_scope"] != true || r["complete_case_details"] != 3 {
		t.Fatal(jsonString(r))
	}
}

func TestGiriMenangRedirectRepairStaysInPublishedMount(t *testing.T) {
	base := "https://pa-girimenang.go.id"
	if got := publishedMountRedirect(base+"/sipp/show_detil/token", base+"/detil_perkara", "case_detail"); got != base+"/sipp/detil_perkara" {
		t.Fatal(got)
	}
	if got := publishedMountRedirect(base+"/sipp/index.php/riwayat_perkara", base+"/riwayat_perkara", "show_riwayat_perkara"); got != base+"/sipp/riwayat_perkara" {
		t.Fatal(got)
	}
	for _, dest := range []string{base + "/login", "https://other.go.id/detil_perkara", "http://pa-girimenang.go.id/detil_perkara", base + "/private/record"} {
		if got := publishedMountRedirect(base+"/sipp/show_detil/token", dest, "case_detail"); got != dest {
			t.Fatal(got)
		}
	}
}
