package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestDescendingRegistrationBoundary(t *testing.T) {
	rows := []Listing{{Date: "2026-01-02"}, {Date: "2026-01-01"}, {Date: "2025-12-31"}}
	last, older, err := descendingBoundary(rows, "2026-01-02", "2026-01-01")
	if err != nil || last != "2025-12-31" || older != "2025-12-31" {
		t.Fatal(last, older, err)
	}
	if _, _, err := descendingBoundary(rows, "2026-01-01", "2026-01-01"); err == nil {
		t.Fatal("page transition reversal accepted")
	}
	if _, _, err := descendingBoundary([]Listing{{Date: "2025-12-31"}, {Date: "2026-01-01"}}, "", "2026-01-01"); err == nil {
		t.Fatal("mixed boundary page reversal accepted")
	}
}

func TestRegistryBoundaryArchiveValidation(t *testing.T) {
	f := makeCohortArchive(t, browserRegistryPrefixCensus)
	bytes, err := os.ReadFile(filepath.Join(f.store.Dir, "listing_pages.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Receipt Receipt `json:"receipt"`
	}
	if err := json.Unmarshal([]byte(strings.Split(string(bytes), "\n")[0]), &page); err != nil {
		t.Fatal(err)
	}
	f.summary.BoundaryProof = &RegistryBoundaryProof{Version: 1, From: f.cfg.From, BoundaryPage: 1, BoundaryDate: "2025-01-02", BoundaryListing: page.Receipt, EndListing: f.summary.CohortProof.EndListing}
	f.summary.CohortProof = nil
	f.cfg.StopBeforeFrom = true
	f.summary.Scope = registryBoundaryScope
	f.summary.RegistryPagesSkipped = 2
	if _, err := f.store.validateCompletedSummary(f.summary, f.court, f.cfg); err != nil {
		t.Fatal("valid boundary rejected", err)
	}
	exhaustive := f.cfg
	exhaustive.StopBeforeFrom = false
	if _, err := f.store.validateCompletedSummary(f.summary, f.court, exhaustive); err == nil {
		t.Fatal("exhaustive mode reused an assumed historical tail")
	}
	for name, damage := range map[string]func(*Summary){
		"missing boundary":     func(s *Summary) { s.BoundaryProof = nil },
		"wrong scope":          func(s *Summary) { s.BoundaryProof.From = "2025-01-01" },
		"inclusive lower date": func(s *Summary) { s.BoundaryProof.BoundaryDate = "2026-01-01" },
		"missing prefix page":  func(s *Summary) { s.PagesFetched = 2; s.BoundaryProof.BoundaryPage = 2 },
		"corrupt boundary":     func(s *Summary) { s.BoundaryProof.BoundaryListing.SHA = strings.Repeat("0", 64) },
		"corrupt ending":       func(s *Summary) { s.BoundaryProof.EndListing.SHA = strings.Repeat("0", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			s := cloneCohortSummary(t, f.summary)
			damage(&s)
			if _, err := f.store.validateCompletedSummary(s, f.court, f.cfg); err == nil {
				t.Fatal("damaged boundary accepted")
			}
		})
	}
}

func TestHTTPRegistryDateStopAndOfflineResume(t *testing.T) {
	f, _ := fakeServer(t)
	var mu sync.Mutex
	var requested []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || strings.HasPrefix(r.URL.Path, "/list_perkara/page/") {
			page := 1
			if r.URL.Path != "/" {
				page, _ = strconv.Atoi(strings.Split(r.URL.Path, "/")[3])
			}
			mu.Lock()
			requested = append(requested, page)
			mu.Unlock()
			fmt.Fprint(w, `<h1>PENGADILAN AGAMA TEST</h1><script>var totalPage=103;function next(pageNumber){window.open('`+f.origin+`/list_perkara/page/'+pageNumber+'/token/key/col/2');}</script><table>`)
			for _, id := range []int{page*2 - 1, page * 2} {
				date := "31 Dec 2025"
				if id == 1 {
					date = "02 Jan 2026"
				}
				if id == 2 {
					date = "01 Jan 2026"
				}
				fmt.Fprintf(w, `<tr><td>%d</td><td>%d/Pdt.G/2026/PA.Test</td><td>%s</td><td>Cerai</td><td>Disamarkan</td><td>Persidangan</td><td>1 Hari</td><td><a href="%s/show_detil/%d">detil</a></td></tr>`, id, id, date, f.origin, id)
			}
			fmt.Fprint(w, `</table>`)
			return
		}
		f.serve(w, r)
	}))
	defer server.Close()
	f.origin = server.URL
	settings := func(c *Config) {
		c.RegistryOnly = true
		c.StopBeforeFrom = true
		c.Profile = "survival"
		c.Attachments = false
		c.SkipCompleteCourts = true
	}
	dir := t.TempDir()
	r, _ := testRun(t, server, dir, "boundary", settings)
	s := r["courts"].([]Summary)[0]
	if !s.ScopeComplete || s.Listed != 2 || s.PagesFetched != 2 || s.RegistryPagesSkipped != 50 || s.BoundaryProof == nil {
		t.Fatal(jsonString(r))
	}
	mu.Lock()
	before := len(requested)
	for _, page := range requested {
		if page > 2 {
			t.Fatalf("historical tail requested: %d", page)
		}
	}
	mu.Unlock()
	r, _ = testRun(t, server, dir, "boundary-resume", settings)
	mu.Lock()
	after := len(requested)
	mu.Unlock()
	if r["skipped_complete_courts"] != 1 || after != before {
		t.Fatal("complete prefix not reused", jsonString(r))
	}
}
