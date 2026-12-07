package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"
)

// A saved summary alone is insufficient. Check the successful run's page set,
// all selected case checkpoints, and hashes of every required saved body before
// skipping even the homepage request. Original observation times are retained.
func (s *Store) completedCourt(c Court, cfg Config) (Summary, error) {
	var prior Summary
	fail := func() (Summary, error) { return prior, fmt.Errorf("court_checkpoint_not_complete") }
	b, err := os.ReadFile(filepath.Join(s.Dir, "latest_summary.json"))
	if err != nil || json.Unmarshal(b, &prior) != nil {
		return fail()
	}
	return s.validateCompletedSummary(prior, c, cfg)
}

func (s *Store) validateCompletedSummary(prior Summary, c Court, cfg Config) (Summary, error) {
	fail := func() (Summary, error) { return prior, fmt.Errorf("court_checkpoint_not_complete") }
	if cfg.Profile == "process" && !prior.ProcessComplete {
		return fail()
	}
	if prior.BoundaryProof != nil && !cfg.StopBeforeFrom {
		return fail() // Explicit exhaustive mode must not reuse an assumed tail.
	}
	if prior.Name != c.Name || prior.Endpoint != c.URL || prior.From != cfg.From || prior.To != cfg.To || prior.Profile != cfg.Profile || !prior.ScopeComplete || !prior.ListingComplete || prior.Limited || prior.Failed != 0 || prior.StartTotal == nil || prior.EndTotal == nil || *prior.StartTotal != *prior.EndTotal || prior.Complete+prior.Reused != prior.Listed {
		return fail()
	}
	var startControl, endControl ListingPage
	prefix := prior.CohortProof != nil || prior.BoundaryProof != nil
	if !prefix {
		if prior.PagesFetched != prior.Pages {
			return fail()
		}
	} else {
		if prior.PagesFetched < 1 || prior.Pages < prior.PagesFetched || prior.CohortProof != nil && prior.CohortProof.Mode == browserFilteredCensus && prior.PagesFetched != prior.Pages {
			return fail()
		}
		var err error
		if prior.BoundaryProof != nil {
			endControl, err = s.validateBoundaryProof(prior, c, cfg)
		} else {
			startControl, endControl, err = s.validateCohortProof(prior, c, cfg)
		}
		if err != nil {
			return fail()
		}
	}
	run := prior.Run
	if prior.ReusedRun != "" {
		run = prior.ReusedRun
	}
	f, err := os.Open(filepath.Join(s.Dir, "listing_pages.jsonl"))
	if err != nil {
		return fail()
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 65536), 50_000_000)
	pages := map[int]bool{}
	seen := map[string]bool{}
	seenRows := map[string]Listing{}
	pageRows := map[int][]Listing{}
	pageReceipts := map[int]Receipt{}
	selected := 0
	for scanner.Scan() {
		var p struct {
			Run     string    `json:"run_id"`
			Number  int       `json:"page"`
			Total   int       `json:"total"`
			Receipt Receipt   `json:"receipt"`
			Rows    []Listing `json:"rows"`
		}
		if json.Unmarshal(scanner.Bytes(), &p) != nil {
			return fail()
		}
		if p.Run != run {
			continue
		}
		pageLimit := prior.Pages
		if prefix {
			pageLimit = prior.PagesFetched
		}
		if pages[p.Number] || p.Number < 1 || p.Number > pageLimit || p.Total != *prior.StartTotal {
			return fail()
		}
		pages[p.Number] = true
		if _, err := s.body(p.Receipt); err != nil {
			return fail()
		}
		if prefix {
			body, err := s.cohortPage(p.Receipt, c)
			if err != nil || identity(body, c) != nil {
				return fail()
			}
			parsed, err := parseRegistry(body, c)
			if err != nil || parsed.Total != p.Total || len(parsed.Rows) != len(p.Rows) {
				return fail()
			}
			for i := range parsed.Rows {
				parsed.Rows[i].SourcePage = p.Number
				if !reflect.DeepEqual(parsed.Rows[i], p.Rows[i]) {
					return fail()
				}
			}
			pageRows[p.Number] = p.Rows
			pageReceipts[p.Number] = p.Receipt
		}
		for _, row := range p.Rows {
			if row.ID != hash([]byte(c.Name+"\x00"+row.Number)) {
				return fail()
			}
			if seen[row.ID] {
				old := seenRows[row.ID]
				// Only a separately verified distinct-case cohort census can
				// certify a registry prefix containing repeated identical rows.
				if prior.CohortProof == nil || prior.CohortProof.Mode != browserRegistryPrefixCensus ||
					row.Court != old.Court || row.Number != old.Number || row.Date != old.Date ||
					row.Classification != old.Classification || row.Status != old.Status || row.ProcessDays != old.ProcessDays ||
					len(row.Cells) < 2 || len(old.Cells) < 2 || !reflect.DeepEqual(row.Cells[1:], old.Cells[1:]) {
					return fail()
				}
				continue
			}
			seen[row.ID] = true
			seenRows[row.ID] = row
			if row.Date < cfg.From || row.Date > cfg.To {
				continue
			}
			selected++
			r, err := s.loadCase(row.ID)
			if err != nil || !recordReady(r, cfg.Profile) || r.Detail == nil || r.Listing.ID != row.ID || r.Listing.Date != row.Date || r.Detail.Number != row.Number {
				return fail()
			}
			scope := "not_requested"
			if cfg.Attachments {
				scope = "case-region .pdf/.zip links"
			}
			if r.Detail.AttachmentScope != scope || s.verify(r.Detail) != nil {
				return fail()
			}
		}
	}
	if scanner.Err() != nil || selected != prior.Listed {
		return fail()
	}
	if !prefix {
		if len(pages) != prior.Pages || len(seen) != *prior.StartTotal {
			return fail()
		}
		return prior, nil
	}
	if len(pages) != prior.PagesFetched || len(seen) != prior.RegistryListed || endControl.Total != *prior.StartTotal || !sameCohortRows(pageRows[1], endControl.Rows) {
		return fail()
	}
	size := len(pageRows[1])
	if size == 0 {
		size = 20
	}
	if prior.Pages != max(1, (*prior.StartTotal+size-1)/size) {
		return fail()
	}
	for number := 1; number <= prior.PagesFetched; number++ {
		if !pages[number] || len(pageRows[number]) != min(size, max(0, *prior.StartTotal-(number-1)*size)) {
			return fail()
		}
	}
	if prior.BoundaryProof != nil {
		proof := prior.BoundaryProof
		last := ""
		for number := 1; number <= prior.PagesFetched; number++ {
			var older string
			var err error
			last, older, err = descendingBoundary(pageRows[number], last, cfg.From)
			if err != nil || number < prior.PagesFetched && older != "" || number == prior.PagesFetched && older != proof.BoundaryDate {
				return fail()
			}
		}
		boundary := pageReceipts[prior.PagesFetched]
		if boundary.SHA != proof.BoundaryListing.SHA || boundary.URL != proof.BoundaryListing.URL {
			return fail()
		}
		return prior, nil
	}
	for _, row := range startControl.Rows {
		if !seen[row.ID] {
			return fail()
		}
	}
	if prior.CohortProof.Mode == browserFilteredCensus && (len(seen) != *prior.StartTotal || !sameCohortRows(pageRows[1], startControl.Rows)) {
		return fail()
	}
	return prior, nil
}

func reuseCompleteCourts(ctx context.Context, states []*State, cfg Config, runID string) {
	type checked struct {
		state   *State
		summary Summary
		err     error
	}
	jobs := make(chan *State, len(states))
	answers := make(chan checked, 8)
	for _, s := range states {
		jobs <- s
	}
	close(jobs)
	var workers sync.WaitGroup
	for i := 0; i < min(8, len(states)); i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for s := range jobs {
				if ctx.Err() != nil {
					return
				}
				prior, err := s.Store.completedCourt(s.Court, cfg)
				answers <- checked{s, prior, err}
			}
		}()
	}
	go func() { workers.Wait(); close(answers) }()
	done, skipped := 0, 0
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	progress := func() {
		fmt.Println(jsonString(map[string]any{"phase": "checking_saved_courts", "courts_checked": done, "selected_courts": len(states), "skipped_complete_courts": skipped, "http_requests": 0}))
	}
	progress()
	for {
		select {
		case r, ok := <-answers:
			if !ok {
				progress()
				return
			}
			done++
			if r.err != nil {
				continue
			}
			prior := r.summary
			prior.SkippedComplete = true
			if prior.ReusedRun == "" {
				prior.ReusedRun = prior.Run
			}
			prior.Run, prior.Directory = runID, r.state.Store.Dir
			prior.Reused += prior.Complete
			prior.Complete = 0
			r.state.Summary, r.state.finished = prior, true
			skipped++
		case <-ticker.C:
			progress()
		}
	}
}
