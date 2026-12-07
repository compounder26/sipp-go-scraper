package main

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type Discovery struct {
	Registry    bool
	Session     *Session
	Home        Page
	First       ListingPage
	Last        *ListingPage
	Pages, Size int
	Control     Receipt
}

func (s *Session) resolveCase(ctx context.Context, c Court, row Listing) (string, *Receipt, error) {
	home, err := s.fetch(ctx, "GET", c.URL, nil, "case_session_home")
	if err != nil {
		return "", nil, err
	}
	if err = identity(home, c); err != nil {
		return "", nil, err
	}
	var lp ListingPage
	if row.Registry {
		lp, err = parseRegistry(home, c)
	} else {
		lp, err = s.filtered(ctx, home, c, s.engine.cfg.From, s.engine.cfg.To, "case_session_filtered_listing")
	}
	if err != nil {
		return "", nil, err
	}
	if row.SourcePage > 1 {
		if lp.Prefix == "" {
			return "", nil, fmt.Errorf("case_session_pagination_not_observed")
		}
		p, err := s.fetch(ctx, "GET", fmt.Sprintf("%s%d%s", lp.Prefix, row.SourcePage, lp.Suffix), nil, "case_session_listing_page")
		if err != nil {
			return "", nil, err
		}
		if row.Registry {
			lp, err = parseRegistry(p, c)
		} else {
			lp, err = parseListing(p, c, s.engine.cfg.From, s.engine.cfg.To)
		}
		if err != nil {
			return "", nil, err
		}
	}
	for _, candidate := range lp.Rows {
		if candidate.ID == row.ID && candidate.Number == row.Number && candidate.Date == row.Date {
			return candidate.URL, &lp.Page.Receipt, nil
		}
	}
	return "", nil, fmt.Errorf("exact_case_not_found_in_own_session")
}

func (s *Session) filtered(ctx context.Context, home Page, c Court, from, to, purpose string) (ListingPage, error) {
	m := searchRE.FindSubmatch(home.Body)
	if m == nil {
		return ListingPage{}, fmt.Errorf("registration_filter_not_observed")
	}
	form, e := s.fetch(ctx, "GET", absolute(home.URL, string(m[1])), nil, "advanced_search_form")
	if e != nil {
		return ListingPage{}, e
	}
	action, data, e := filterForm(form, from, to)
	if e != nil {
		return ListingPage{}, e
	}
	p, e := s.fetch(ctx, "POST", action, data, purpose)
	if e != nil {
		return ListingPage{}, e
	}
	return parseListing(p, c, from, to)
}
func discoverFiltered(ctx context.Context, e *Engine, c Court, store *Store) (*Discovery, error) {
	s := e.session(store)
	if c.RouteBase != "" && c.RouteBase != c.URL {
		return nil, fmt.Errorf("invalid_recovery_route_base")
	}
	s.routeBase = c.RouteBase
	home, err := s.fetch(ctx, "GET", c.URL, nil, "sipp_homepage")
	if err != nil {
		return nil, err
	}
	if err = identity(home, c); err != nil {
		return nil, err
	}
	// A narrow, impossible future registration interval is a semantic control.
	// An ignored filter must fail before any case tasks are enqueued.
	control, err := s.filtered(ctx, home, c, "2100-01-01", "2100-01-02", "filter_empty_control")
	if err != nil {
		return nil, fmt.Errorf("filter_control:%w", err)
	}
	if control.Total != 0 || len(control.Rows) != 0 {
		return nil, fmt.Errorf("registration_filter_empty_control_failed")
	}
	first, err := s.filtered(ctx, home, c, e.cfg.From, e.cfg.To, "registration_filtered_listing")
	if err != nil {
		return nil, err
	}
	first.Number = 1
	size := len(first.Rows)
	if size == 0 {
		size = 20
	}
	pages := max(1, (first.Total+size-1)/size)
	d := &Discovery{Session: s, Home: home, First: first, Pages: pages, Size: size, Control: control.Page.Receipt}
	if first.Total < len(first.Rows) {
		return nil, fmt.Errorf("listing_total_smaller_than_first_page")
	}
	if pages > 1 {
		if first.Prefix == "" {
			return nil, fmt.Errorf("filtered_pagination_route_not_observed")
		}
		p, err := s.fetch(ctx, "GET", fmt.Sprintf("%s%d%s", first.Prefix, pages, first.Suffix), nil, "filter_boundary_last_page")
		if err != nil {
			return nil, err
		}
		tail, err := parseListing(p, c, e.cfg.From, e.cfg.To)
		if err != nil {
			return nil, fmt.Errorf("filter_boundary:%w", err)
		}
		if tail.Total != first.Total || len(tail.Rows) != first.Total-(pages-1)*size {
			return nil, fmt.Errorf("filter_boundary_count_or_page_size_mismatch")
		}
		ids := map[string]bool{}
		for _, r := range first.Rows {
			ids[r.ID] = true
		}
		for _, r := range tail.Rows {
			if ids[r.ID] {
				return nil, fmt.Errorf("filter_boundary_repeated_first_page")
			}
		}
		tail.Number = pages
		d.Last = &tail
	}
	return d, nil
}

func collectCase(ctx context.Context, e *Engine, store *Store, court Court, row Listing, run string) (record CaseRecord, reused bool, err error) {
	for attempt := 0; attempt < 2; attempt++ {
		record, reused, err = collectCaseAttempt(ctx, e, store, court, row, run)
		if err == nil || ctx.Err() != nil {
			return
		}
		if record.Detail == nil {
			return
		}
		// A server session can expire between the main page and a generic tab
		// redirect. Reopen the exact observed case once in a fresh private jar;
		// never accept a missing or mismatched tab as a completed case.
		if err.Error() != "http_404" && !strings.HasPrefix(err.Error(), "case_tab_number_mismatch:") {
			return
		}
	}
	return
}

func collectCaseAttempt(ctx context.Context, e *Engine, store *Store, court Court, row Listing, run string) (record CaseRecord, reused bool, err error) {
	record = CaseRecord{Listing: row, Run: run}
	prior, loadErr := store.loadCase(row.ID)
	scope := "not_requested"
	if e.cfg.Attachments {
		scope = "case-region .pdf/.zip links"
	}
	if loadErr == nil && recordReady(prior, e.cfg.Profile) && prior.Detail != nil && prior.Detail.Number == row.Number && prior.Detail.AttachmentScope == scope && !e.cfg.Refresh {
		if er := store.verify(prior.Detail); er == nil {
			prior.Listing = row
			prior.Run = run
			return prior, true, store.putCase(prior)
		}
	}
	// Never copy a cookie jar between cases. Redirect targets are generic and
	// may read server-side case context. Sequential tabs stay in this one jar.
	s := e.session(store)
	s.routeBase = court.RouteBase
	s.caseID = row.ID
	defer func() {
		if err != nil {
			if record.Detail == nil && loadErr == nil && prior.Detail != nil {
				// Keep earlier partial tabs when a later attempt fails before its
				// main page. Only matching URLs with verified hashes are reused.
				preserved := *prior.Detail
				preserved.SurvivalComplete = false
				record.Detail = &preserved
			}
			record.Error = err.Error()
			if er := store.putCase(record); er != nil {
				err = fmt.Errorf("case_checkpoint_write_failed:%w", er)
				if e.cancel != nil {
					e.cancel()
				}
			}
		}
	}()
	p, err := s.fetch(ctx, "GET", row.URL, nil, "case_detail")
	var fragments []Fragment
	var visible int
	if err == nil {
		fragments, visible, err = caseFragments(p, row.Number)
	}
	var resolution *Receipt
	if err != nil && (err.Error() == "case_detail_number_mismatch_or_unresolved" || err.Error() == "http_404") {
		// Some SIPP variants bind opaque listing tokens to a session. Resolve
		// the exact public case again in this independent cookie jar instead
		// of borrowing the listing jar or accepting a mismatched response.
		var freshURL string
		freshURL, resolution, err = s.resolveCase(ctx, court, row)
		if err == nil {
			p, err = s.fetch(ctx, "GET", freshURL, nil, "case_detail_rebound")
			if err == nil {
				fragments, visible, err = caseFragments(p, row.Number)
			}
		}
	}
	if err != nil {
		return record, false, err
	}
	parseStart := time.Now()
	detail := &Detail{ID: row.ID, Number: row.Number, Retrieved: utc(), Receipt: p.Receipt, Tables: parseTables(p.Doc), Fragments: []Fragment{}, Attachments: []Receipt{}, Visible: visible, AttachmentScope: scope}
	detail.TokenResolution = resolution
	detail.Profile = profilePolicy(e.cfg.Profile)
	record.Detail = detail
	e.metrics.ParseUS.Add(time.Since(parseStart).Microseconds())
	links := map[string]bool{}
	if e.cfg.Attachments {
		for _, u := range attachmentLinks(p, true) {
			links[u] = true
		}
	}
	// Fetch core tabs first, then decide whether procedural evidence is needed.
	available := fragments
	if reducedProfile(e.cfg.Profile) {
		fragments = nil
		history := false
		for _, f := range available {
			if profileCoreTab(e.cfg.Profile, f.Kind) {
				fragments = append(fragments, f)
			}
			if f.Kind == "show_riwayat_perkara" {
				history = true
			}
		}
		if !history {
			return record, false, fmt.Errorf("survival_history_tab_not_observed")
		}
	}
	coreCount := len(fragments)
	for _, f := range fragments {
		detail.RequiredURLs = append(detail.RequiredURLs, f.URL)
	}
	for fi := 0; fi < len(fragments); fi++ {
		f := fragments[fi]
		var tab Page
		cached := false
		if loadErr == nil && prior.Detail != nil && !e.cfg.Refresh {
			for _, old := range prior.Detail.Fragments {
				if old.Kind == f.Kind && old.URL == f.URL {
					if body, er := store.body(old.Receipt); er == nil {
						tab = Page{URL: old.Receipt.URL, Body: body, Receipt: old.Receipt}
						f.Receipt = old.Receipt
						f.Tables = old.Tables
						cached = true
						e.metrics.CachedTabs.Add(1)
					}
					break
				}
			}
		}
		if !cached {
			tab, err = s.fetch(ctx, "GET", f.URL, nil, f.Kind)
			if err != nil {
				return record, false, err
			}
			allowEmpty := e.cfg.Profile == "process" && f.Kind == "show_biaya_perkara"
			if len(strings.TrimSpace(string(tab.Body))) == 0 && !allowEmpty {
				return record, false, fmt.Errorf("empty_case_tab_response:%s", f.Kind)
			}
			if tab.Doc == nil && allowEmpty {
				tab.Doc, err = parseDocument(tab.Body, tab.Receipt.ContentType)
				if err != nil {
					return record, false, err
				}
			}
			if tab.Doc == nil {
				return record, false, fmt.Errorf("case_tab_not_html:%s", f.Kind)
			}
			start := time.Now()
			f.Receipt = tab.Receipt
			f.Tables = parseTables(tab.Doc)
			if allowEmpty {
				f.ContentState, err = processCostContentState(tab)
				if err != nil {
					return record, false, err
				}
			}
			e.metrics.ParseUS.Add(time.Since(start).Microseconds())
		}
		// Some fragments repeat a case number. If present it must match the
		// requested case; absence is recorded implicitly and is not invented proof.
		for _, table := range f.Tables {
			for _, r := range table {
				if len(r.Cells) > 1 && strings.TrimSpace(strings.TrimSuffix(strings.ToLower(r.Cells[0]), ":")) == "nomor perkara" && r.Cells[len(r.Cells)-1] != row.Number {
					return record, false, fmt.Errorf("case_tab_number_mismatch:%s", f.Kind)
				}
			}
		}
		detail.Fragments = append(detail.Fragments, f)
		if reducedProfile(e.cfg.Profile) && fi+1 == coreCount {
			detail.FallbackReason = terminationFallback(row, detail)
			for _, extra := range available {
				if profileCoreTab(e.cfg.Profile, extra.Kind) {
					continue
				}
				if detail.FallbackReason != "" && fallbackTab(extra.Kind) {
					fragments = append(fragments, extra)
					detail.RequiredURLs = append(detail.RequiredURLs, extra.URL)
				} else {
					detail.SkippedKinds = append(detail.SkippedKinds, extra.Kind)
				}
			}
		}
		if err = store.putCase(record); err != nil {
			if e.cancel != nil {
				e.cancel()
			}
			return record, false, err
		}
		if e.cfg.Attachments {
			if cached {
				tab.Doc, err = parseDocument(tab.Body, tab.Receipt.ContentType)
				if err != nil {
					return record, false, err
				}
			}
			for _, u := range attachmentLinks(tab, false) {
				links[u] = true
			}
		}
	}
	ordered := make([]string, 0, len(links))
	for u := range links {
		ordered = append(ordered, u)
	}
	sort.Strings(ordered)
	for _, u := range ordered {
		a, er := s.fetch(ctx, "GET", u, nil, "published_attachment")
		if er != nil {
			return record, false, er
		}
		if a.Doc != nil || strings.Contains(strings.ToLower(a.Receipt.ContentType), "html") {
			return record, false, fmt.Errorf("published_attachment_returned_html")
		}
		detail.Attachments = append(detail.Attachments, a.Receipt)
	}
	record.ScopeComplete = true
	detail.SurvivalComplete = e.cfg.Profile == "survival"
	detail.ProcessComplete = e.cfg.Profile == "process"
	record.Complete = !reducedProfile(e.cfg.Profile)
	record.Error = ""
	err = store.putCase(record)
	if err != nil && e.cancel != nil {
		e.cancel()
	}
	return record, false, err
}

type Summary struct {
	BoundaryProof        *RegistryBoundaryProof `json:"registry_boundary_proof,omitempty"`
	TrafficDeferred      int                    `json:"traffic_deferred_cases,omitempty"`
	DeferredComplete     bool                   `json:"deferred_scope_complete,omitempty"`
	RecoveryPolicy       string                 `json:"recovery_policy,omitempty"`
	CohortProof          *BrowserCohortProof    `json:"browser_cohort_proof,omitempty"`
	SkippedComplete      bool                   `json:"skipped_complete_court,omitempty"`
	ReusedRun            string                 `json:"reused_completed_run_id,omitempty"`
	RegistryListed       int                    `json:"unique_registry_records,omitempty"`
	RegistryPagesSkipped int                    `json:"registry_pages_skipped,omitempty"`
	DetailProbeVerified  bool                   `json:"detail_probe_verified"`
	DetailProbeFailures  int                    `json:"detail_probe_failures"`
	PeakActiveCases      int                    `json:"peak_active_case_jobs"`
	Profile              string                 `json:"collection_profile"`
	ScopeComplete        bool                   `json:"requested_scope_complete"`
	SurvivalComplete     bool                   `json:"court_survival_fields_complete"`
	ProcessComplete      bool                   `json:"court_process_fields_complete,omitempty"`
	Name                 string                 `json:"court_name"`
	Branch               string                 `json:"branch"`
	Type                 string                 `json:"court_type"`
	Endpoint             string                 `json:"endpoint"`
	Directory            string                 `json:"archive_directory"`
	Run                  string                 `json:"run_id"`
	Status               string                 `json:"status"`
	Error                string                 `json:"error,omitempty"`
	From                 string                 `json:"registration_from"`
	To                   string                 `json:"registration_to"`
	StartTotal           *int                   `json:"start_total"`
	EndTotal             *int                   `json:"end_total,omitempty"`
	Pages                int                    `json:"expected_pages"`
	PagesFetched         int                    `json:"pages_fetched"`
	Listed               int                    `json:"unique_listing_records"`
	Complete             int                    `json:"details_downloaded_this_run"`
	Reused               int                    `json:"details_reused"`
	Failed               int                    `json:"failed_case_jobs"`
	Requested            int                    `json:"case_jobs_selected"`
	ListingComplete      bool                   `json:"listing_complete"`
	TabsComplete         bool                   `json:"case_tabs_complete"`
	ControlVerified      bool                   `json:"empty_filter_control_passed"`
	BoundaryVerified     bool                   `json:"last_page_filter_check_passed"`
	Limited              bool                   `json:"bounded_case_limit_reached"`
	Scope                string                 `json:"listing_scope"`
	Warnings             []string               `json:"warnings"`
	Started              string                 `json:"started_utc"`
	Ended                string                 `json:"ended_utc,omitempty"`
}
type State struct {
	lastRegistryDate string
	dateStopDisabled bool
	caseLimit        int
	Court            Court
	Store            *Store
	Summary          Summary
	Discovery        *Discovery
	seen             map[string]bool
	pending          []Listing
	accepted         int
	nextPage         int
	listedAll        bool
	busyListing      bool
	active           int
	discovered       bool
	finished         bool
}
type Job struct {
	State *State
	Kind  string
	Row   Listing
	Page  int
	URL   string
}
type Result struct {
	Job       Job
	Discovery *Discovery
	Page      ListingPage
	Record    CaseRecord
	Reused    bool
	Err       error
}

func (s *State) addPage(p ListingPage, cfg Config, run string) error {
	if p.Total != *s.Summary.StartTotal {
		return fmt.Errorf("filtered_listing_count_changed_or_filter_lost")
	}
	expected := min(s.Discovery.Size, max(0, p.Total-(p.Number-1)*s.Discovery.Size))
	if len(p.Rows) != expected {
		return fmt.Errorf("listing_page_size_mismatch:%d", p.Number)
	}
	for i := range p.Rows {
		p.Rows[i].SourcePage = p.Number
	}
	for _, r := range p.Rows {
		if s.seen[r.ID] {
			return fmt.Errorf("duplicate_case_across_pages:%d", p.Number)
		}
	}
	if err := s.Store.page(p, run); err != nil {
		return err
	}
	if cfg.StopBeforeFrom && s.Discovery.Registry && !s.dateStopDisabled {
		last, older, err := descendingBoundary(p.Rows, s.lastRegistryDate, cfg.From)
		if err != nil {
			s.dateStopDisabled = true
			s.Summary.Warnings = append(s.Summary.Warnings, err.Error()+"; exhaustive registry traversal retained")
		} else {
			s.lastRegistryDate = last
			if older != "" {
				s.listedAll = true
				s.Summary.Scope = registryBoundaryScope
				s.Summary.BoundaryProof = &RegistryBoundaryProof{Version: 1, From: cfg.From, BoundaryPage: p.Number, BoundaryDate: older, BoundaryListing: p.Page.Receipt}
				s.Summary.RegistryPagesSkipped = s.Discovery.Pages - p.Number
			}
		}
	}
	for _, r := range p.Rows {
		s.seen[r.ID] = true
		if r.Date < cfg.From || r.Date > cfg.To {
			continue
		}
		s.Summary.Listed++
		if !cfg.ListingOnly && (cfg.MaxCases == 0 || s.accepted < cfg.MaxCases) {
			s.pending = append(s.pending, r)
			s.accepted++
		}
	}
	if s.Discovery.Registry {
		s.Summary.RegistryListed = len(s.seen)
	}
	s.Summary.PagesFetched++
	s.Summary.Requested = s.accepted
	return nil
}
func (s *State) persist() error {
	return atomicJSON(filepath.Join(s.Store.Dir, "latest_summary.json"), s.Summary)
}
func (s *State) nextJob(cfg Config) *Job {
	if s.finished {
		return nil
	}
	if !s.discovered {
		if s.busyListing {
			return nil
		}
		s.busyListing = true
		return &Job{State: s, Kind: "discover"}
	}
	if cfg.MaxCases > 0 && s.accepted >= cfg.MaxCases && !cfg.ListingOnly {
		s.Summary.Limited = s.Summary.Listed < *s.Summary.StartTotal
		s.listedAll = true
	}
	if !s.listedAll && !s.busyListing && len(s.pending) < max(40, 2*s.caseLimit) {
		if s.nextPage < s.Discovery.Pages {
			s.busyListing = true
			j := &Job{State: s, Kind: "page", Page: s.nextPage, URL: fmt.Sprintf("%s%d%s", s.Discovery.First.Prefix, s.nextPage, s.Discovery.First.Suffix)}
			s.nextPage++
			return j
		}
		s.listedAll = true
	}
	if len(s.pending) > 0 && s.active < s.effectiveCaseLimit(cfg) {
		r := s.pending[0]
		s.pending = s.pending[1:]
		s.active++
		s.Summary.PeakActiveCases = max(s.Summary.PeakActiveCases, s.active)
		return &Job{State: s, Kind: "case", Row: r}
	}
	if s.listedAll && !s.busyListing && s.active == 0 && len(s.pending) == 0 {
		s.busyListing = true
		return &Job{State: s, Kind: "finish"}
	}
	return nil
}

func (s *State) effectiveCaseLimit(cfg Config) int {
	if !s.Summary.DetailProbeVerified {
		return 1
	}
	return max(1, cfg.CasesPerCourt, s.caseLimit)
}

// Successful collection includes verification of reused checkpoint bodies.
// Until that proof exists, probe a few cases sequentially instead of fanning
// out across a portal whose detail routes may be systematically unusable.
func (s *State) observeDetailProbe(ctx context.Context, r Result) {
	if r.Err == nil {
		if r.Reused || r.Record.ScopeComplete {
			s.Summary.DetailProbeVerified = true
		}
		return
	}
	if ctx.Err() != nil || r.Err == context.Canceled || r.Err == context.DeadlineExceeded {
		return
	}
	msg := r.Err.Error()
	denied := strings.Contains(msg, "http_401") || strings.Contains(msg, "http_403") || strings.Contains(msg, "origin_blocked:") || strings.Contains(msg, "robots_disallow")
	if s.Summary.DetailProbeVerified && !denied {
		return
	}
	if !s.Summary.DetailProbeVerified {
		s.Summary.DetailProbeFailures++
	}
	if !denied && s.Summary.DetailProbeFailures < 3 {
		return
	}
	s.finished = true
	s.pending = nil
	s.Summary.Status = "stopped_with_gap"
	s.Summary.Error = "detail_probe_failed:" + msg
	if denied {
		s.Summary.Error = "detail_access_denied:" + msg
	}
	s.Summary.Ended = utc()
}

// readyJob mirrors nextJob without changing pagination or dispatch state.
// Candidate comparison must not reserve jobs that are never selected.
func (s *State) readyJob(cfg Config) bool {
	if s.finished {
		return false
	}
	if !s.discovered {
		return !s.busyListing
	}
	listedAll := s.listedAll || (cfg.MaxCases > 0 && s.accepted >= cfg.MaxCases && !cfg.ListingOnly)
	if !listedAll && !s.busyListing && len(s.pending) < max(40, 2*s.caseLimit) && s.nextPage < s.Discovery.Pages {
		return true
	}
	if len(s.pending) > 0 && s.active < s.effectiveCaseLimit(cfg) {
		return true
	}
	return (listedAll || s.nextPage >= s.Discovery.Pages) && !s.busyListing && s.active == 0 && len(s.pending) == 0
}

// Select each vacancy by occupancy relative to its allocation. This also works
// when completions free only one worker at a time, unlike allocation-sized bursts.
func selectReadyCourt(states []*State, cfg Config, cursor *int) *State {
	best, bestOccupied, bestTarget := -1, 0, 1
	bestControl := false
	for offset := 0; offset < len(states); offset++ {
		index := (*cursor + offset) % len(states)
		s := states[index]
		if !s.readyJob(cfg) {
			continue
		}
		if !cfg.AutoBalance {
			best = index
			break
		}
		occupied := s.active
		if s.busyListing {
			occupied++
		}
		target := s.effectiveCaseLimit(cfg)
		listedAll := s.listedAll || (cfg.MaxCases > 0 && s.accepted >= cfg.MaxCases && !cfg.ListingOnly)
		probe := !s.Summary.DetailProbeVerified && s.active == 0 && len(s.pending) > 0
		control := !s.discovered || probe || len(s.pending) == 0 || (!listedAll && !s.busyListing && len(s.pending) < max(40, 2*s.caseLimit) && s.nextPage < s.Discovery.Pages)
		// Discovery, bounded detail probes, and listing/finish work must progress
		// even when a verified court has a lower prospective case occupancy.
		if best < 0 || (control && !bestControl) || (!control && !bestControl && (occupied+1)*bestTarget < bestOccupied*target) {
			best, bestOccupied, bestTarget = index, occupied+1, target
			bestControl = control
		}
	}
	if best < 0 {
		return nil
	}
	*cursor = (best + 1) % len(states)
	return states[best]
}
func execute(ctx context.Context, e *Engine, j Job, run string) Result {
	r := Result{Job: j}
	switch j.Kind {
	case "discover":
		r.Discovery, r.Err = discover(ctx, e, j.State.Court, j.State.Store)
	case "case":
		r.Record, r.Reused, r.Err = collectCase(ctx, e, j.State.Store, j.State.Court, j.Row, run)
	case "page":
		var p Page
		p, r.Err = j.State.Discovery.Session.fetch(ctx, "GET", j.URL, nil, fmt.Sprintf("listing_page_%d", j.Page))
		if r.Err == nil {
			if j.State.Discovery.Registry {
				r.Page, r.Err = parseRegistry(p, j.State.Court)
			} else {
				r.Page, r.Err = parseListing(p, j.State.Court, e.cfg.From, e.cfg.To)
			}
			r.Page.Number = j.Page
		}
	case "finish":
		if j.State.Discovery.Registry {
			var p Page
			p, r.Err = j.State.Discovery.Session.fetch(ctx, "GET", j.State.Court.URL, nil, "ending_registry_count")
			if r.Err == nil {
				r.Err = identity(p, j.State.Court)
			}
			if r.Err == nil {
				r.Page, r.Err = parseRegistry(p, j.State.Court)
			}
		} else {
			r.Page, r.Err = j.State.Discovery.Session.filtered(ctx, j.State.Discovery.Home, j.State.Court, e.cfg.From, e.cfg.To, "ending_filtered_count")
		}
	}
	return r
}
func run(ctx context.Context, e *Engine, courts []Court, output, runID string) (map[string]any, error) {
	started := time.Now()
	states := make([]*State, 0, len(courts))
	for _, c := range courts {
		slug := strings.ToLower(strings.TrimSpace(nonword.ReplaceAllString(strings.ToUpper(c.Name), "_")))
		if len(slug) > 90 {
			slug = slug[:90]
		}
		dir := filepath.Join(output, "courts", slug+"_"+hash([]byte(c.Name))[:10])
		store, err := newStore(dir)
		if err != nil {
			return nil, err
		}
		s := &State{Court: c, Store: store, seen: map[string]bool{}, Summary: Summary{Name: c.Name, Branch: c.Branch, Type: c.Type, Endpoint: c.URL, Directory: dir, Run: runID, Status: "queued", From: e.cfg.From, To: e.cfg.To, Scope: "registration_date_range", Warnings: []string{}, Started: utc()}}
		states = append(states, s)
		s.Summary.Profile = e.cfg.Profile

	}
	defer func() {
		for _, s := range states {
			s.Store.close()
		}
	}()
	if e.cfg.SkipCompleteCourts && !e.cfg.Refresh {
		reuseCompleteCourts(ctx, states, e.cfg, runID)
	}
	results := make(chan Result, e.cfg.Workers)
	active, cursor := 0, 0
	lastProgress := time.Time{}
	var fatal error
	progress := func(phase string) map[string]any {
		counts := map[string]int{}
		listed, complete, reused, failed, known, total, skipped, registryTotal := 0, 0, 0, 0, 0, 0, 0, 0
		summaries := make([]Summary, 0, len(states))
		for _, s := range states {
			counts[s.Summary.Status]++
			listed += s.Summary.Listed
			complete += s.Summary.Complete
			reused += s.Summary.Reused
			failed += s.Summary.Failed
			if s.Summary.SkippedComplete {
				skipped++
			}
			if s.Summary.StartTotal != nil {
				known++
				if s.Summary.Scope == "full_registry_locally_selected_registration_range" || s.Summary.Scope == registryBoundaryScope {
					registryTotal += *s.Summary.StartTotal
				} else {
					total += *s.Summary.StartTotal
				}
			}
			summaries = append(summaries, s.Summary)
		}
		elapsed := max(0.000001, time.Since(started).Seconds())
		return map[string]any{"run_id": runID, "observed_utc": utc(), "phase": phase, "collection_profile": e.cfg.Profile, "auto_balance": e.cfg.AutoBalance, "effective_per_host_http_limit": e.hostConcurrency.Load(), "completion_basis": "requested profile, not necessarily all visible tabs", "elapsed_seconds": elapsed, "selected_courts": len(states), "statuses": counts, "saved_listing_records": listed, "complete_case_details": complete, "reused_case_details": reused, "failed_case_jobs": failed, "court_counts_discovered": known, "reported_filtered_case_total": total, "reported_full_registry_total": registryTotal, "skipped_complete_courts": skipped, "complete_cases_per_hour": float64(complete) * 3600 / elapsed, "active_jobs": active, "metrics": e.metrics.snapshot(), "courts": summaries, "national_coverage_certified": false}
	}
	for {
		if ctx.Err() == nil {
			rebalance(states, e)
			for active < e.cfg.Workers {
				s := selectReadyCourt(states, e.cfg, &cursor)
				if s == nil {
					break
				}
				j := s.nextJob(e.cfg)
				active++
				s.Summary.Status = "running"
				go func(job Job) { results <- execute(ctx, e, job, runID) }(*j)
			}
		}
		if active == 0 {
			break
		}
		if time.Since(lastProgress) > 10*time.Second {
			p := progress("collecting")
			if err := atomicJSON(filepath.Join(output, "progress_snapshot.json"), p); err != nil {
				fatal = err
				e.cancel()
			}
			delete(p, "courts")
			fmt.Println(jsonString(p))
			lastProgress = time.Now()
		}
		var r Result
		select {
		case r = <-results:
		case <-time.After(250 * time.Millisecond):
			continue
		}
		active--
		s := r.Job.State
		if r.Job.Kind == "case" {
			s.active--
		} else {
			s.busyListing = false
		}
		if s.finished && r.Job.Kind != "case" {
			// A listing request already in flight must not repopulate a court
			// stopped by its detail probes or overwrite the stop reason.
			continue
		}
		if r.Job.Kind == "case" {
			s.observeDetailProbe(ctx, r)
		}
		if r.Err != nil {
			if r.Job.Kind == "case" {
				s.Summary.Failed++
				s.Summary.Warnings = append(s.Summary.Warnings, "case_gap:"+r.Job.Row.ID+":"+r.Err.Error())
			} else {
				s.finished = true
				s.pending = nil
				s.Summary.Status = "stopped_with_gap"
				s.Summary.Error = r.Err.Error()
				if ctx.Err() != nil {
					s.Summary.Status = "time_budget_or_interrupt"
				}
				s.Summary.Ended = utc()
			}
		} else {
			switch r.Job.Kind {
			case "discover":
				s.discovered = true
				s.Discovery = r.Discovery
				s.Summary.StartTotal = &s.Discovery.First.Total
				s.Summary.Pages = s.Discovery.Pages
				s.Summary.ControlVerified = !s.Discovery.Registry
				if s.Discovery.Registry {
					s.Summary.Scope = "full_registry_locally_selected_registration_range"
				}
				s.Summary.BoundaryVerified = true
				s.nextPage = 2
				if err := s.addPage(s.Discovery.First, e.cfg, runID); err != nil {
					fatal = err
				}
				if s.Discovery.Last != nil {
					if err := s.addPage(*s.Discovery.Last, e.cfg, runID); err != nil {
						fatal = err
					}
				}
				if s.Discovery.Pages <= 2 {
					s.listedAll = true
				}
			case "page":
				if err := s.addPage(r.Page, e.cfg, runID); err != nil {
					s.finished = true
					s.pending = nil
					s.Summary.Status = "stopped_with_gap"
					s.Summary.Error = err.Error()
				}
			case "case":
				if r.Reused {
					s.Summary.Reused++
				} else {
					s.Summary.Complete++
				}
			case "finish":
				s.finished = true
				s.Summary.EndTotal = &r.Page.Total
				s.Summary.ListingComplete = len(s.seen) == *s.Summary.StartTotal && r.Page.Total == *s.Summary.StartTotal && s.Summary.PagesFetched == s.Summary.Pages
				if s.Summary.BoundaryProof != nil {
					s.Summary.BoundaryProof.EndListing = r.Page.Page.Receipt
					s.Summary.ListingComplete = r.Page.Total == *s.Summary.StartTotal && sameCohortRows(s.Discovery.First.Rows, r.Page.Rows)
				}
				s.Summary.ScopeComplete = s.Summary.ListingComplete && !e.cfg.ListingOnly && s.Summary.Complete+s.Summary.Reused == s.Summary.Listed && s.Summary.Failed == 0
				s.Summary.TabsComplete = s.Summary.ScopeComplete && !reducedProfile(e.cfg.Profile)
				s.Summary.SurvivalComplete = s.Summary.ScopeComplete && e.cfg.Profile == "survival"
				s.Summary.ProcessComplete = s.Summary.ScopeComplete && e.cfg.Profile == "process"
				s.Summary.Status = "partial"
				if s.Summary.ScopeComplete {
					s.Summary.Status = "public_scope_archived"
				} else if s.Summary.ListingComplete && e.cfg.ListingOnly {
					s.Summary.Status = "listing_archived"
				}
				s.Summary.Ended = utc()
			}
		}
		if err := s.persist(); err != nil {
			fatal = err
		}
		if fatal != nil {
			e.cancel()
		}
	}
	for _, s := range states {
		if !s.finished {
			s.Summary.Status = "time_budget_or_interrupt"
			s.Summary.Ended = utc()
			s.Summary.ListingComplete = false
			s.Summary.TabsComplete = false
			s.Summary.ScopeComplete = false
			s.Summary.SurvivalComplete = false
		}
		if err := s.persist(); err != nil {
			fatal = err
		}
		if err := atomicJSON(filepath.Join(s.Store.Dir, "summary_"+runID+".json"), s.Summary); err != nil {
			fatal = err
		}
	}
	report := progress("finished")
	report["auto_balance"] = e.cfg.AutoBalance
	report["effective_per_host_http_limit"] = e.hostConcurrency.Load()
	report["interrupted_or_deadline"] = ctx.Err() != nil
	report["complete_selected_scope"] = allComplete(states, e.cfg.ListingOnly)
	if err := atomicJSON(filepath.Join(output, "run_summary.json"), report); err != nil {
		fatal = err
	}
	if err := atomicJSON(filepath.Join(output, "run_summary_"+runID+".json"), report); err != nil {
		fatal = err
	}
	if err := writeEndpointDiagnostics(output, runID, report["courts"].([]Summary)); err != nil {
		fatal = err
	}
	return report, fatal
}

// Reallocate the shared pool using remaining case counts. Equal-share capacity
// remains available to small/undiscovered courts; a large known backlog can use
// its proportional share immediately, without waiting for other courts to finish.
// These are per-court ceilings, not reservations: the dispatcher still enforces
// the global worker count, and every request uses the shared hostname gate.
func rebalance(states []*State, e *Engine) {
	if !e.cfg.AutoBalance {
		return
	}
	remaining := 0
	weight := 0
	for _, s := range states {
		if s.finished {
			continue
		}
		remaining++
		weight += s.remainingWork(e.cfg)
	}
	peakLimit := e.cfg.PerHost
	for _, s := range states {
		if s.finished {
			continue
		}
		share := (e.cfg.Workers*s.remainingWork(e.cfg) + max(1, weight) - 1) / max(1, weight)
		target := min(e.cfg.MaxPerHost, max(e.cfg.Workers/max(1, remaining), share))
		s.caseLimit = max(e.cfg.CasesPerCourt, target)
		httpLimit := max(e.cfg.PerHost, target)
		if s.Store != nil {
			s.Store.HTTPConcurrency.Store(int64(httpLimit))
		}
		peakLimit = max(peakLimit, httpLimit)
	}
	e.hostConcurrency.Store(int64(peakLimit))
}

func (s *State) remainingWork(cfg Config) int {
	if s.Summary.StartTotal == nil || cfg.ListingOnly {
		return 1
	}
	total := *s.Summary.StartTotal
	if cfg.MaxCases > 0 {
		total = min(total, cfg.MaxCases)
	}
	return max(1, total-s.Summary.Complete-s.Summary.Reused-s.Summary.Failed)
}
func allComplete(states []*State, listingOnly bool) bool {
	for _, s := range states {
		if listingOnly {
			if !s.Summary.ListingComplete {
				return false
			}
		} else if !s.Summary.ScopeComplete {
			return false
		}
	}
	return true
}
