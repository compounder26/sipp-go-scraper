package main

// Offline bridge between Chrome and the ordinary resumable Go archive. The
// caller owns the archive writer lock. No operation below performs HTTP.
import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type archiveRequest struct {
	StopBeforeFrom bool                `json:"stop_before_from"`
	Profile        string              `json:"profile,omitempty"`
	ControlKind    string              `json:"control_kind"`
	RequestAction  string              `json:"request_action"`
	RequestData    map[string][]string `json:"request_data"`
	FormReceipt    *Receipt            `json:"form_receipt"`
	Op             string              `json:"op"`
	Directory      string              `json:"directory"`
	Court          Court               `json:"court"`
	From           string              `json:"from"`
	To             string              `json:"to"`
	Run            string              `json:"run"`
	Page           int                 `json:"page"`
	Row            Listing             `json:"row"`
	Bundle         BrowserBundle       `json:"bundle"`
	Summary        Summary             `json:"summary"`
}

func archiveOperation(q archiveRequest) (any, error) {
	profile := q.Profile
	if profile == "" {
		profile = "survival"
	}
	if !reducedProfile(profile) {
		return nil, fmt.Errorf("browser_unknown_profile")
	}
	if q.Op == "verify" {
		if q.Bundle.Profile == "" {
			q.Bundle.Profile = profile
		}
		if q.Bundle.Profile != profile {
			return nil, fmt.Errorf("browser_archive_bundle_profile_mismatch")
		}
		return verifyBrowserBundle(q.Bundle)
	}
	if q.Directory == "" || q.Court.Name == "" || q.From == "" || q.To == "" {
		return nil, fmt.Errorf("archive_scope_missing")
	}
	s := &Store{Dir: q.Directory}
	cfg := Config{From: q.From, To: q.To, Profile: profile, StopBeforeFrom: q.StopBeforeFrom}
	if q.Op == "filter_form" || q.Op == "cohort_control" {
		return archiveCohortOperation(q)
	}
	if q.Op == "complete" {
		prior, err := s.completedCourt(q.Court, cfg)
		return map[string]any{"complete": err == nil, "summary": prior}, nil
	}
	if q.Op == "ready" {
		r, err := s.loadCase(q.Row.ID)
		ready := err == nil && q.Row.ID == hash([]byte(q.Court.Name+"\x00"+q.Row.Number)) &&
			r.Listing.Court == q.Court.Name && r.Listing.Number == q.Row.Number && r.Listing.Date == q.Row.Date &&
			q.Row.Date >= q.From && q.Row.Date <= q.To && recordReady(r, profile) && r.Detail != nil &&
			r.Detail.Number == q.Row.Number && r.Detail.AttachmentScope == "not_requested" && s.verify(r.Detail) == nil
		return map[string]any{"ready": ready}, nil
	}
	if q.Op == "finish" {
		v := q.Summary
		if v.Name != q.Court.Name || v.Endpoint != q.Court.URL || v.From != q.From || v.To != q.To || v.Run != q.Run || v.Profile != profile {
			return nil, fmt.Errorf("browser_finish_scope_mismatch")
		}
		v.Directory = s.Dir
		v.Ended = utc()
		// Preserve each earlier run's summary before publishing the new one.
		if old, e := os.ReadFile(filepath.Join(s.Dir, "latest_summary.json")); e == nil {
			if e = atomicBytes(filepath.Join(s.Dir, "summary_history", hash(old)+".json"), old); e != nil {
				return nil, e
			}
		}
		if v.ScopeComplete {
			if _, err := s.validateCompletedSummary(v, q.Court, cfg); err != nil {
				v.ScopeComplete = false
				v.SurvivalComplete = false
				v.ProcessComplete = false
				v.Status = "partial"
				v.Error = "browser_final_archive_validation_failed"
			}
		}
		if err := atomicJSON(filepath.Join(s.Dir, "summary_"+q.Run+".json"), v); err != nil {
			return nil, err
		}
		return v, atomicJSON(filepath.Join(s.Dir, "latest_summary.json"), v)
	}
	if q.Bundle.Profile == "" {
		q.Bundle.Profile = profile
	}
	if q.Bundle.Court.Name != q.Court.Name || q.Bundle.Court.URL != q.Court.URL || q.Bundle.From != q.From || q.Bundle.To != q.To || q.Bundle.Profile != profile {
		return nil, fmt.Errorf("browser_archive_bundle_scope_mismatch")
	}
	v, err := verifyBrowserBundle(q.Bundle)
	if err != nil {
		return nil, err
	}
	if q.Op != "listing" && q.Op != "case" {
		return nil, fmt.Errorf("unknown_archive_operation")
	}
	s, err = newStore(q.Directory)
	if err != nil {
		return nil, err
	}
	defer s.close()
	archive := func(e BrowserEvidence, purpose string, allowEmpty bool) (Receipt, error) {
		p, er := browserPageWithEmpty(e, allowEmpty)
		if er != nil {
			return Receipt{}, er
		}
		r := p.Receipt
		r.Method = "BROWSER"
		r.ContentType = "text/html; charset=utf-8"
		r.Purpose = purpose + ":" + e.Kind
		r.RobotsUnavailablePolicy = "skip"
		er = s.save(p.Body, &r)
		return r, er
	}
	if q.Op == "listing" {
		if q.Page < 1 {
			return nil, fmt.Errorf("invalid_browser_page_number")
		}
		r, er := archive(q.Bundle.Listing, "registry_listing", false)
		if er != nil {
			return nil, er
		}
		rows := v["listing_rows"].([]Listing)
		for i := range rows {
			rows[i].SourcePage = q.Page
		}
		er = s.page(ListingPage{Rows: rows, Total: v["reported_total"].(int), Number: q.Page, Registry: true, Page: Page{Receipt: r}}, q.Run)
		v["listing_receipt"] = r
		return v, er
	}
	if v["profile_verified"] != true {
		return nil, fmt.Errorf("incomplete_browser_case_not_published")
	}
	r := v["case_record"].(CaseRecord)
	r.Run = q.Run
	r.Detail.Receipt, err = archive(*q.Bundle.Detail, "case_detail", false)
	if err != nil {
		return nil, err
	}
	for i := range r.Detail.Fragments {
		f := &r.Detail.Fragments[i]
		f.Receipt, err = archive(q.Bundle.Fragments[f.URL], "case_tab", profile == "process" && f.Kind == "show_biaya_perkara")
		if err != nil {
			return nil, err
		}
	}
	if err = s.verify(r.Detail); err != nil {
		return nil, err
	}
	return map[string]any{"saved": true, "case_id": r.Listing.ID}, s.putCase(r)
}

func archiveRPCCommand() int {
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(make([]byte, 65536), 16_000_000)
	out := json.NewEncoder(os.Stdout)
	for scan.Scan() {
		var q archiveRequest
		err := json.Unmarshal(scan.Bytes(), &q)
		var result any
		if err == nil {
			result, err = archiveOperation(q)
		}
		if err != nil {
			_ = out.Encode(map[string]any{"error": err.Error()})
		} else {
			_ = out.Encode(map[string]any{"result": result})
		}
	}
	if scan.Err() != nil {
		fmt.Fprintln(os.Stderr, scan.Err())
		return 1
	}
	return 0
}
