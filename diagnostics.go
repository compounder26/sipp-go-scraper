package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// EndpointDiagnostic records observations, never attributes failures to the site
// or collector. Dated receipts are restricted to the summary's run interval.
type EndpointDiagnostic struct {
	Court             string   `json:"court_name"`
	Endpoint          string   `json:"endpoint"`
	Status            string   `json:"status"`
	Class             string   `json:"diagnostic_class"`
	Cause             string   `json:"cause"`
	Error             string   `json:"summary_error,omitempty"`
	Total             *int     `json:"start_total"`
	Complete          int      `json:"complete"`
	Reused            int      `json:"reused"`
	Failed            int      `json:"failed"`
	HomepageFetched   bool     `json:"homepage_fetched"`
	HTMLFetched       bool     `json:"any_html_page_fetched"`
	FilterVerified    bool     `json:"filter_verified"`
	CaseProbeVerified bool     `json:"case_probe_verified"`
	CaseProbeFailures int      `json:"case_probe_failures"`
	Stage             string   `json:"last_meaningful_failure_stage,omitempty"`
	HTTPStatus        int      `json:"last_meaningful_failure_http_status,omitempty"`
	RequestError      string   `json:"last_meaningful_failure_error,omitempty"`
	FailedURL         string   `json:"last_meaningful_failure_url,omitempty"`
	FailedBody        string   `json:"last_meaningful_failure_body,omitempty"`
	Archive           string   `json:"archive_directory"`
	Journal           string   `json:"request_journal"`
	LatestSummary     string   `json:"latest_summary"`
	JournalError      string   `json:"journal_read_error,omitempty"`
	Warnings          []string `json:"warnings"`
	LastAttempt       *Receipt `json:"last_meaningful_attempt,omitempty"`
	EvidenceScope     string   `json:"receipt_evidence_scope"`
	ListingScope      string   `json:"listing_scope"`
	SkippedComplete   bool     `json:"skipped_complete_court"`
}

func canceledDiagnostic(s string) bool {
	s = strings.ToLower(s)
	if strings.Contains(s, "client.timeout") {
		return false
	}
	return strings.Contains(s, "context canceled") || s == "context deadline exceeded" || strings.Contains(s, "time_budget_or_interrupt")
}

func diagnoseEndpoint(s Summary) EndpointDiagnostic {
	d := EndpointDiagnostic{Court: s.Name, Endpoint: s.Endpoint, Status: s.Status, Cause: "unknown; observations do not distinguish website behavior from collector behavior", Error: s.Error, Total: s.StartTotal, Complete: s.Complete, Reused: s.Reused, Failed: s.Failed, FilterVerified: s.ControlVerified && s.BoundaryVerified, CaseProbeVerified: s.DetailProbeVerified, CaseProbeFailures: s.DetailProbeFailures, Archive: s.Directory, Journal: filepath.Join(s.Directory, "requests.jsonl"), LatestSummary: filepath.Join(s.Directory, "latest_summary.json"), Warnings: s.Warnings}
	start, startErr := time.Parse(time.RFC3339Nano, s.Started)
	end, endErr := time.Parse(time.RFC3339Nano, s.Ended)
	d.EvidenceScope = "current run interval"
	d.ListingScope, d.SkippedComplete = s.Scope, s.SkippedComplete
	if s.SkippedComplete {
		d.EvidenceScope = "reused completed court; original observation interval; no new HTTP requested"
	}
	if startErr != nil {
		d.EvidenceScope = "all saved receipts; summary start timestamp unavailable"
	}
	f, err := os.Open(d.Journal)
	if err != nil {
		d.JournalError = err.Error()
	} else {
		defer f.Close()
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 65536), 4*1024*1024)
		for scanner.Scan() {
			var r Receipt
			if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
				d.JournalError = "invalid request journal row: " + err.Error()
				continue
			}
			if startErr == nil {
				stamp, stampErr := time.Parse(time.RFC3339Nano, r.Started)
				if stampErr != nil {
					stamp, stampErr = time.Parse(time.RFC3339Nano, r.Retrieved)
				}
				if stampErr != nil {
					d.EvidenceScope = "current run dated receipts plus undated receipts of unknown run"
				} else if stamp.Before(start) || (endErr == nil && stamp.After(end)) {
					continue
				}
			}
			robots := strings.Contains(strings.ToLower(r.Purpose), "robots") || strings.HasSuffix(strings.Split(r.URL, "?")[0], "/robots.txt")
			if robots && (r.Status == 404 || r.Status == 410) {
				continue
			}
			if !canceledDiagnostic(r.Error) {
				copy := r
				if copy.BodyPath != "" && !filepath.IsAbs(copy.BodyPath) {
					copy.BodyPath = filepath.Join(s.Directory, copy.BodyPath)
				}
				d.LastAttempt = &copy
			}
			html := !robots && r.Status >= 200 && r.Status < 300 && r.Error == "" && strings.Contains(strings.ToLower(r.ContentType), "html")
			if html {
				d.HTMLFetched = true
				if r.Purpose == "sipp_homepage" || r.Purpose == "registry_homepage" || r.Purpose == "case_session_home" {
					d.HomepageFetched = true
				}
			}
			acceptedRobots403 := robots && r.Status == 403 && r.Error == "" && r.RobotsUnavailablePolicy == "rfc9309_403" &&
				(r.RobotsPolicyResolution == "rfc9309_403_unavailable_no_parseable_rules" || r.RobotsPolicyResolution == "rfc9309_403_rules_enforced")
			// Retain the raw observation (including numeric403) in LastAttempt
			// and the journal, without presenting opted-in unavailability as a
			// failed public request. A public-page403 or raw error remains one.
			if !acceptedRobots403 && !canceledDiagnostic(r.Error) && (r.Error != "" || r.Status >= 400) {
				d.Stage = r.Purpose
				d.HTTPStatus = r.Status
				d.RequestError = r.Error
				d.FailedURL = r.URL
				d.FailedBody = r.BodyPath
				if d.FailedBody != "" && !filepath.IsAbs(d.FailedBody) {
					d.FailedBody = filepath.Join(s.Directory, d.FailedBody)
				}
			}
		}
		if err := scanner.Err(); err != nil {
			d.JournalError = err.Error()
		}
	}
	switch {
	case s.ScopeComplete && s.StartTotal != nil && *s.StartTotal == 0:
		d.Class = "zero_cohort_completed"
	case s.ScopeComplete:
		d.Class = "completed"
	case canceledDiagnostic(s.Error) || s.Status == "time_budget_or_interrupt" || s.Status == "queued" || s.Status == "running":
		d.Class = "deadline_or_unfinished"
	case !d.HTMLFetched && d.JournalError != "":
		d.Class = "fetch_evidence_unavailable"
	case !d.HTMLFetched:
		d.Class = "no_html_page_fetched"
	case !d.FilterVerified:
		d.Class = "filter_or_listing_verification_failed"
	case s.Complete+s.Reused > 0 && (s.Failed > 0 || !s.ScopeComplete):
		d.Class = "detail_partial"
	case s.DetailProbeFailures > 0 || (!s.DetailProbeVerified && s.StartTotal != nil && *s.StartTotal > 0):
		d.Class = "detail_probe_unresolved"
	default:
		d.Class = "listing_valid_no_complete_details"
	}
	return d
}

func writeEndpointDiagnostics(output, runID string, summaries []Summary) error {
	records := make([]EndpointDiagnostic, 0, len(summaries))
	var csvData bytes.Buffer
	w := csv.NewWriter(&csvData)
	if err := w.Write([]string{"court_name", "endpoint", "status", "diagnostic_class", "start_total", "complete", "reused", "failed", "homepage_fetched", "any_html_page_fetched", "filter_verified", "case_probe_verified", "case_probe_failures", "summary_error", "failure_stage", "http_status", "request_error", "failed_url", "failed_body", "archive_directory", "request_journal", "latest_summary", "journal_read_error", "cause", "last_attempt_stage", "last_attempt_status", "last_attempt_url", "last_attempt_body", "receipt_evidence_scope"}); err != nil {
		return err
	}
	for _, s := range summaries {
		d := diagnoseEndpoint(s)
		records = append(records, d)
		if d.Class == "completed" || d.Class == "zero_cohort_completed" {
			continue
		}
		total := ""
		if d.Total != nil {
			total = strconv.Itoa(*d.Total)
		}
		last := Receipt{}
		if d.LastAttempt != nil {
			last = *d.LastAttempt
		}
		if err := w.Write([]string{d.Court, d.Endpoint, d.Status, d.Class, total, strconv.Itoa(d.Complete), strconv.Itoa(d.Reused), strconv.Itoa(d.Failed), strconv.FormatBool(d.HomepageFetched), strconv.FormatBool(d.HTMLFetched), strconv.FormatBool(d.FilterVerified), strconv.FormatBool(d.CaseProbeVerified), strconv.Itoa(d.CaseProbeFailures), d.Error, d.Stage, strconv.Itoa(d.HTTPStatus), d.RequestError, d.FailedURL, d.FailedBody, d.Archive, d.Journal, d.LatestSummary, d.JournalError, d.Cause, last.Purpose, strconv.Itoa(last.Status), last.URL, last.BodyPath, d.EvidenceScope}); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	report := struct {
		Run           string               `json:"run_id"`
		Generated     string               `json:"generated_utc"`
		EvidenceScope string               `json:"receipt_evidence_scope"`
		Courts        []EndpointDiagnostic `json:"courts"`
	}{runID, utc(), "per-court run time interval where timestamps permit; explicit undated fallback recorded per court", records}
	// Run identifiers are filename components, not paths.
	if runID == "" || filepath.Base(runID) != runID || strings.ContainsAny(runID, "/\\:") {
		return fmt.Errorf("invalid diagnostics run ID")
	}
	for _, name := range []string{"endpoint_diagnostics_" + runID + ".json", "endpoint_diagnostics.json"} {
		if err := atomicJSON(filepath.Join(output, name), report); err != nil {
			return err
		}
	}
	for _, name := range []string{"endpoint_problems_" + runID + ".csv", "endpoint_problems.csv"} {
		if err := atomicBytes(filepath.Join(output, name), csvData.Bytes()); err != nil {
			return err
		}
	}
	return nil
}
