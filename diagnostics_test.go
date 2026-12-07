package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestEndpointDiagnosticClasses(t *testing.T) {
	total := 4
	zero := 0
	html := Receipt{Purpose: "sipp_homepage", URL: "https://court/", Status: 200, ContentType: "text/html"}
	bad := Receipt{Purpose: "case_detail", URL: "https://court/detail", Status: 503, Error: "http_503", BodyPath: "responses/failure.gz"}
	canceled := Receipt{Purpose: "case_detail", Error: "context deadline exceeded"}
	tests := []struct {
		name     string
		summary  Summary
		receipts []Receipt
		want     string
		status   int
	}{
		{"robots404benign", Summary{ScopeComplete: true, StartTotal: &zero}, []Receipt{{Purpose: "robots", Status: 404, Error: "http_404"}, html}, "zero_cohort_completed", 0},
		{"deadline_retains_actual_error", Summary{Status: "time_budget_or_interrupt", Error: "context canceled"}, []Receipt{bad, canceled}, "deadline_or_unfinished", 503},
		{"filter_failure", Summary{Error: "registration_filter_not_observed"}, []Receipt{html}, "filter_or_listing_verification_failed", 0},
		{"detail_unresolved", Summary{StartTotal: &total, ControlVerified: true, BoundaryVerified: true, DetailProbeFailures: 1}, []Receipt{html}, "detail_probe_unresolved", 0},
		{"complete_zero", Summary{ScopeComplete: true, StartTotal: &zero}, []Receipt{html}, "zero_cohort_completed", 0},
		{"one_bad_case_partial", Summary{StartTotal: &total, ControlVerified: true, BoundaryVerified: true, Complete: 3, Failed: 1, DetailProbeVerified: true}, []Receipt{html, bad}, "detail_partial", 503},
		{"no_page", Summary{Error: "http_503"}, []Receipt{bad}, "no_html_page_fetched", 503},
		{"robots403_retained", Summary{Error: "robots_http_403"}, []Receipt{{Purpose: "robots", Status: 403, Error: "http_403", BodyPath: "objects/robots.gz"}}, "no_html_page_fetched", 403},
		{"opted_robots403_success", Summary{ScopeComplete: true, StartTotal: &zero}, []Receipt{{Purpose: "robots", Status: 403, RobotsUnavailablePolicy: "rfc9309_403", RobotsPolicyResolution: "rfc9309_403_unavailable_no_parseable_rules"}, html}, "zero_cohort_completed", 0},
		{"opted_robots403_rules_success", Summary{ScopeComplete: true, StartTotal: &zero}, []Receipt{{Purpose: "robots", Status: 403, RobotsUnavailablePolicy: "rfc9309_403", RobotsPolicyResolution: "rfc9309_403_rules_enforced"}, html}, "zero_cohort_completed", 0},
		{"opted_homepage403_still_failure", Summary{Error: "http_403"}, []Receipt{{Purpose: "robots", Status: 403, RobotsUnavailablePolicy: "rfc9309_403", RobotsPolicyResolution: "rfc9309_403_unavailable_no_parseable_rules"}, {Purpose: "sipp_homepage", Status: 403, BodyPath: "objects/page403.gz", RobotsUnavailablePolicy: "rfc9309_403"}}, "no_html_page_fetched", 403},
		{"opted_robots403_raw_error_retained", Summary{Error: "read failed"}, []Receipt{{Purpose: "robots", Status: 403, Error: "read failed", RobotsUnavailablePolicy: "rfc9309_403", RobotsPolicyResolution: "rfc9309_403_unavailable_no_parseable_rules"}}, "no_html_page_fetched", 403},
		{"unannotated_robots403_retained", Summary{Error: "robots_http_403"}, []Receipt{{Purpose: "robots", Status: 403, RobotsUnavailablePolicy: "rfc9309_403"}}, "no_html_page_fetched", 403},
		{"old_success_current_failure", Summary{Started: "2026-10-07T01:00:00Z", Ended: "2026-10-07T02:00:00Z", Error: "http_503"}, []Receipt{{Purpose: "sipp_homepage", Started: "2026-10-06T01:00:00Z", Status: 200, ContentType: "text/html"}, {Purpose: "sipp_homepage", Started: "2026-10-07T01:01:00Z", Status: 503, Error: "http_503"}}, "no_html_page_fetched", 503},
		{"request_timeout_is_not_run_deadline", Summary{Error: "Get https://court/: context deadline exceeded (Client.Timeout exceeded while awaiting headers)"}, []Receipt{{Purpose: "sipp_homepage", Error: "context deadline exceeded (Client.Timeout exceeded while awaiting headers)"}}, "no_html_page_fetched", 0},
		{"semantic_rejection_has_response_context", Summary{Error: "registration_filter_empty_control_failed"}, []Receipt{html, {Purpose: "filter_empty_control", Status: 200, ContentType: "text/html", URL: "https://court/filter", BodyPath: "objects/control.gz"}}, "filter_or_listing_verification_failed", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			tt.summary.Directory = dir
			var journal []byte
			for _, r := range tt.receipts {
				b, _ := json.Marshal(r)
				journal = append(journal, append(b, '\n')...)
			}
			if err := os.WriteFile(filepath.Join(dir, "requests.jsonl"), journal, 0644); err != nil {
				t.Fatal(err)
			}
			d := diagnoseEndpoint(tt.summary)
			if d.Class != tt.want || d.HTTPStatus != tt.status {
				t.Fatalf("got class=%s status=%d; want %s %d", d.Class, d.HTTPStatus, tt.want, tt.status)
			}
			if tt.status == 503 && d.FailedBody != "" && !filepath.IsAbs(d.FailedBody) {
				t.Fatalf("body path not absolute: %s", d.FailedBody)
			}
			if tt.name == "old_success_current_failure" && d.HomepageFetched {
				t.Fatal("prior success counted as current homepage success")
			}
			if tt.name == "semantic_rejection_has_response_context" && (d.LastAttempt == nil || d.LastAttempt.Purpose != "filter_empty_control" || d.LastAttempt.Status != 200 || !filepath.IsAbs(d.LastAttempt.BodyPath)) {
				t.Fatalf("missing semantic response context: %+v", d.LastAttempt)
			}
			if tt.name == "request_timeout_is_not_run_deadline" && d.RequestError == "" {
				t.Fatal("request timeout evidence discarded")
			}
			if tt.name == "robots403_retained" && (d.Stage != "robots" || d.FailedBody == "") {
				t.Fatal("robots blocking evidence discarded")
			}
		})
	}
}

func TestWriteEndpointDiagnostics(t *testing.T) {
	dir := t.TempDir()
	court := filepath.Join(dir, "court")
	if err := os.MkdirAll(court, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(court, "requests.jsonl"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeEndpointDiagnostics(dir, "test-run", []Summary{{Name: "Court", Directory: court, Status: "queued"}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"endpoint_diagnostics.json", "endpoint_diagnostics_test-run.json", "endpoint_problems.csv", "endpoint_problems_test-run.csv"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}
