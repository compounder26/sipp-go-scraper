package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDetailProbeSerializesCasesUntilVerified(t *testing.T) {
	cfg := Config{AutoBalance: true, CasesPerCourt: 16}
	s := weightedCaseState(16, 0)
	s.Summary.DetailProbeVerified = false
	if j := s.nextJob(cfg); j == nil || j.Kind != "case" {
		t.Fatal("first detail probe not dispatched")
	}
	if s.readyJob(cfg) || s.nextJob(cfg) != nil || s.active != 1 {
		t.Fatal("unverified detail route fanned out")
	}
	s.active--
	s.observeDetailProbe(context.Background(), Result{Record: CaseRecord{ScopeComplete: true}})
	if !s.Summary.DetailProbeVerified || s.effectiveCaseLimit(cfg) != 16 || !s.readyJob(cfg) {
		t.Fatal("verified detail route did not unlock allocation")
	}
}

func TestUnverifiedDetailProbePrecedesVerifiedFanout(t *testing.T) {
	cfg := Config{AutoBalance: true, CasesPerCourt: 16, Workers: 128}
	states := make([]*State, 100)
	for i := range states {
		states[i] = weightedCaseState(16, 1)
	}
	probe := weightedCaseState(16, 0)
	probe.Summary.DetailProbeVerified = false
	states = append(states, probe)
	cursor := 0
	for attempt := 0; attempt < 3; attempt++ {
		selected := selectReadyCourt(states, cfg, &cursor)
		if selected != probe {
			t.Fatal("verified fanout starved an initial or retry detail probe")
		}
		job := selected.nextJob(cfg)
		if job == nil || job.Kind != "case" || selected.active != 1 {
			t.Fatal("probe dispatch violated sequential case limit")
		}
		if selectReadyCourt(states, cfg, &cursor) == probe {
			t.Fatal("already active probe selected again")
		}
		selected.active--
		selected.observeDetailProbe(context.Background(), Result{Err: errors.New("unusable detail")})
	}
	if !probe.finished || selectReadyCourt(states, cfg, &cursor) == probe {
		t.Fatal("failed probe continued dispatching beyond its budget")
	}
}

func TestDetailProbeStopsAfterThreeFailedCases(t *testing.T) {
	s := weightedCaseState(16, 0)
	s.Summary.DetailProbeVerified = false
	for i := 1; i <= 3; i++ {
		s.observeDetailProbe(context.Background(), Result{Err: errors.New("case_detail_number_mismatch_or_unresolved")})
		if s.Summary.DetailProbeFailures != i || s.finished != (i == 3) {
			t.Fatal("probe failure budget not enforced")
		}
	}
	if s.pending != nil || s.Summary.Status != "stopped_with_gap" || s.Summary.Error == "" || s.Summary.Ended == "" {
		t.Fatal("probe stop missing explicit diagnostic or pending cancellation")
	}
}

func TestDetailProbeCancellationIsNotEndpointFailure(t *testing.T) {
	for _, err := range []error{context.Canceled, context.DeadlineExceeded} {
		s := &State{}
		s.observeDetailProbe(context.Background(), Result{Err: err})
		if s.finished || s.Summary.DetailProbeFailures != 0 {
			t.Fatal("cancellation classified as unavailable detail endpoint")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := &State{}
	s.observeDetailProbe(ctx, Result{Err: errors.New("network failure")})
	if s.finished || s.Summary.DetailProbeFailures != 0 {
		t.Fatal("run cancellation counted against probe budget")
	}
}

func TestIndividualRequestTimeoutCountsAsProbeFailure(t *testing.T) {
	s := &State{}
	err := &url.Error{Op: "Get", URL: "https://court.go.id/case", Err: context.DeadlineExceeded}
	for i := 0; i < 3; i++ {
		s.observeDetailProbe(context.Background(), Result{Err: err})
	}
	if !s.finished || s.Summary.DetailProbeFailures != 3 {
		t.Fatal("individual request timeouts bypassed bounded probes")
	}
}

func TestDetailProbeReusedSuccessAndSubsequentCaseFailure(t *testing.T) {
	s := &State{}
	s.observeDetailProbe(context.Background(), Result{Reused: true})
	s.observeDetailProbe(context.Background(), Result{Err: errors.New("http_500")})
	if !s.Summary.DetailProbeVerified || s.finished || s.Summary.DetailProbeFailures != 0 {
		t.Fatal("verified checkpoint did not isolate a later case failure")
	}
}

func TestDetailProbeStopsImmediatelyOnAccessDenial(t *testing.T) {
	for _, msg := range []string{"http_401", "http_403", "origin_blocked:http_403", "robots_disallowed"} {
		s := &State{}
		s.observeDetailProbe(context.Background(), Result{Err: errors.New(msg)})
		if !s.finished || s.Summary.DetailProbeFailures != 1 {
			t.Fatalf("access denial did not stop probe: %s", msg)
		}
		verified := &State{Summary: Summary{DetailProbeVerified: true}}
		verified.observeDetailProbe(context.Background(), Result{Err: errors.New(msg)})
		if !verified.finished || verified.Summary.DetailProbeFailures != 0 {
			t.Fatalf("later access denial did not stop verified endpoint: %s", msg)
		}
	}
}

func TestSystematicDetailFailureStopsCourtAfterBoundedProbes(t *testing.T) {
	f, _ := fakeServer(t)
	var detailRequests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/show_detil/") {
			detailRequests.Add(1)
			w.Header().Set("Content-Type", "text/html")
			w.Write([]byte(`<div id="usual2"><table><tr><td>Nomor Perkara</td><td>WRONG CASE</td></tr></table></div>`))
			return
		}
		f.serve(w, r)
	}))
	t.Cleanup(server.Close)
	f.origin = server.URL
	report, _ := testRun(t, server, t.TempDir(), "bad_detail_probe", func(cfg *Config) {
		cfg.AutoBalance, cfg.CasesPerCourt, cfg.MaxPerHost = true, 8, 8
	})
	summary := report["courts"].([]Summary)[0]
	if summary.DetailProbeVerified || summary.DetailProbeFailures != 3 || summary.Failed != 3 || summary.PeakActiveCases != 1 || summary.Status != "stopped_with_gap" {
		t.Fatalf("bad endpoint fanned out or did not stop: %s", jsonString(summary))
	}
	if summary.EndTotal != nil || detailRequests.Load() != 6 {
		t.Fatal("stopped endpoint continued finishing or exceeded independent-session probe retries")
	}
}
