package main

import "testing"

func weightedCaseState(limit, active int) *State {
	rows := make([]Listing, 100)
	return &State{discovered: true, listedAll: true, caseLimit: limit, active: active, pending: rows, Discovery: &Discovery{Pages: 1}, Summary: Summary{DetailProbeVerified: true}}
}

func TestWeightedSchedulingUsesSingleWorkerVacancies(t *testing.T) {
	cfg := Config{AutoBalance: true, CasesPerCourt: 1, Workers: 8}
	large := weightedCaseState(16, 1)
	states := []*State{large}
	for i := 0; i < 7; i++ {
		states = append(states, weightedCaseState(2, 1))
	}
	cursor, global := 0, 8
	// A saturated pool frees one worker on each small-court completion.
	// Replacing the zero-occupancy court would keep the large court at one.
	for i := 1; i < len(states); i++ {
		states[i].active--
		global--
		s := selectReadyCourt(states, cfg, &cursor)
		if s == nil || s.nextJob(cfg) == nil {
			t.Fatal("vacancy was not filled")
		}
		global++
		if global > cfg.Workers || s.active > s.caseLimit {
			t.Fatal("worker or case ceiling exceeded")
		}
	}
	if large.active < 7 {
		t.Fatalf("large allocation not used early: active=%d", large.active)
	}
}

func TestWeightedSchedulerProgressesControlJobsAndIgnoresFinished(t *testing.T) {
	cfg := Config{AutoBalance: true, CasesPerCourt: 1}
	large := weightedCaseState(16, 1)
	unknown := &State{caseLimit: 1}
	finished := &State{finished: true, caseLimit: 64}
	page := weightedCaseState(2, 1)
	page.listedAll, page.nextPage, page.pending = false, 2, nil
	page.Discovery.Pages = 3
	finish := weightedCaseState(2, 0)
	finish.pending = nil
	states := []*State{large, unknown, finished, page, finish}
	cursor := 1
	for _, want := range []*State{unknown, page, finish} {
		got := selectReadyCourt(states, cfg, &cursor)
		if got != want {
			t.Fatal("control job starved or finished court selected")
		}
		if got.nextJob(cfg) == nil {
			t.Fatal("ready preview did not match committed job")
		}
	}
	if unknown.busyListing != true || large.active != 1 {
		t.Fatal("candidate preview mutated an unselected court")
	}
}

func TestFixedSchedulerKeepsCourtRotation(t *testing.T) {
	cfg := Config{CasesPerCourt: 2}
	states := []*State{weightedCaseState(16, 1), weightedCaseState(2, 0)}
	cursor := 1
	if selectReadyCourt(states, cfg, &cursor) != states[1] || selectReadyCourt(states, cfg, &cursor) != states[0] {
		t.Fatal("fixed scheduling lost persistent rotation")
	}
}
