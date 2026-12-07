package offline

// Snapshot computation has no database access. A single owner loads bounded
// case batches; workers can then evaluate cutoffs without racing SQLite or
// observing an incomplete set of archive versions.
import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"time"
)

type snapshotCase struct {
	caseRow        Row
	sources        []Row
	latest         string
	events         map[string][]Row
	eventsBySource map[string]map[string][]Row
}

type snapshotCutoff struct{ label, instant string }

func snapshotCutoffs(ctx context.Context, c snapshotCase, custom string, landmark int) ([]snapshotCutoff, error) {
	var out []snapshotCutoff
	reg := stringValue(c.caseRow["registration_date"])
	if stamp := stringValue(Instant(reg)); stamp != "" {
		out = append(out, snapshotCutoff{"registration", stamp})
	}
	if c.latest != "" {
		out = append(out, snapshotCutoff{"latest_observation", c.latest})
	}
	if custom != "" {
		out = append(out, snapshotCutoff{"custom", stringValue(Instant(custom))})
	}
	if landmark > 0 && reg != "" && c.latest != "" {
		day, err := time.Parse("2006-01-02", reg)
		if err != nil {
			return nil, err
		}
		last, err := time.Parse("2006-01-02", LocalDay(c.latest))
		if err != nil {
			return nil, err
		}
		// Avoid overflow in AddDate's int arguments on hostile CLI inputs.
		if landmark > 3652059 {
			return nil, fmt.Errorf("landmark days outside supported calendar")
		}
		for day = day.AddDate(0, 0, landmark); !day.After(last); day = day.AddDate(0, 0, landmark) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(out) >= 4096 {
				return nil, fmt.Errorf("more than 4096 snapshot cutoffs for one case")
			}
			out = append(out, snapshotCutoff{"landmark", stringValue(Instant(day.Format("2006-01-02")))})
		}
	}
	return out, nil
}

func snapshotInt(v any) (int64, error) {
	switch x := v.(type) {
	case nil:
		return 0, nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	default:
		// JSON decoding retains int64 through json.Number, never float64.
		if x, ok := v.(interface{ Int64() (int64, error) }); ok {
			return x.Int64()
		}
		return 0, fmt.Errorf("snapshot expected integer, got %T", v)
	}
}

func snapshotPanel(rows []Row) (any, string) {
	roles := map[string]int{}
	for _, row := range rows {
		roles[stringValue(row["role"])]++
	}
	if len(rows) == 1 && roles["single_judge"] == 1 {
		return 1, "single_judge"
	}
	if roles["chair"] == 1 && roles["member"] >= 2 && len(rows) == roles["member"]+1 {
		return len(rows), "panel_consistent_roles"
	}
	if len(rows) == 0 {
		return nil, "missing_roster"
	}
	return nil, "inconsistent_or_partial_roster"
}

func computeSnapshot(c snapshotCase, cutoff snapshotCutoff, retrospective bool) (Row, error) {
	prediction := stringValue(Instant(cutoff.instant))
	if prediction == "" {
		return nil, fmt.Errorf("invalid snapshot cutoff %q", cutoff.instant)
	}
	day := LocalDay(prediction)
	mode, certification := "known_time", "collector_observation_known_by_cutoff"
	if retrospective {
		mode, certification = "retrospective_date_filtered_unverified", "historical_publication_unverified"
	}
	o := Row{"case_id": c.caseRow["case_id"], "case_number": c.caseRow["case_number"], "court_type": c.caseRow["court_type"],
		"registration_date": c.caseRow["registration_date"], "prediction_cutoff_utc": prediction, "prediction_day_jakarta": day,
		"snapshot_label": cutoff.label, "temporal_mode": mode, "temporal_certification": certification,
		"same_day_event_policy": "exclude_date_only_events_on_prediction_day", "risk_state": "unknown_not_censor_certified",
		"recorded_decision_date": nil, "model_eligible": nil, "model_eligibility_reason": "pending_status_and_censoring_not_certified"}
	sources := map[string]Row{}
	for _, s := range c.sources {
		stamp := stringValue(s["observed_at"])
		if s["observed_at"] == nil || (!retrospective && stamp > prediction) {
			continue
		}
		kind := stringValue(s["kind"])
		old := sources[kind]
		if old == nil || stamp > stringValue(old["observed_at"]) || stamp == stringValue(old["observed_at"]) && stringValue(s["source_id"]) > stringValue(old["source_id"]) {
			sources[kind] = s
		}
	}
	for _, kind := range Kinds {
		prefix := strings.TrimPrefix(kind, "show_")
		o[prefix+"_source_status"], o[prefix+"_observed_at"] = "not_observed_by_cutoff", nil
		if s := sources[kind]; s != nil {
			o[prefix+"_source_status"], o[prefix+"_observed_at"] = s["status"], s["observed_at"]
		}
	}
	available := func(kind string) bool { return sources[kind] != nil && sources[kind]["status"] == "available" }
	rows := func(table, kind string) []Row {
		s := sources[kind]
		if s == nil {
			return nil
		}
		if c.eventsBySource != nil {
			return c.eventsBySource[table][stringValue(s["source_id"])]
		}
		var out []Row
		for _, r := range c.events[table] {
			if r["source_id"] == s["source_id"] {
				out = append(out, r)
			}
		}
		return out
	}
	prior := func(rows []Row, field string) []Row {
		var out []Row
		reg := stringValue(c.caseRow["registration_date"])
		for _, r := range rows {
			date := stringValue(r[field])
			if date != "" && (reg == "" || date >= reg) && date < day {
				out = append(out, r)
			}
		}
		return out
	}
	knownDates := func(rows []Row, field string) bool {
		for _, r := range rows {
			if !truth(r[field]) {
				return false
			}
		}
		return true
	}
	decisions := map[string]bool{}
	for _, r := range c.events["decision_dates"] {
		eligible, err := snapshotInt(r["eligible_date"])
		if err != nil {
			return nil, err
		}
		date, stamp := stringValue(r["decision_date"]), stringValue(r["observed_at"])
		if eligible == 1 && date != "" && date <= day && (retrospective || r["observed_at"] != nil && stamp <= prediction) {
			decisions[date] = true
		}
	}
	if len(decisions) == 1 {
		for date := range decisions {
			o["recorded_decision_date"] = date
		}
		o["risk_state"], o["model_eligible"], o["model_eligibility_reason"] = "recorded_decision_on_or_before_cutoff", 0, "endpoint_on_or_before_cutoff_features_are_diagnostics_only"
	} else if len(decisions) > 1 {
		o["risk_state"], o["model_eligibility_reason"] = "conflicting_explicit_decision_dates_needs_review", "conflicting_explicit_decision_dates"
	}
	allCosts := rows("cost_transactions", "show_biaya_perkara")
	costs := prior(allCosts, "transaction_date")
	costDates := knownDates(allCosts, "transaction_date")
	firstInstance, unknownStage := false, false
	for _, r := range allCosts {
		firstInstance = firstInstance || r["ledger_stage"] == "first_instance"
		unknownStage = unknownStage || r["ledger_stage"] == "unknown"
	}
	for _, spec := range []struct {
		name, direction string
		include         func(Row) bool
	}{
		{"income_idr_to_date", "income_idr", func(Row) bool { return true }},
		{"ledger_outflow_idr_to_date", "expense_idr", func(Row) bool { return true }},
		{"procedural_expense_idr_to_date", "expense_idr", func(r Row) bool {
			return r["ledger_stage"] == "first_instance" && r["transaction_type"] != "refund" && r["transaction_type"] != "judgment_related_expense"
		}},
		{"refund_idr_to_date", "expense_idr", func(r Row) bool { return r["transaction_type"] == "refund" }},
	} {
		o[spec.name] = nil
		if !available("show_biaya_perkara") || !costDates {
			continue
		}
		if spec.name == "procedural_expense_idr_to_date" && (!firstInstance || unknownStage) {
			continue
		}
		var sum big.Int
		bad := false
		for _, r := range costs {
			if !spec.include(r) {
				continue
			}
			if strings.Contains(stringValue(r["quality_flags"]), strings.Split(spec.direction, "_")[0]+"_amount_unparsed") {
				bad = true
				break
			}
			v, err := snapshotInt(r[spec.direction])
			if err != nil {
				return nil, err
			}
			sum.Add(&sum, big.NewInt(v))
		}
		if !bad {
			if !sum.IsInt64() {
				return nil, fmt.Errorf("snapshot amount exceeds signed 64-bit SQLite range")
			}
			o[spec.name] = sum.Int64()
		}
	}
	o["cost_transaction_count_to_date"] = nil
	if available("show_biaya_perkara") && costDates {
		o["cost_transaction_count_to_date"] = len(costs)
	}
	for dst, src := range map[string]string{"all_ledger_income_idr_to_date": "income_idr_to_date", "all_ledger_outflow_idr_to_date": "ledger_outflow_idr_to_date", "all_ledger_refund_idr_to_date": "refund_idr_to_date", "all_ledger_transaction_count_to_date": "cost_transaction_count_to_date", "first_instance_procedural_expense_idr_to_date": "procedural_expense_idr_to_date"} {
		o[dst] = o[src]
	}
	o["cost_scope_interpretation"] = "all_ledger totals include all accounting stages; first_instance procedural total excludes appeal/cassation/review/unknown stages and refunds/judgment-related expenses"
	allHistory := rows("history_events", "show_riwayat_perkara")
	history := prior(allHistory, "event_date")
	o["history_event_count_to_date"] = nil
	if available("show_riwayat_perkara") && knownDates(allHistory, "event_date") {
		o["history_event_count_to_date"] = len(history)
	}
	allSchedule := rows("hearing_schedule", "show_jadwal_sidang")
	schedule := prior(allSchedule, "scheduled_date")
	daySet, observedDays := map[string]bool{}, map[string]bool{}
	var last, future string
	for _, r := range schedule {
		date := stringValue(r["scheduled_date"])
		daySet[date] = true
		if date > last {
			last = date
		}
	}
	for _, r := range allSchedule {
		date := stringValue(r["scheduled_date"])
		if date != "" {
			observedDays[date] = true
			if date >= day && (future == "" || date < future) {
				future = date
			}
		}
	}
	for _, field := range []string{"observed_scheduled_hearing_row_count", "observed_scheduled_hearing_day_count", "past_scheduled_hearing_row_count", "past_scheduled_hearing_day_count", "scheduled_same_day_duplicate_row_count"} {
		o[field] = nil
	}
	if available("show_jadwal_sidang") {
		o["observed_scheduled_hearing_row_count"] = len(allSchedule)
		if knownDates(allSchedule, "scheduled_date") {
			o["observed_scheduled_hearing_day_count"], o["past_scheduled_hearing_row_count"], o["past_scheduled_hearing_day_count"], o["scheduled_same_day_duplicate_row_count"] = len(observedDays), len(schedule), len(daySet), len(schedule)-len(daySet)
		}
	}
	o["last_past_scheduled_hearing_date"], o["next_recorded_scheduled_hearing_date"] = nullable(last), nullable(future)
	milestones := map[string]bool{}
	for _, r := range history {
		if r["event_type"] == "first_hearing_scheduled" || r["event_type"] == "hearing_stage_recorded" {
			milestones[stringValue(r["event_date"])] = true
		}
	}
	supported := 0
	for date := range daySet {
		if milestones[date] {
			supported++
		}
	}
	o["schedule_history_matching_prior_hearing_day_count"] = nil
	if available("show_jadwal_sidang") && available("show_riwayat_perkara") {
		o["schedule_history_matching_prior_hearing_day_count"] = supported
	}
	o["supported_hearing_day_interpretation"] = "matching_prior_dated_records_not_certified_completed_hearings"
	o["completed_hearing_session_count"], o["completed_hearing_day_count"] = nil, nil
	settings := prior(rows("first_hearing_settings", "show_penetapan"), "setting_date")
	var setting Row
	for _, r := range settings {
		if setting == nil || stringValue(r["setting_date"]) < stringValue(setting["setting_date"]) {
			setting = r
		}
	}
	o["first_hearing_setting_date"], o["first_hearing_scheduled_date"], o["first_hearing_set_by_date"] = nil, nil, nil
	if setting != nil {
		o["first_hearing_setting_date"], o["first_hearing_scheduled_date"] = setting["setting_date"], setting["scheduled_date"]
	}
	if available("show_penetapan") && !strings.Contains(stringValue(sources["show_penetapan"]["quality_flags"]), "first_hearing_setting_section_missing_or_no_rows") {
		o["first_hearing_set_by_date"] = 0
		if setting != nil {
			o["first_hearing_set_by_date"] = 1
		}
	}
	allJudges := rows("judge_appointments", "show_penetapan")
	judges := prior(allJudges, "appointment_date")
	earliest := ""
	for _, r := range judges {
		date := stringValue(r["appointment_date"])
		if earliest == "" || date < earliest {
			earliest = date
		}
	}
	var initial, active []Row
	for _, r := range judges {
		if r["appointment_date"] == earliest {
			initial = append(initial, r)
		}
	}
	activeFuture := false
	for _, r := range allJudges {
		flag, err := snapshotInt(r["active_at_observation"])
		if err != nil {
			return nil, err
		}
		if flag == 1 {
			active = append(active, r)
			date := stringValue(r["appointment_date"])
			activeFuture = activeFuture || date == "" || date > day
		}
	}
	o["earliest_recorded_judge_appointment_date"] = nullable(earliest)
	o["earliest_day_recorded_judge_count"], o["earliest_roster_status"] = snapshotPanel(initial)
	o["earliest_roster_interpretation"] = "observed_earliest_dated_roster_not_certified_original_panel"
	o["observed_active_judge_count"], o["observed_active_roster_status"] = nil, "historical_active_status_unavailable"
	o["active_roster_observed_at"] = nil
	if s := sources["show_penetapan"]; s != nil {
		o["active_roster_observed_at"] = s["observed_at"]
		if sourceDay := LocalDay(s["observed_at"]); sourceDay != "" && sourceDay <= day && !activeFuture {
			o["observed_active_judge_count"], o["observed_active_roster_status"] = snapshotPanel(active)
		}
	}
	o["judge_appointment_row_count_to_date"] = nil
	if available("show_penetapan") {
		o["judge_appointment_row_count_to_date"] = len(judges)
	}
	return o, nil
}
