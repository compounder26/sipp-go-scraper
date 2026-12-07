package offline

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// bulkRows transfers compact column-ordered arrays. JSONB-capable SQLite keeps
// each nested row binary while extracting its columns, avoiding repeated text
// parsing and map key serialization. Older SQLite uses equivalent JSON arrays,
// or bound VALUES batches when scalar JSON extraction is not lossless.
func (g *ingester) bulkRows(table string, rows []Row, upsert bool) error {
	if len(rows) == 0 {
		return nil
	}
	if g.bulkJSONMode == sqliteTransferAuto {
		var err error
		g.bulkJSONMode, err = chooseSQLiteTransfer(g.db.Query)
		if err != nil {
			return err
		}
	}
	columnSet := map[string]bool{}
	for _, r := range rows {
		for k := range r {
			columnSet[k] = true
		}
	}
	columns := make([]string, 0, len(columnSet))
	for k := range columnSet {
		columns = append(columns, k)
	}
	sort.Strings(columns)
	if len(columns) == 0 || len(columns) > sqliteMaxBoundVariables {
		return errors.New("unsupported normalized row column count")
	}
	fn, each := "json_extract", "json_each"
	if g.bulkJSONMode == sqliteTransferJSONB {
		fn, each = "jsonb_extract", "jsonb_each"
	}
	extract := make([]string, len(columns))
	for i := range columns {
		extract[i] = fn + "(value,'$[" + strconv.Itoa(i) + "]')"
	}
	verb := "INSERT OR IGNORE INTO "
	if upsert {
		verb = "INSERT OR REPLACE INTO "
	}
	prefix := verb + table + "(" + strings.Join(columns, ",") + ") "
	sql := prefix + "SELECT " + strings.Join(extract, ",") + " FROM " + each + "(?)"
	bound := g.bulkJSONMode == sqliteTransferBound
	rowParameters := "(" + strings.TrimSuffix(strings.Repeat("?,", len(columns)), ",") + ")"
	var parameters []any
	var buffer bytes.Buffer
	buffer.WriteByte('[')
	count := 0
	flush := func() error {
		if count == 0 {
			return nil
		}
		buffer.WriteByte(']')
		var err error
		if bound {
			statement := prefix + "VALUES " + strings.TrimSuffix(strings.Repeat(rowParameters+",", count), ",")
			err = g.db.Exec(statement, parameters...)
		} else {
			err = g.db.Exec(sql, buffer.String())
		}
		if err != nil {
			return err
		}
		buffer.Reset()
		buffer.WriteByte('[')
		count = 0
		parameters = parameters[:0]
		return nil
	}
	values := make([]any, len(columns))
	for _, row := range rows {
		for i, column := range columns {
			values[i] = row[column]
			if err := validScalar(values[i]); err != nil {
				return err
			}
		}
		encoded, err := json.Marshal(values)
		if err != nil {
			return err
		}
		if len(encoded) > 16<<20 {
			return errors.New("single normalized row exceeds 16 MiB SQLite transfer limit")
		}
		if count > 0 && (buffer.Len()+len(encoded) > 1<<20 || count >= 1024 || (bound && len(parameters)+len(values) > sqliteMaxBoundVariables)) {
			if err = flush(); err != nil {
				return err
			}
		}
		if count > 0 {
			buffer.WriteByte(',')
		}
		buffer.Write(encoded)
		if bound {
			parameters = append(parameters, values...)
		}
		count++
	}
	return flush()
}

func sourceKey(r Row) string {
	return PythonJSON([]any{r["case_id"], r["kind"], r["observed_at"], r["origin"], r["status"], r["body_sha256"]}, false)
}

func validScalar(v any) error {
	switch x := v.(type) {
	case nil, string, bool, int, int64:
		return nil
	case json.Number:
		if _, e := x.Int64(); e != nil {
			return errors.New("SQLite integer outside signed 64-bit range")
		}
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return errors.New("non-finite SQLite number")
		}
		return nil
	default:
		return fmt.Errorf("unsupported SQLite value %T", v)
	}
}
func validNormalized(n Normalized) error {
	check := func(r Row) error {
		for _, v := range r {
			if err := validScalar(v); err != nil {
				return err
			}
		}
		return nil
	}
	if n.Case != nil {
		if err := check(n.Case); err != nil {
			return err
		}
	}
	for _, rows := range [][]Row{n.Sources, n.Quality} {
		for _, r := range rows {
			if err := check(r); err != nil {
				return err
			}
		}
	}
	for _, rows := range n.Events {
		for _, r := range rows {
			if err := check(r); err != nil {
				return err
			}
		}
	}
	return nil
}

func decisionGuard(row Row, registration any) {
	day := stringValue(row["decision_date"])
	observed := row["observed_at"]
	eligible := observed != nil && day != "" && (stringValue(registration) == "" || day >= stringValue(registration)) && day <= LocalDay(observed)
	var flags []string
	json.Unmarshal([]byte(stringValue(row["quality_flags"])), &flags)
	clean := []string{}
	for _, flag := range flags {
		if flag != "decision_date_outside_registration_observation_guard" {
			clean = append(clean, flag)
		}
	}
	row["eligible_date"] = 0
	if eligible {
		row["eligible_date"] = 1
	} else {
		clean = append(clean, "decision_date_outside_registration_observation_guard")
	}
	row["quality_flags"] = PythonJSON(clean, true)
}

func mergeCase(old, row Row) (Row, error) {
	id, num, court := stringValue(row["case_id"]), stringValue(row["case_number"]), stringValue(row["court_name"])
	if id == "" || num == "" {
		return nil, &identityError{"case_identity_missing"}
	}
	if court != "" && id != Digest([]byte(court+"\x00"+num)) {
		return nil, &identityError{"stable_case_identity_mismatch"}
	}
	if old == nil {
		return row, nil
	}
	reg := stringValue(row["registration_date"])
	if old["case_number"] != num || (stringValue(old["court_name"]) != "" && court != "" && old["court_name"] != court) || (stringValue(old["registration_date"]) != "" && reg != "" && old["registration_date"] != reg) {
		return nil, &identityError{"case_identity_or_registration_conflict"}
	}
	merged := Row{}
	for k, v := range old {
		merged[k] = v
	}
	for _, c := range []string{"court_type", "classification"} {
		if row[c] != nil {
			merged[c] = row[c]
		}
	}
	if merged["registration_date"] == nil {
		merged["registration_date"] = row["registration_date"]
	}
	return merged, nil
}

func (g *ingester) applyChunk(prepared []preparedInput) error {
	ids := []string{}
	seen := map[string]bool{}
	for _, p := range prepared {
		if p.excluded {
			continue
		}
		id := p.result.CaseID
		if id == "" {
			id = p.id
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	wanted, args, err := sqliteWantedIDs(ids)
	if err != nil {
		return err
	}
	cases := map[string]Row{}
	if err = g.db.Each(wanted+"SELECT case_id,case_number,court_name,court_type,classification,registration_date,source_url FROM cases WHERE case_id IN(SELECT value FROM wanted)", args, func(r []any) error {
		cases[stringValue(r[0])] = Row{"case_id": r[0], "case_number": r[1], "court_name": r[2], "court_type": r[3], "classification": r[4], "registration_date": r[5], "source_url": r[6]}
		return nil
	}); err != nil {
		return err
	}
	canonical := map[string]string{}
	if err = g.db.Each(wanted+"SELECT source_id,case_id,kind,observed_at,origin,status,body_sha256 FROM source_status WHERE case_id IN(SELECT value FROM wanted) ORDER BY rowid", args, func(r []any) error {
		key := sourceKey(Row{"case_id": r[1], "kind": r[2], "observed_at": r[3], "origin": r[4], "status": r[5], "body_sha256": r[6]})
		if _, ok := canonical[key]; !ok {
			canonical[key] = stringValue(r[0])
		}
		return nil
	}); err != nil {
		return err
	}
	rows := map[string][]Row{}
	changedCases := map[string]bool{}
	for _, p := range prepared {
		if p.excluded {
			continue
		}
		if p.skipped {
			g.stats.Skipped++
			continue
		}
		if !g.reserve(p.id) {
			continue
		}
		if p.unchanged {
			g.stats.Unchanged++
			continue
		}
		n := p.result
		e := p.err
		if e == nil {
			e = validNormalized(n)
		}
		var merged Row
		if e == nil && n.Case != nil {
			merged, e = mergeCase(cases[n.CaseID], n.Case)
		}
		if e != nil {
			if strings.HasPrefix(e.Error(), "SQLite (") {
				return e
			}
			message := "ValueError: " + e.Error()
			rows["quality_events"] = append(rows["quality_events"], Row{"quality_id": Digest([]byte(p.id + "|" + p.path + "|input_rejected|" + message)), "case_id": p.id, "source_path": p.path, "code": "input_rejected", "message": message})
			g.stats.Rejected++
			continue
		}
		if merged != nil {
			cases[n.CaseID] = merged
			changedCases[n.CaseID] = true
		}
		sourceMap := map[string]string{}
		for _, source := range n.Sources {
			key := sourceKey(source)
			id, ok := canonical[key]
			if !ok {
				id = stringValue(source["source_id"])
				if id == "" {
					return errors.New("normalized source has no identifier")
				}
				canonical[key] = id
				rows["source_status"] = append(rows["source_status"], source)
			}
			sourceMap[stringValue(source["source_id"])] = id
		}
		for _, table := range EventTables {
			for _, row := range n.Events[table] {
				if table == "decision_dates" {
					decisionGuard(row, cases[n.CaseID]["registration_date"])
				}
				id, ok := sourceMap[stringValue(row["source_id"])]
				if !ok {
					return errors.New("normalized event has no source")
				}
				row["source_id"] = id
				row["row_id"] = Digest([]byte(id + "|" + table + "|" + stringValue(row["event_key"])))
				rows[table] = append(rows[table], row)
			}
		}
		rows["quality_events"] = append(rows["quality_events"], n.Quality...)
		rows["inputs"] = append(rows["inputs"], Row{"path": p.path, "sha256": p.sha, "version": Version, "processed_utc": utcNow()})
		g.stats.Processed++
	}
	changed := make([]string, 0, len(changedCases))
	for id := range changedCases {
		changed = append(changed, id)
	}
	sort.Strings(changed)
	for _, id := range changed {
		rows["cases"] = append(rows["cases"], cases[id])
	}
	for _, table := range append([]string{"cases", "source_status"}, append(EventTables, "quality_events", "inputs")...) {
		if err = g.bulkRows(table, rows[table], table == "cases" || table == "inputs"); err != nil {
			return fmt.Errorf("bulk %s: %w", table, err)
		}
	}
	return nil
}
