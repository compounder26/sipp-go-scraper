// Package offline implements the portable sipp-process-v2 normalization rules.
package offline

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/net/html"
	"golang.org/x/text/cases"
)

const Version = "sipp-process-v2"

// Keep a malformed archive member from exhausting a worker's memory. Normal
// publisher fragments are far smaller. This explicit native resource limit is
// reported as an integrity failure rather than silently accepting partial HTML.
const maxDecodedBody = 64 << 20

var Kinds = []string{"show_biaya_perkara", "show_riwayat_perkara", "show_jadwal_sidang", "show_penetapan", "show_putusan"}
var EventTables = []string{"cost_transactions", "history_events", "hearing_schedule", "judge_appointments", "first_hearing_settings", "decision_dates"}

type Row = map[string]any
type Normalized struct {
	Case    Row
	Sources []Row
	Events  map[string][]Row
	Quality []Row
	CaseID  string
}
type FragmentRow struct {
	Table string
	Row   Row
}

var jakarta = time.FixedZone("Asia/Jakarta", 7*60*60)
var fold = cases.Fold()
var dateISO = regexp.MustCompile(`\b(\d{4})-(\d{2})-(\d{2})\b`)
var dateWords = regexp.MustCompile(`\b(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})\b`)
var digits = regexp.MustCompile(`^\d+$`)
var clockTimes = regexp.MustCompile(`\b\d{1,2}:\d{2}(?::\d{2})?\b`)
var moneyPattern = regexp.MustCompile(`(?i)^(?:rp\.?\s*)?(-?\d[\d.,\s]*)$`)
var headingPattern = regexp.MustCompile(`(?i)^biaya(?: perkara)? tingkat (?:pertama|banding|kasasi|peninjauan kembali|pk)\s*:?$`)
var rolePattern = regexp.MustCompile(`(?i)hakim|ketua|anggota`)
var visibleTabs = regexp.MustCompile(`(?i)href\s*=\s*["'](#[^"']*tabs[^"']*)["']`)
var loadTabs = regexp.MustCompile(`\$\(\s*['"](#[^'"]+)['"]\s*\)\s*\.load\(\s*['"]([^'"]+)['"]`)
var showURL = regexp.MustCompile(`(?i)/(show_[a-z0-9_]+)(?:/|$)`)
var months = map[string]int{"jan": 1, "januari": 1, "feb": 2, "februari": 2, "mar": 3, "maret": 3, "apr": 4, "april": 4, "mei": 5, "may": 5, "jun": 6, "juni": 6, "jul": 7, "juli": 7, "agu": 8, "agustus": 8, "aug": 8, "sep": 9, "september": 9, "okt": 10, "oktober": 10, "oct": 10, "nov": 11, "november": 11, "des": 12, "desember": 12, "dec": 12}

func Digest(raw []byte) string       { v := sha256.Sum256(raw); return hex.EncodeToString(v[:]) }
func digestString(raw string) string { return Digest([]byte(raw)) }
func pyStr(v any) string {
	if v == nil {
		return "None"
	}
	switch x := v.(type) {
	case string:
		return x
	case bool:
		if x {
			return "True"
		}
		return "False"
	case json.Number:
		return string(x)
	}
	return fmt.Sprint(v)
}
func truth(v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	case json.Number:
		return x != "0" && x != "0.0"
	case float64:
		return x != 0
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	}
	return true
}
func textValue(v any) string {
	if !truth(v) {
		return ""
	}
	return strings.Join(strings.FieldsFunc(pyStr(v), func(r rune) bool { return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f }), " ")
}
func key(v any) string { return strings.TrimSpace(strings.TrimRight(fold.String(textValue(v)), ":")) }
func obj(v any) Row {
	if m, ok := v.(map[string]any); ok && m != nil {
		return m
	}
	return Row{}
}
func array(v any) []any {
	if a, ok := v.([]any); ok {
		return a
	}
	return nil
}
func first(a, b any) any {
	if truth(a) {
		return a
	}
	return b
}
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Instant follows Python's datetime.fromisoformat for receipt timestamps used by
// the archive. Naive timestamps and date-only cutoffs are Jakarta local time.
func Instant(v any) any {
	if !truth(v) {
		return nil
	}
	s := strings.ReplaceAll(strings.TrimFunc(pyStr(v), func(r rune) bool { return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f }), "Z", "+00:00")
	original := s
	if len(s) > 10 && s[10] != 'T' && s[10] != 't' && s[10] != ' ' { // Python accepts any single separator.
		s = s[:10] + "T" + s[11:]
	}
	layouts := []string{time.RFC3339Nano, "2006-01-02t15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02T15:04:05.999999999Z0700", "2006-01-02T15:04:05.999999999Z07", "2006-01-02T15:04Z07:00", "2006-01-02 15:04Z07:00", "2006-01-02T15Z07:00", "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02T15:04", "2006-01-02 15:04", "2006-01-02T15", "2006-01-02", "20060102"}
	// Python also accepts decimal commas in ISO times.
	s = strings.ReplaceAll(s, ",", ".")
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, s, jakarta); err == nil {
			_, offset := t.Zone()
			if t.Year() < 1 || t.Year() > 9999 || t.UTC().Year() < 1 || t.UTC().Year() > 9999 || offset <= -24*3600 || offset >= 24*3600 {
				continue
			}
			return t.UTC().Format("2006-01-02T15:04:05.000000+00:00")
		}
	}
	return instantExtended(original)
}
func LocalDay(v any) string {
	s, ok := Instant(v).(string)
	if !ok {
		return ""
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return ""
	}
	return t.In(jakarta).Format("2006-01-02")
}

func dates(v any) []string {
	if !truth(v) {
		return nil
	}
	s := pyStr(v)
	found := map[string]bool{}
	add := func(y, m, d int) {
		if y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 {
			return
		}
		t := time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC)
		if t.Year() == y && int(t.Month()) == m && t.Day() == d {
			found[t.Format("2006-01-02")] = true
		}
	}
	for _, m := range dateISO.FindAllStringSubmatch(s, -1) {
		y, _ := strconv.Atoi(m[1])
		mo, _ := strconv.Atoi(m[2])
		d, _ := strconv.Atoi(m[3])
		add(y, mo, d)
	}
	for _, m := range dateWords.FindAllStringSubmatch(s, -1) {
		d, _ := strconv.Atoi(m[1])
		y, _ := strconv.Atoi(m[3])
		if mo := months[strings.ToLower(m[2])]; mo != 0 {
			add(y, mo, d)
		}
	}
	out := make([]string, 0, len(found))
	for d := range found {
		out = append(out, d)
	}
	sort.Strings(out)
	return out
}
func oneDate(v any) any {
	d := dates(v)
	if len(d) == 1 {
		return d[0]
	}
	return nil
}
func rupiah(v any) any {
	raw := textValue(v)
	switch key(raw) {
	case "", "-", "--", "null", "none", "disamarkan", "belum dapat ditampilkan":
		return nil
	}
	m := moneyPattern.FindStringSubmatch(raw)
	if m == nil {
		return nil
	}
	n := strings.ReplaceAll(m[1], " ", "")
	if strings.Contains(n, ",") {
		n = strings.ReplaceAll(n, ".", "")
		n = strings.ReplaceAll(n, ",", ".")
	} else {
		n = strings.ReplaceAll(n, ".", "")
	}
	// Decimal accepts no more than one decimal mark and rejects residual whitespace.
	if strings.ContainsAny(n, "\t\r\n") || strings.Count(n, ".") > 1 {
		return nil
	}
	r, ok := new(big.Rat).SetString(n)
	if !ok || !r.IsInt() {
		return nil
	}
	if r.Num().IsInt64() {
		return r.Num().Int64()
	}
	return json.Number(r.Num().String())
}
func ledgerStage(v any) string {
	s := strings.ReplaceAll(key(v), "biaya perkara tingkat ", "biaya tingkat ")
	switch s {
	case "biaya tingkat pertama":
		return "first_instance"
	case "biaya tingkat banding":
		return "appeal"
	case "biaya tingkat kasasi":
		return "cassation"
	case "biaya tingkat peninjauan kembali", "biaya tingkat pk":
		return "review"
	}
	return "unknown"
}

type tableFrame struct {
	rows    [][]string
	row     []string
	cell    []string
	nested  bool
	heading any
	ledger  bool
}
type parsedTables struct {
	tables   [][][]string
	headings []any
	content  string
}

// parseHTML deliberately uses tokenization: DOM repair would invent/relocate
// rows that Python's HTMLParser does not see in malformed publisher fragments.
func parseHTML(raw []byte) parsedTables {
	var out parsedTables
	var stack []*tableFrame
	var words []string
	var pending any
	z := html.NewTokenizer(bytes.NewReader(bytes.ToValidUTF8(raw, []byte("\ufffd"))))
	start := func(tag string) {
		if tag == "table" {
			if len(stack) > 0 && stack[len(stack)-1].cell != nil {
				stack[len(stack)-1].nested = true
			}
			h := pending
			if !truth(h) && len(stack) > 0 {
				h = stack[len(stack)-1].heading
			}
			pending = nil
			stack = append(stack, &tableFrame{heading: h})
			return
		}
		if len(stack) == 0 {
			return
		}
		f := stack[len(stack)-1]
		switch tag {
		case "tr":
			f.row = []string{}
			f.cell = nil
			f.nested = false
		case "td", "th":
			f.cell = []string{}
		case "br":
			if f.cell != nil {
				f.cell = append(f.cell, " ")
			}
		}
	}
	end := func(tag string) {
		if len(stack) == 0 {
			return
		}
		f := stack[len(stack)-1]
		switch tag {
		case "td", "th":
			if f.cell != nil {
				if f.row != nil {
					f.row = append(f.row, textValue(strings.Join(f.cell, " ")))
				}
				f.cell = nil
			}
		case "tr":
			if len(f.row) > 0 && !f.nested {
				f.rows = append(f.rows, f.row)
				for _, c := range f.row {
					if key(c) == "tanggal transaksi" {
						f.ledger = true
					}
				}
			}
			f.row = nil
			f.cell = nil
			f.nested = false
		case "table":
			stack = stack[:len(stack)-1]
			out.tables = append(out.tables, f.rows)
			out.headings = append(out.headings, f.heading)
		}
	}
	for {
		tt := z.Next()
		if tt == html.ErrorToken {
			break
		}
		tok := z.Token()
		switch tt {
		case html.StartTagToken:
			start(tok.Data)
			// HTMLParser only treats script/style as raw text. In particular it
			// still reports tags inside textarea/title instead of DOM RCDATA.
			if tok.Data != "script" && tok.Data != "style" {
				z.NextIsNotRawText()
			}
		case html.SelfClosingTagToken:
			start(tok.Data)
			end(tok.Data)
			z.NextIsNotRawText()
		case html.EndTagToken:
			end(tok.Data)
		case html.TextToken:
			data := tok.Data
			words = append(words, data)
			inLedger := false
			for _, f := range stack {
				if f.ledger {
					inLedger = true
					break
				}
			}
			if !inLedger {
				h := textValue(data)
				if headingPattern.MatchString(h) {
					pending = h
				}
			}
			if len(stack) > 0 && stack[len(stack)-1].cell != nil {
				f := stack[len(stack)-1]
				f.cell = append(f.cell, data)
			}
		}
	}
	out.content = textValue(strings.Join(words, " "))
	return out
}

func numberedRows(t parsedTables, min int) [][]string {
	var best [][]string
	for _, tab := range t.tables {
		var rows [][]string
		for _, r := range tab {
			if len(r) >= min && digits.MatchString(textValue(r[0])) {
				rows = append(rows, r)
			}
		}
		if len(rows) > len(best) {
			best = rows
		}
	}
	return best
}
func rowNumber(s string) any {
	n, e := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if e != nil {
		return s
	}
	return n
}
func historyType(process string) string {
	s := key(process)
	has := func(v string) bool { return strings.Contains(s, v) }
	switch {
	case has("pendaftaran perkara"):
		return "case_registered"
	case has("penetapan") && (has("majelis") || has("hakim")):
		if has("kembali") {
			return "judge_reappointed"
		}
		return "judge_appointed"
	case has("penetapan") && has("sidang"):
		if has("kembali") {
			return "hearing_reset"
		}
		return "first_hearing_set"
	case has("sidang pertama"):
		return "first_hearing_scheduled"
	case has("pemberitahuan putusan"):
		return "judgment_notified"
	case has("minutasi"):
		return "case_minuted"
	case s == "putusan":
		return "judgment_recorded"
	case has("panitera"):
		return "clerk_appointed"
	case has("jurusita"):
		return "bailiff_appointed"
	}
	for _, w := range []string{"sidang", "persidangan", "pemeriksaan", "tuntutan", "replik", "duplik", "jawaban", "pembuktian", "kesimpulan"} {
		if has(w) {
			return "hearing_stage_recorded"
		}
	}
	return "other_procedural_event"
}
func transactionType(desc string, income, expense any) string {
	s := key(desc)
	if strings.Contains(s, "pengembalian") && strings.Contains(s, "panjar") {
		return "refund"
	}
	if strings.Contains(s, "panjar") && income != nil {
		for _, w := range []string{"tambahan", "tambah", "kedua"} {
			if strings.Contains(s, w) {
				return "deposit_topup"
			}
		}
		return "deposit"
	}
	if strings.Contains(s, "putusan") {
		return "judgment_related_expense"
	}
	if income != nil && expense != nil {
		return "mixed_transaction"
	}
	if income != nil {
		return "other_income"
	}
	if expense != nil {
		return "procedural_expense"
	}
	return "unparsed_amount"
}
func judgeRole(s string) string {
	s = key(s)
	if strings.Contains(s, "hakim tunggal") {
		return "single_judge"
	}
	if strings.Contains(s, "ketua") {
		return "chair"
	}
	if strings.Contains(s, "anggota") {
		return "member"
	}
	return "other_judge_role"
}

// ParseFragment exposes the pure HTML-to-event stage without source identities.
func ParseFragment(kind string, raw []byte, observation any) []FragmentRow {
	return parseFragment(kind, parseHTML(raw), observation)
}
func parseFragment(kind string, t parsedTables, observation any) []FragmentRow {
	result := []FragmentRow{}
	today := LocalDay(observation)
	add := func(table string, row Row) { result = append(result, FragmentRow{table, row}) }
	switch kind {
	case "show_biaya_perkara":
		for i, tab := range t.tables {
			heading := t.headings[i]
			stage := ledgerStage(heading)
			for _, c := range tab {
				if len(c) < 6 || !digits.MatchString(textValue(c[0])) {
					continue
				}
				day := oneDate(c[1])
				income, expense, balance := rupiah(c[3]), rupiah(c[4]), rupiah(c[5])
				flags := []string{}
				if stage == "unknown" {
					flags = append(flags, "ledger_stage_heading_missing_or_unrecognized")
				}
				if day == nil {
					flags = append(flags, "transaction_date_missing_or_multiple")
				}
				for j, v := range []any{income, expense, balance} {
					if textValue(c[j+3]) != "" && v == nil && key(c[j+3]) != "-" && key(c[j+3]) != "--" {
						flags = append(flags, []string{"income", "expense", "balance"}[j]+"_amount_unparsed")
					}
				}
				add("cost_transactions", Row{"table_index": i + 1, "ledger_stage": stage, "ledger_heading": heading, "row_number": rowNumber(c[0]), "transaction_date": day, "description": textValue(c[2]), "income_idr": income, "expense_idr": expense, "balance_idr": balance, "transaction_type": transactionType(c[2], income, expense), "quality_flags": flags})
			}
		}
	case "show_riwayat_perkara":
		for _, c := range numberedRows(t, 4) {
			day := oneDate(c[1])
			typ := historyType(strings.Join(c[3:], " "))
			future := day != nil && today != "" && day.(string) > today
			status := "recorded_event_occurrence_unverified"
			if typ == "first_hearing_scheduled" || future {
				status = "scheduled"
			}
			flags := []string{}
			if future {
				flags = append(flags, "future_at_observation")
			}
			if day == nil {
				flags = append(flags, "event_date_missing_or_multiple")
			}
			add("history_events", Row{"row_number": rowNumber(c[0]), "event_date": day, "phase": textValue(c[2]), "process": textValue(strings.Join(c[3:], " ")), "event_type": typ, "occurrence_status": status, "quality_flags": flags})
		}
	case "show_jadwal_sidang":
		for _, c := range numberedRows(t, 4) {
			day := oneDate(c[1])
			times := clockTimes.FindAllString(c[2], -1)
			var start, end any
			if len(times) > 0 {
				start = times[0]
			}
			if len(times) > 1 {
				end = times[1]
			}
			flags := []string{}
			if day == nil {
				flags = append(flags, "schedule_date_missing_or_multiple")
			}
			if day != nil && today != "" && day.(string) > today {
				flags = append(flags, "future_at_observation")
			}
			if len(dates(c[1])) > 1 {
				flags = append(flags, "date_range_requires_review")
			}
			var room, reason any
			if len(c) > 4 {
				room = textValue(c[4])
			}
			if len(c) > 5 {
				reason = textValue(c[5])
			}
			add("hearing_schedule", Row{"row_number": rowNumber(c[0]), "scheduled_date": day, "time_text": textValue(c[2]), "start_time": start, "end_time": end, "agenda": textValue(c[3]), "room_parties": room, "postponement_reason": reason, "occurrence_status": "scheduled_occurrence_unverified", "actual_date": nil, "quality_flags": flags})
		}
	case "show_penetapan":
		var judges, settings [][]string
		for _, tab := range t.tables {
			for i, c := range tab {
				if len(c) >= 4 && key(c[0]) == "tanggal penetapan" && strings.Contains(key(c[1]), "nama hakim") && key(c[2]) == "posisi" {
					var rows [][]string
					for _, r := range tab[i+1:] {
						if len(r) == len(c) && rolePattern.MatchString(r[2]) {
							rows = append(rows, r)
						}
					}
					if len(rows) > len(judges) {
						judges = rows
					}
				} else if len(c) == 2 && key(c[0]) == "tanggal penetapan" && key(c[1]) == "tanggal sidang pertama" {
					var rows [][]string
					for _, r := range tab[i+1:] {
						if len(r) == 2 && len(dates(r[0])) > 0 {
							rows = append(rows, r)
						}
					}
					if len(rows) > len(settings) {
						settings = rows
					}
				}
			}
		}
		for i, c := range judges {
			var active any
			switch key(c[len(c)-1]) {
			case "ya", "aktif", "true", "1":
				active = 1
			case "tidak", "nonaktif", "false", "0":
				active = 0
			}
			day := oneDate(c[0])
			flags := []string{}
			if day == nil {
				flags = append(flags, "appointment_date_missing_or_multiple")
			}
			add("judge_appointments", Row{"seat_ordinal": i + 1, "appointment_date": day, "role": judgeRole(c[2]), "active_at_observation": active, "quality_flags": flags})
		}
		for i, c := range settings {
			setting, scheduled := oneDate(c[0]), oneDate(c[1])
			flags := []string{}
			if setting == nil || scheduled == nil {
				flags = append(flags, "setting_or_schedule_date_missing_or_multiple")
			}
			if setting != nil && scheduled != nil && scheduled.(string) < setting.(string) {
				flags = append(flags, "schedule_before_setting")
			}
			add("first_hearing_settings", Row{"row_number": i + 1, "setting_date": setting, "scheduled_date": scheduled, "quality_flags": flags})
		}
	case "show_putusan":
		found := map[string]bool{}
		for _, tab := range t.tables {
			for _, c := range tab {
				if len(c) == 2 && key(c[0]) == "tanggal putusan" {
					for _, d := range dates(c[1]) {
						found[d] = true
					}
				}
			}
		}
		days := make([]string, 0, len(found))
		for d := range found {
			days = append(days, d)
		}
		sort.Strings(days)
		for _, day := range days {
			flags := []string{}
			if len(days) > 1 {
				flags = append(flags, "multiple_explicit_decision_dates")
			}
			add("decision_dates", Row{"decision_date": day, "label": "Tanggal Putusan", "eligible_date": 0, "quality_flags": flags})
		}
	}
	return result
}

func inferCourtType(name any) any {
	s := key(name)
	for _, r := range [][2]string{{"militer tinggi", "DILMILTI"}, {"militer", "DILMIL"}, {"tinggi tata usaha", "PTTUN"}, {"tata usaha", "PTUN"}, {"syar", "MS"}, {"agama", "PA"}, {"negeri", "PN"}} {
		if strings.Contains(s, r[0]) {
			return r[1]
		}
	}
	return nil
}

func resolvedPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	// Resolve existing ancestors too: the input/checkpoint path need not yet exist.
	var suffix []string
	current := abs
	for {
		resolved, e := resolveExistingPath(current)
		if e == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return resolved, nil
		}
		if !errors.Is(e, os.ErrNotExist) {
			return "", e
		}
		parent := filepath.Dir(current)
		if parent == current {
			return abs, nil
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}
func filesystemError(err error, path string) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("[Errno 2] No such file or directory: %s", pythonRepr(path))
	}
	if errors.Is(err, os.ErrPermission) {
		return fmt.Errorf("[Errno 13] Permission denied: %s", pythonRepr(path))
	}
	return err
}
func verifyBody(receipt Row, root string) ([]byte, string, error) {
	root, err := resolvedPath(root)
	if err != nil {
		return nil, "", err
	}
	return verifyBodyResolved(receipt, root)
}

// root is already canonical: NormalizeCase derives it from its resolved input.
func verifyBodyResolved(receipt Row, root string) ([]byte, string, error) {
	raw, _, err := readBodyResolved(receipt, root)
	if err != nil {
		return nil, "", err
	}
	sha := Digest(raw)
	if err := checkBodyReceipt(receipt, len(raw), sha); err != nil {
		return nil, "", err
	}
	return raw, sha, nil
}

// readBodyResolved validates the actual opened handle before reading it. The
// returned path belongs to that same handle, rather than a separately resolved
// filename that could identify a different object.
func readBodyResolved(receipt Row, root string) ([]byte, string, error) {
	if !truth(receipt["body_gzip"]) {
		return nil, "", errors.New("body_receipt_missing")
	}
	relPath := pyStr(receipt["body_gzip"])
	target := relPath
	if !filepath.IsAbs(target) {
		target = filepath.Join(root, target)
	}
	file, err := os.Open(target)
	if err != nil {
		resolved, e := resolvedPath(target)
		if e != nil {
			return nil, "", e
		}
		if !withinRoot(root, resolved) {
			return nil, "", errors.New("body_path_outside_source_root")
		}
		return nil, "", filesystemError(err, resolved)
	}
	defer file.Close()
	actual, err := openedFilePath(file, target)
	if err != nil {
		return nil, "", err
	}
	if !withinRoot(root, actual) {
		return nil, "", errors.New("body_path_outside_source_root")
	}
	compressed, err := io.ReadAll(file)
	if err != nil {
		return nil, "", filesystemError(err, actual)
	}
	raw, err := decodeGzip(compressed)
	if err != nil {
		return nil, "", err
	}
	return raw, actual, nil
}

// Receipt claims are checked on every use, including verified-object cache hits.
func checkBodyReceipt(receipt Row, decodedLen int, digest string) error {
	sha := first(receipt["decoded_body_sha256"], receipt["sha256"])
	if !truth(sha) || digest != pyStr(sha) {
		return errors.New("body_hash_mismatch")
	}
	if n := receipt["decoded_bytes"]; n != nil {
		expected := json.Number(strconv.Itoa(decodedLen))
		equal := false
		switch v := n.(type) {
		case json.Number:
			r1, ok1 := new(big.Rat).SetString(v.String())
			r2, _ := new(big.Rat).SetString(expected.String())
			equal = ok1 && r1.Cmp(r2) == 0
		case float64:
			equal = v == float64(decodedLen)
		case int:
			equal = v == decodedLen
		case bool:
			equal = (v && decodedLen == 1) || (!v && decodedLen == 0)
		}
		if !equal {
			return errors.New("body_length_mismatch")
		}
	}
	return nil
}

func withinRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func decodeGzip(compressed []byte) ([]byte, error) {
	// gzip.decompress accepts empty input, concatenated members, and zero padding
	// after each member. Multistream(false) lets us reproduce that padding rule.
	raw := []byte{}
	for len(compressed) > 0 {
		input := bytes.NewReader(compressed)
		reader, err := gzip.NewReader(input)
		if err != nil {
			if len(compressed) < 2 || compressed[0] != 0x1f || compressed[1] != 0x8b {
				limit := 2
				if len(compressed) < limit {
					limit = len(compressed)
				}
				return nil, fmt.Errorf("Not a gzipped file (%s)", pythonBytes(compressed[:limit]))
			}
			return nil, errors.New("Compressed file ended before the end-of-stream marker was reached")
		}
		reader.Multistream(false)
		part, err := io.ReadAll(io.LimitReader(reader, int64(maxDecodedBody-len(raw))+1))
		reader.Close()
		if len(part) > maxDecodedBody-len(raw) {
			return nil, errors.New("body_decoded_size_limit_exceeded")
		}
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, errors.New("Compressed file ended before the end-of-stream marker was reached")
			}
			if errors.Is(err, gzip.ErrChecksum) {
				consumed := len(compressed) - input.Len()
				if consumed >= 8 {
					trailer := compressed[consumed-8 : consumed]
					if crc32.ChecksumIEEE(part) == binary.LittleEndian.Uint32(trailer[:4]) {
						return nil, errors.New("Incorrect length of data produced")
					}
				}
				return nil, errors.New("CRC check failed")
			}
			return nil, err
		}
		raw = append(raw, part...)
		compressed = compressed[len(compressed)-input.Len():]
		compressed = bytes.TrimLeft(compressed, "\x00")
	}
	return raw, nil
}
func pythonBytes(b []byte) string {
	var s strings.Builder
	s.WriteString("b'")
	for _, c := range b {
		switch c {
		case '\\', '\'':
			s.WriteByte('\\')
			s.WriteByte(c)
		case '\n':
			s.WriteString(`\n`)
		case '\r':
			s.WriteString(`\r`)
		case '\t':
			s.WriteString(`\t`)
		default:
			if c < 32 || c >= 127 {
				fmt.Fprintf(&s, `\x%02x`, c)
			} else {
				s.WriteByte(c)
			}
		}
	}
	s.WriteByte('\'')
	return s.String()
}

func (n *Normalized) flag(caseID any, path, code, message string) {
	n.Quality = append(n.Quality, Row{"quality_id": digestString(pyStr(caseID) + "|" + path + "|" + code + "|" + message), "case_id": caseID, "source_path": path, "code": code, "message": message})
}
func (n *Normalized) addSource(kind string, observation any, origin, status, path string, receipt Row, sha any, count int, flags []string) (string, any) {
	observed := Instant(first(receipt["retrieved_utc"], observation))
	if flags == nil {
		flags = []string{}
	}
	if observed == nil {
		has := false
		for _, f := range flags {
			if f == "observation_time_missing" {
				has = true
			}
		}
		if !has {
			flags = append(flags, "observation_time_missing")
		}
	}
	for _, s := range n.Sources {
		if s["kind"] == kind && s["observed_at"] == observed && s["origin"] == origin && s["status"] == status && s["body_sha256"] == sha {
			return s["source_id"].(string), observed
		}
	}
	shaID := sha
	if !truth(shaID) {
		shaID = ""
	}
	sourceID := digestString(PythonJSON([]any{n.CaseID, kind, observed, origin, status, shaID, path}, true))
	n.Sources = append(n.Sources, Row{"source_id": sourceID, "case_id": n.CaseID, "kind": kind, "observed_at": observed, "origin": origin, "status": status, "source_url": receipt["url"], "body_sha256": sha, "source_path": path, "row_count": count, "quality_flags": PythonJSON(flags, true)})
	return sourceID, observed
}
func (n *Normalized) storeFragment(kind string, raw []byte, receipt Row, path, origin, sha string, observation any) {
	n.storeParsedFragment(kind, parseHTML(raw), receipt, path, origin, sha, observation)
}
func (n *Normalized) storeParsedFragment(kind string, t parsedTables, receipt Row, path, origin, sha string, observation any) {
	rows := parseFragment(kind, t, observation)
	status := "available"
	if len(rows) == 0 {
		switch {
		case strings.TrimSpace(t.content) == "":
			status = "empty_response"
		case strings.Contains(key(t.content), "data tidak ditemukan"):
			status = "no_data"
		default:
			status = "no_parsed_rows"
		}
	}
	flags := []string{}
	if kind == "show_penetapan" {
		has := false
		for _, r := range rows {
			if r.Table == "first_hearing_settings" {
				has = true
			}
		}
		if !has {
			flags = append(flags, "first_hearing_setting_section_missing_or_no_rows")
		}
	}
	sourceID, observed := n.addSource(kind, observation, origin, status, path, receipt, sha, len(rows), flags)
	occurrences := map[string]int{}
	for _, fr := range rows {
		row := fr.Row
		flags := row["quality_flags"].([]string)
		delete(row, "quality_flags")
		payload := PythonJSON(row, false)
		occKey := fr.Table + "\x00" + payload
		occurrences[occKey]++
		eventKey := digestString(n.CaseID + "|" + kind + "|" + fr.Table + "|" + payload + "|" + strconv.Itoa(occurrences[occKey]))
		row["row_id"] = digestString(sourceID + "|" + fr.Table + "|" + eventKey)
		row["event_key"] = eventKey
		row["source_id"] = sourceID
		row["case_id"] = n.CaseID
		row["observed_at"] = observed
		row["quality_flags"] = PythonJSON(flags, true)
		if fr.Table == "decision_dates" {
			day := row["decision_date"].(string)
			reg := n.Case["registration_date"]
			eligible := observed != nil && day != "" && (!truth(reg) || day >= pyStr(reg)) && day <= LocalDay(observed)
			if eligible {
				row["eligible_date"] = 1
			} else {
				row["eligible_date"] = 0
				row["quality_flags"] = PythonJSON(append(flags, "decision_date_outside_registration_observation_guard"), true)
			}
		}
		n.Events[fr.Table] = append(n.Events[fr.Table], row)
	}
}

// NormalizeCase verifies one archived or audit-live record and returns rows for
// an atomic writer transaction. Archive files and databases are never modified.
func NormalizeCase(path string, raw []byte, live bool) (Normalized, error) {
	return (*Normalizer)(nil).NormalizeCase(path, raw, live)
}

// NormalizeCase uses this normalizer's bounded, run-local verified-object cache.
// Use a new Normalizer for each ingestion of a stopped, immutable source archive.
func (normalizer *Normalizer) NormalizeCase(path string, raw []byte, live bool) (Normalized, error) {
	// Audit-live inputs do not share the stopped-archive lifetime contract.
	if live {
		normalizer = nil
	}
	n := Normalized{Events: map[string][]Row{}, Sources: []Row{}, Quality: []Row{}}
	for _, t := range EventTables {
		n.Events[t] = []Row{}
	}
	var record Row
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf})))
	dec.UseNumber()
	if err := dec.Decode(&record); err != nil {
		return n, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return n, errors.New("Extra data")
		}
		return n, err
	}
	return normalizer.normalizeCaseDecoded(path, record, live)
}

// Ingestion has already decoded the input to enforce registration scope. Reuse
// that exact immutable record instead of decoding every selected case twice.
// Standalone NormalizeCase retains its original decoder/error contract above.
func (normalizer *Normalizer) normalizeCaseDecoded(path string, record Row, live bool) (Normalized, error) {
	if live {
		normalizer = nil
	}
	n := Normalized{Events: map[string][]Row{}, Sources: []Row{}, Quality: []Row{}}
	for _, table := range EventTables {
		n.Events[table] = []Row{}
	}
	var err error
	path, err = resolvedPath(path)
	if err != nil {
		return n, err
	}
	root := filepath.Dir(filepath.Dir(path))
	if live && !truth(record["identity_verified"]) {
		n.flag(record["case_id"], path, "live_identity_unverified", "Audit live observation skipped")
		return n, nil
	}
	listing := obj(record["listing"])
	if live {
		listing = record
	}
	caseID, caseIDOK := listing["case_id"].(string)
	number, numberOK := listing["case_number"].(string)
	court := first(listing["court_name"], listing["court_key"])
	if !caseIDOK || !numberOK || caseID == "" || number == "" {
		return n, errors.New("case_identity_missing")
	}
	if truth(court) && pyStr(caseID) != digestString(pyStr(court)+"\x00"+pyStr(number)) {
		return n, errors.New("stable_case_identity_mismatch")
	}
	n.CaseID = pyStr(caseID)
	n.Case = Row{"case_id": caseID, "case_number": number, "court_name": court, "court_type": first(listing["court_type"], inferCourtType(court)), "classification": listing["classification"], "registration_date": first(listing["registration_date"], listing["register_date"]), "source_url": first(listing["source_url"], listing["detail_url"])}
	detail := obj(record["detail"])
	fragments := map[string]Row{}
	advertised := map[string]bool{}
	var observed any
	origin := "archive"
	mainVerified := false
	var mainSHA any
	if live {
		origin = "audit_live"
		var main Row
		for _, v := range array(record["fragments"]) {
			f := obj(v)
			if main == nil && f["kind"] == "detail" {
				main = f
			}
			fragments[pyStr(f["kind"])] = f
		}
		if main == nil {
			return n, errors.New("live_verified_main_receipt_missing")
		}
		body, e := normalizer.verifiedObject(obj(main["receipt"]), root)
		if e != nil {
			return n, e
		}
		if !strings.Contains(body.parsed.content, pyStr(number)) {
			return n, errors.New("live_main_identity_not_found")
		}
		observed = first(record["finished_utc"], record["started_utc"])
		for _, v := range array(record["tabs"]) {
			advertised[pyStr(obj(v)["kind"])] = true
		}
		mainVerified = true
	} else {
		detailID, detailIDOK := detail["case_id"].(string)
		detailNumber, detailNumberOK := detail["case_number"].(string)
		if len(detail) > 0 && (!detailIDOK || !detailNumberOK || detailID != caseID || detailNumber != number) {
			return n, errors.New("detail_identity_mismatch")
		}
		observed = detail["retrieved_utc"]
		for _, v := range array(detail["skipped_tab_kinds"]) {
			advertised[pyStr(v)] = true
		}
		for _, v := range array(detail["fragments"]) {
			f := obj(v)
			k := pyStr(f["kind"])
			fragments[k] = f
			advertised[k] = true
		}
		body, e := normalizer.verifiedObject(obj(detail["detail_receipt"]), root)
		if e == nil && !strings.Contains(body.parsed.content, pyStr(number)) {
			e = errors.New("main_detail_identity_not_found")
		}
		if e == nil {
			mainVerified = true
			mainSHA = body.sha
			visible := map[string]bool{}
			s := string(bytes.ToValidUTF8(body.raw, []byte("\ufffd")))
			for _, m := range visibleTabs.FindAllStringSubmatch(s, -1) {
				visible[m[1]] = true
			}
			for _, m := range loadTabs.FindAllStringSubmatch(s, -1) {
				if visible[m[1]] {
					if k := showURL.FindStringSubmatch(m[2]); len(k) > 1 {
						advertised[strings.ToLower(k[1])] = true
					}
				}
			}
		} else if len(detail) > 0 {
			n.flag(caseID, path, "main_detail_validation_failed", e.Error())
		}
	}
	for _, kind := range Kinds {
		fragment := fragments[kind]
		if len(fragment) == 0 {
			status := "main_detail_unavailable"
			if live || mainVerified {
				status = "not_advertised"
			}
			if advertised[kind] {
				status = "not_collected"
			}
			n.addSource(kind, observed, origin, status, path, Row{}, mainSHA, 0, nil)
			continue
		}
		receipt := obj(fragment["receipt"])
		httpOK := false
		switch status := receipt["status"].(type) {
		case json.Number:
			httpOK = status == "200" || status == "200.0"
		case float64:
			httpOK = status == 200
		case int:
			httpOK = status == 200
		}
		if !httpOK {
			var flags []string
			if !live {
				flags = []string{"http_status_" + pyStr(receipt["status"])}
			}
			n.addSource(kind, observed, origin, "access_error", path, receipt, nil, 0, flags)
			continue
		}
		var body *verifiedObject
		var e error
		if !mainVerified {
			e = errors.New("main_detail_not_verified")
		} else {
			body, e = normalizer.verifiedObject(receipt, root)
		}
		if e == nil {
			n.storeParsedFragment(kind, body.parsed, receipt, path, origin, body.sha, observed)
		} else {
			n.addSource(kind, observed, origin, "integrity_error", path, receipt, nil, 0, []string{e.Error()})
			code := "fragment_validation_failed"
			if live {
				code = "live_fragment_validation_failed"
			}
			n.flag(caseID, path, code, kind+":"+e.Error())
		}
	}
	return n, nil
}
