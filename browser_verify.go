package main

// The browser owns navigation and collection. This offline entry point applies
// the same identity, case binding, date and survival rules to its saved evidence.
import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

type BrowserEvidence struct {
	URL       string `json:"url"`
	File      string `json:"file"`
	SHA       string `json:"sha256"`
	Kind      string `json:"evidence_kind"`
	Status    int    `json:"status"`
	Retrieved string `json:"retrieved_utc"`
}
type BrowserBundle struct {
	Profile   string                     `json:"profile,omitempty"`
	Court     Court                      `json:"court"`
	From      string                     `json:"from"`
	To        string                     `json:"to"`
	Number    string                     `json:"case_number"`
	Listing   BrowserEvidence            `json:"listing"`
	Detail    *BrowserEvidence           `json:"detail,omitempty"`
	Fragments map[string]BrowserEvidence `json:"fragments"`
}

func browserPage(v BrowserEvidence) (Page, error) {
	return browserPageWithEmpty(v, false)
}
func browserPageWithEmpty(v BrowserEvidence, allowEmpty bool) (Page, error) {
	b, err := os.ReadFile(v.File)
	if err != nil {
		return Page{}, err
	}
	if len(b) > 50_000_000 || hash(b) != v.SHA {
		return Page{}, fmt.Errorf("browser_evidence_hash_or_size_mismatch")
	}
	if v.Kind != "rendered_browser_dom" && v.Kind != "browser_http_response" {
		return Page{}, fmt.Errorf("browser_evidence_kind_unrecognized")
	}
	if v.Kind == "browser_http_response" && (v.Status < 200 || v.Status >= 300) {
		return Page{}, fmt.Errorf("browser_response_http_%d", v.Status)
	}
	if strings.TrimSpace(string(b)) == "" && !allowEmpty {
		return Page{}, fmt.Errorf("browser_empty_body")
	}
	doc, err := parseDocument(b, "text/html; charset=utf-8")
	if err == nil {
		lower := strings.ToLower(string(b))
		for _, marker := range []string{"challenges.cloudflare.com", "cf-chl-", "verify you are human", "verifikasi pengunjung", "verifikasi keamanan", "bot verification", "performing security verification", "just a moment..."} {
			if strings.Contains(lower, marker) {
				return Page{}, fmt.Errorf("visitor_verification_challenge")
			}
		}
		for _, n := range nodes(doc, "") {
			if n.Data == "input" && strings.EqualFold(attr(n, "type"), "password") {
				return Page{}, fmt.Errorf("authentication_form_returned")
			}
			if n.Data == "h1" || n.Data == "h2" || n.Data == "title" {
				label := strings.ToLower(content(n))
				if label == "database error" || label == "a database error occurred" || strings.Contains(label, "error was encountered") || label == "an uncaught exception was encountered" {
					return Page{}, fmt.Errorf("application_error_page_returned")
				}
			}
		}
	}
	return Page{URL: v.URL, Body: b, Doc: doc, Receipt: Receipt{URL: v.URL, SHA: v.SHA, Retrieved: v.Retrieved, Status: v.Status}}, err
}

func verifyBrowserBundle(b BrowserBundle) (map[string]any, error) {
	profile := b.Profile
	if profile == "" {
		profile = "survival"
	}
	if !reducedProfile(profile) {
		return nil, fmt.Errorf("browser_unknown_profile")
	}
	_, fromErr := time.Parse("2006-01-02", b.From)
	_, toErr := time.Parse("2006-01-02", b.To)
	if fromErr != nil || toErr != nil || b.From > b.To {
		return nil, fmt.Errorf("browser_invalid_date_scope")
	}
	p, err := browserPage(b.Listing)
	if err != nil {
		return nil, err
	}
	if err = identity(p, b.Court); err != nil {
		return nil, err
	}
	lp, err := parseRegistry(p, b.Court)
	if err != nil {
		return nil, err
	}
	if lp.Rows == nil {
		lp.Rows = []Listing{}
	}
	out := map[string]any{"listing_rows": lp.Rows, "reported_total": lp.Total, "pagination_prefix": lp.Prefix, "pagination_suffix": lp.Suffix, "survival_verified": false, "process_verified": false, "profile_verified": false, "required_fragments": []Fragment{}}
	if b.Detail == nil {
		return out, nil
	}
	var row Listing
	found := false
	for _, r := range lp.Rows {
		if r.Number == b.Number {
			row = r
			found = true
		}
	}
	if !found || row.Date < b.From || row.Date > b.To {
		return nil, fmt.Errorf("browser_case_not_in_observed_date_cohort")
	}
	p, err = browserPage(*b.Detail)
	if err != nil {
		return nil, err
	}
	if err = identity(p, b.Court); err != nil {
		return nil, err
	}
	available, visible, err := caseFragments(p, row.Number)
	if err != nil {
		return nil, err
	}
	d := &Detail{Profile: profilePolicy(profile), Number: row.Number, ID: row.ID, Retrieved: b.Detail.Retrieved, Receipt: p.Receipt, AttachmentScope: "not_requested", Attachments: []Receipt{}, Tables: parseTables(p.Doc), Visible: visible, Fragments: []Fragment{}}
	required := []Fragment{}
	history := false
	for _, f := range available {
		if profileCoreTab(profile, f.Kind) {
			required = append(required, f)
		}
		if f.Kind == "show_riwayat_perkara" {
			history = true
		}
	}
	if !history {
		return nil, fmt.Errorf("survival_history_tab_not_observed")
	}
	missing := []Fragment{}
	read := func(f Fragment) error {
		v, ok := b.Fragments[f.URL]
		if !ok {
			missing = append(missing, f)
			return nil
		}
		if v.Kind != "browser_http_response" || v.URL != f.URL {
			return fmt.Errorf("browser_fragment_source_binding_mismatch")
		}
		allowEmpty := profile == "process" && f.Kind == "show_biaya_perkara"
		tab, e := browserPageWithEmpty(v, allowEmpty)
		if e != nil {
			return e
		}
		f.Tables = parseTables(tab.Doc)
		if allowEmpty {
			f.ContentState, e = processCostContentState(tab)
			if e != nil {
				return e
			}
		}
		// Reject navigation/challenge/error documents masquerading as fragments.
		if len(f.Tables) == 0 && f.ContentState != "observed_empty" {
			return fmt.Errorf("browser_fragment_tables_missing:%s", f.Kind)
		}
		for _, table := range f.Tables {
			for _, r := range table {
				if len(r.Cells) > 1 && strings.TrimSpace(strings.TrimSuffix(strings.ToLower(r.Cells[0]), ":")) == "nomor perkara" && r.Cells[len(r.Cells)-1] != row.Number {
					return fmt.Errorf("case_tab_number_mismatch:%s", f.Kind)
				}
			}
		}
		f.Receipt = tab.Receipt
		d.Fragments = append(d.Fragments, f)
		return nil
	}
	for _, f := range required {
		if err = read(f); err != nil {
			return nil, err
		}
	}
	if len(missing) == 0 {
		d.FallbackReason = terminationFallback(row, d)
		for _, f := range available {
			if !profileCoreTab(profile, f.Kind) && fallbackTab(f.Kind) && d.FallbackReason != "" {
				required = append(required, f)
				if err = read(f); err != nil {
					return nil, err
				}
			}
		}
	}
	for _, f := range required {
		d.RequiredURLs = append(d.RequiredURLs, f.URL)
	}
	d.SurvivalComplete = profile == "survival" && len(missing) == 0
	d.ProcessComplete = profile == "process" && len(missing) == 0
	out["required_fragments"] = missing
	out["survival_verified"] = d.SurvivalComplete
	out["process_verified"] = d.ProcessComplete
	out["profile_verified"] = len(missing) == 0
	out["case_record"] = CaseRecord{Listing: row, Detail: d, ScopeComplete: len(missing) == 0}
	return out, nil
}

func browserVerifyCommand() int {
	var b BrowserBundle
	err := json.NewDecoder(os.Stdin).Decode(&b)
	var out map[string]any
	if err == nil {
		out, err = verifyBrowserBundle(b)
	}
	if err != nil {
		_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"error": err.Error(), "survival_verified": false})
		return 2
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
	return 0
}
