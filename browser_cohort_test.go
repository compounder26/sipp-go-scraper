package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type cohortArchiveFixture struct {
	store   *Store
	court   Court
	cfg     Config
	summary Summary
	form    BrowserEvidence
}

const cohortTestForm = `<form method="post" action="/list_perkara/search_detail"><select name="tgl_pendaftaran_select"><option value="1" selected>Sama</option><option value="6">Antara</option></select><input name="from_tgl_pendaftaran"><input name="to_tgl_pendaftaran"><select name="no_perkara_select"><option value="1">Sama Dengan</option></select><input name="no_perkara"><input type="hidden" name="enc" value="token"><input type="submit" name="cari" value="Cari"></form>`

func TestCohortSubmissionSecureUpgrade(t *testing.T) {
	c := Court{Name: "PENGADILAN AGAMA TEST", URL: "https://sipp.pa-test.go.id/"}
	published := "http://sipp.pa-test.go.id/list_perkara/search_detail"
	form := strings.Replace(cohortTestForm, `action="/list_perkara/search_detail"`, `action="`+published+`"`, 1)
	doc, err := parseDocument([]byte(form), "text/html; charset=utf-8")
	if err != nil {
		t.Fatal(err)
	}
	p := Page{URL: c.URL + "search/form", Doc: doc, Body: []byte(form)}
	_, data, err := filterForm(p, "2026-01-01", "2026-10-07")
	if err != nil {
		t.Fatal(err)
	}
	secure := "https://sipp.pa-test.go.id/list_perkara/search_detail"
	if err := cohortSubmission(p, c, "2026-01-01", "2026-10-07", secure, data); err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []string{"https://other.go.id/list_perkara/search_detail", secure + "?extra=1", secure + "/other", "ftp://sipp.pa-test.go.id/list_perkara/search_detail"} {
		if cohortSubmission(p, c, "2026-01-01", "2026-10-07", wrong, data) == nil {
			t.Fatalf("accepted changed action: %s", wrong)
		}
	}
	data["from_tgl_pendaftaran"] = []string{"02/01/2026"}
	if cohortSubmission(p, c, "2026-01-01", "2026-10-07", secure, data) == nil {
		t.Fatal("accepted changed registration date")
	}
	// An HTTPS action may never be downgraded to HTTP.
	form = strings.Replace(form, published, secure, 1)
	p.Doc, err = parseDocument([]byte(form), "text/html; charset=utf-8")
	if err != nil {
		t.Fatal(err)
	}
	_, data, _ = filterForm(p, "2026-01-01", "2026-10-07")
	if cohortSubmission(p, c, "2026-01-01", "2026-10-07", published, data) == nil {
		t.Fatal("accepted TLS downgrade")
	}
}

func cohortTestListing(total int, dates ...string) string {
	var rows strings.Builder
	for i, date := range dates {
		fmt.Fprintf(&rows, `<tr><td>%d</td><td>%d/Pdt.G/2026/PA.Test</td><td>%s</td><td>Cerai</td><td>Disamarkan</td><td>Persidangan</td><td>1 Hari</td><td><a href="/show_detil/%d">Detil</a></td></tr>`, i+1, i+1, date, i+1)
	}
	return fmt.Sprintf(`<h1>PENGADILAN AGAMA TEST</h1><script>var totalPage=%d;</script><table>%s</table>`, total, rows.String())
}

func (f *cohortArchiveFixture) evidence(t *testing.T, url, body string) BrowserEvidence {
	t.Helper()
	file := filepath.Join(f.store.Dir, hash([]byte(body))+".html")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return BrowserEvidence{URL: url, File: file, SHA: hash([]byte(body)), Kind: "rendered_browser_dom", Status: 200, Retrieved: "2026-10-12T00:00:00Z"}
}

func (f *cohortArchiveFixture) control(t *testing.T, kind, body, from, to string, formReceipt Receipt) Receipt {
	t.Helper()
	action := f.court.URL + "list_perkara/search_detail"
	q := archiveRequest{Op: "cohort_control", Directory: f.store.Dir, Court: f.court, From: from, To: to, Run: f.summary.Run, ControlKind: kind,
		Bundle: BrowserBundle{Listing: f.evidence(t, action, body)}}
	if kind != "ending_registry" {
		p, err := browserPage(f.form)
		if err != nil {
			t.Fatal(err)
		}
		q.RequestAction, q.RequestData, err = filterForm(p, from, to)
		if err != nil {
			t.Fatal(err)
		}
		q.RequestData["cari"] = []string{"Cari"}
		q.FormReceipt = &formReceipt
	}
	v, err := archiveOperation(q)
	if err != nil {
		t.Fatal(err)
	}
	return v.(map[string]any)["receipt"].(Receipt)
}

func makeCohortArchive(t *testing.T, mode string) *cohortArchiveFixture {
	t.Helper()
	dir := t.TempDir()
	s, err := newStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	f := &cohortArchiveFixture{store: s, court: Court{Name: "PENGADILAN AGAMA TEST", URL: "https://sipp.pa-test.go.id/"}, cfg: Config{From: "2026-01-01", To: "2026-10-07", Profile: "survival"}}
	f.form = f.evidence(t, f.court.URL+"search/form", cohortTestForm)
	formOp, err := archiveOperation(archiveRequest{Op: "filter_form", Directory: dir, Court: f.court, From: f.cfg.From, To: f.cfg.To, Bundle: BrowserBundle{Listing: f.form}})
	if err != nil {
		t.Fatal(err)
	}
	formReceipt := formOp.(map[string]any)["receipt"].(Receipt)
	start, pages, registryListed := 6, 3, 2
	listingBody := cohortTestListing(start, "02 Jan 2026", "02 Jan 2025")
	if mode == browserFilteredCensus {
		start, pages, registryListed = 1, 1, 1
		listingBody = cohortTestListing(start, "02 Jan 2026")
	}
	f.summary = Summary{Name: f.court.Name, Endpoint: f.court.URL, From: f.cfg.From, To: f.cfg.To, Profile: "survival", Run: "browser_fixture", StartTotal: &start, EndTotal: &start,
		ScopeComplete: true, SurvivalComplete: true, ListingComplete: true, Status: "public_scope_archived", Complete: 1, Listed: 1, RegistryListed: registryListed, Pages: pages, PagesFetched: 1}
	p, err := browserPage(f.evidence(t, f.court.URL, listingBody))
	if err != nil {
		t.Fatal(err)
	}
	lp, err := parseRegistry(p, f.court)
	if err != nil {
		t.Fatal(err)
	}
	r := p.Receipt
	r.Method = "BROWSER"
	if err := s.save(p.Body, &r); err != nil {
		t.Fatal(err)
	}
	lp.Number, lp.Page.Receipt = 1, r
	for i := range lp.Rows {
		lp.Rows[i].SourcePage = 1
	}
	if err := s.page(lp, f.summary.Run); err != nil {
		t.Fatal(err)
	}
	detailReceipt := Receipt{URL: f.court.URL + "show_detil/1", Method: "BROWSER"}
	if err := s.save([]byte("saved case body"), &detailReceipt); err != nil {
		t.Fatal(err)
	}
	row := lp.Rows[0]
	if err := s.putCase(CaseRecord{Listing: row, ScopeComplete: true, Detail: &Detail{Number: row.Number, ID: row.ID, Profile: survivalPolicy, SurvivalComplete: true, AttachmentScope: "not_requested", Receipt: detailReceipt}}); err != nil {
		t.Fatal(err)
	}
	proof := &BrowserCohortProof{Version: 1, Mode: mode, TargetTotal: 1, FilterForm: formReceipt}
	proof.EmptyFilter = f.control(t, "empty", cohortTestListing(0), "2100-01-01", "2100-01-02", formReceipt)
	proof.StartFilter = f.control(t, "start", cohortTestListing(1, "02 Jan 2026"), f.cfg.From, f.cfg.To, formReceipt)
	proof.EndFilter = f.control(t, "end", cohortTestListing(1, "02 Jan 2026"), f.cfg.From, f.cfg.To, formReceipt)
	if mode == browserFilteredCensus {
		proof.EndListing = proof.EndFilter
	} else {
		proof.EndListing = f.control(t, "ending_registry", listingBody, f.cfg.From, f.cfg.To, formReceipt)
	}
	f.summary.CohortProof = proof
	return f
}

func cloneCohortSummary(t *testing.T, s Summary) Summary {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var out Summary
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestBrowserCohortCensusCompletesAndCanBeReused(t *testing.T) {
	for _, mode := range []string{browserFilteredCensus, browserRegistryPrefixCensus} {
		t.Run(mode, func(t *testing.T) {
			f := makeCohortArchive(t, mode)
			if _, err := f.store.validateCompletedSummary(f.summary, f.court, f.cfg); err != nil {
				t.Fatal("valid independently controlled cohort rejected", err)
			}
			if err := atomicJSON(filepath.Join(f.store.Dir, "latest_summary.json"), f.summary); err != nil {
				t.Fatal(err)
			}
			if _, err := f.store.completedCourt(f.court, f.cfg); err != nil {
				t.Fatal("complete cohort cannot be reused offline", err)
			}
			row := Listing{Court: f.court.Name, Number: "1/Pdt.G/2026/PA.Test", Date: "2026-01-02"}
			row.ID = hash([]byte(f.court.Name + "\x00" + row.Number))
			result, err := archiveOperation(archiveRequest{Op: "ready", Directory: f.store.Dir, Court: f.court, From: f.cfg.From, To: f.cfg.To, Row: row})
			if err != nil || result.(map[string]any)["ready"] != true {
				t.Fatal("completed case was not reusable", result, err)
			}
			if err := os.WriteFile(filepath.Join(f.store.Dir, "cases", row.ID+".json"), []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := f.store.completedCourt(f.court, f.cfg); err == nil {
				t.Fatal("corrupt completed case was skipped")
			}
		})
	}
}

func TestBrowserCohortCensusRejectsUnsupportedProofs(t *testing.T) {
	f := makeCohortArchive(t, browserRegistryPrefixCensus)
	for name, damage := range map[string]func(*Summary){
		"missing proof":              func(s *Summary) { s.CohortProof = nil },
		"wrong version":              func(s *Summary) { s.CohortProof.Version = 2 },
		"order assumption":           func(s *Summary) { s.CohortProof.Mode = "descending_dates" },
		"late 2026 case not counted": func(s *Summary) { s.CohortProof.TargetTotal = 2 },
		"empty control damaged":      func(s *Summary) { s.CohortProof.EmptyFilter.SHA = strings.Repeat("0", 64) },
		"ending registry damaged":    func(s *Summary) { s.CohortProof.EndListing.SHA = strings.Repeat("0", 64) },
		"form proof damaged":         func(s *Summary) { s.CohortProof.FilterForm.SHA = strings.Repeat("0", 64) },
		"ignored registration filter": func(s *Summary) {
			s.CohortProof.StartFilter.BrowserRequestData["tgl_pendaftaran_select"] = []string{"1"}
		},
		"wrong date scope": func(s *Summary) {
			s.CohortProof.EndFilter.BrowserRequestData["to_tgl_pendaftaran"] = []string{"06/10/2026"}
		},
		"unknown filter parameter": func(s *Summary) { s.CohortProof.StartFilter.BrowserRequestData["case_category"] = []string{"Cerai"} },
		"wrong submitted action": func(s *Summary) {
			s.CohortProof.StartFilter.BrowserRequestAction = "https://sipp.pa-test.go.id/another/search"
		},
		"missing control form":     func(s *Summary) { s.CohortProof.EndFilter.BrowserFormReceipt = nil },
		"missing prefix page":      func(s *Summary) { s.PagesFetched = 2 },
		"wrong page geometry":      func(s *Summary) { s.Pages = 4 },
		"wrong registry row count": func(s *Summary) { s.RegistryListed = 3 },
	} {
		t.Run(name, func(t *testing.T) {
			summary := cloneCohortSummary(t, f.summary)
			damage(&summary)
			if _, err := f.store.validateCompletedSummary(summary, f.court, f.cfg); err == nil {
				t.Fatal("damaged cohort proof incorrectly marked complete")
			}
		})
	}
}

func TestBrowserCohortControlRejectsAdditionalSearchConstraints(t *testing.T) {
	f := makeCohortArchive(t, browserRegistryPrefixCensus)
	for name, form := range map[string]string{
		"case number":         strings.Replace(cohortTestForm, `<input name="no_perkara">`, `<input name="no_perkara" value="1/Pdt.G">`, 1),
		"case category":       strings.Replace(cohortTestForm, `</form>`, `<select name="jenis_perkara"><option value="7" selected>Cerai</option></select></form>`, 1),
		"unpaired comparator": strings.Replace(cohortTestForm, `</form>`, `<select name="jenis_select"><option value="7" selected>Cerai</option></select></form>`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := archiveOperation(archiveRequest{Op: "filter_form", Directory: f.store.Dir, Court: f.court, From: f.cfg.From, To: f.cfg.To,
				Bundle: BrowserBundle{Listing: f.evidence(t, f.court.URL+"search/form", form)}})
			if err == nil {
				t.Fatal("narrower search accepted as entire registration cohort")
			}
		})
	}
}

func TestBrowserCohortValidationReparsesSavedListingBody(t *testing.T) {
	f := makeCohortArchive(t, browserRegistryPrefixCensus)
	// The real browser writer closes its journal before a subsequent local
	// preflight. Match that lifecycle before replacing its JSONL on Windows.
	f.store.close()
	file := filepath.Join(f.store.Dir, "listing_pages.jsonl")
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var page map[string]any
	if err := json.Unmarshal(b, &page); err != nil {
		t.Fatal(err)
	}
	rows := page["rows"].([]any)
	rows[0].(map[string]any)["classification"] = "Forged source value"
	changed, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicBytes(file, append(changed, '\n')); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.validateCompletedSummary(f.summary, f.court, f.cfg); err == nil {
		t.Fatal("listing rows disagreeing with archived HTML were accepted")
	}
}

func TestBrowserCohortFormRecognizesObservedBlankDefaults(t *testing.T) {
	// Actual PA forms publish blank -1 first options without a selected
	// attribute and use these legacy comparison/date names.
	blankFields := `<select name="id_alur_perkara"><option value="-1"></option><option value="15">Perdata Gugatan</option></select>
<select name="klasifikasi_perkara"><option value="-1"></option><option value="347">Cerai Gugat</option></select>
<select name="hakim"><option value="-1"></option><option value="1">Hakim Contoh</option></select>
<select name="panitera"><option value="-1"></option><option value="1">Panitera Contoh</option></select>
<select name="sidang_keliling"><option value="-1"></option><option value="Y">Ya</option><option value="T">Tidak</option></select>
<select name="putusan_select"><option value="1" selected>Sama Dengan</option><option value="6">Antara</option></select><input name="from_tgl_putusan"><input name="to_tgl_putusan">
<select name="minutasi_select"><option value="1" selected>Sama Dengan</option><option value="6">Antara</option></select><input name="from_tgl_minutasi"><input name="to_tgl_minutasi">
<select name="proses_select"><option value="1">Sama Dengan</option><option value="8">Memiliki</option></select>
<select name="id_proses"><option value="-1"></option><option value="10">Pendaftaran Perkara</option></select>`
	body := strings.Replace(cohortTestForm, `</form>`, blankFields+`</form>`, 1)
	base := "https://sipp.pa-test.go.id/"
	c := Court{Name: "PENGADILAN AGAMA TEST", URL: base}
	parse := func(t *testing.T, body string) (Page, map[string][]string, string) {
		t.Helper()
		doc, err := parseDocument([]byte(body), "text/html; charset=utf-8")
		if err != nil {
			t.Fatal(err)
		}
		p := Page{URL: base + "search/form", Body: []byte(body), Doc: doc}
		action, data, err := filterForm(p, "2026-01-01", "2026-10-07")
		if err != nil {
			t.Fatal(err)
		}
		return p, data, action
	}
	p, data, action := parse(t, body)
	if data["id_alur_perkara"][0] != "-1" || data["id_proses"][0] != "-1" {
		t.Fatal("first option default was not preserved", data)
	}
	if err := unrestrictedCohortForm(p, data); err != nil {
		t.Fatal("neutral public SIPP form was rejected", err)
	}
	if err := cohortSubmission(p, c, "2026-01-01", "2026-10-07", action, data); err != nil {
		t.Fatal("native default submission rejected", err)
	}
	for name, changed := range map[string]string{
		"selected case flow": strings.Replace(body, `<option value="15">Perdata Gugatan`, `<option value="15" selected>Perdata Gugatan`, 1),
		"selected process":   strings.Replace(body, `<option value="10">Pendaftaran Perkara`, `<option value="10" selected>Pendaftaran Perkara`, 1),
		"decision date":      strings.Replace(body, `<input name="from_tgl_putusan">`, `<input name="from_tgl_putusan" value="01/01/2026">`, 1),
		"labelled sentinel":  strings.Replace(body, `<option value="-1"></option>`, `<option value="-1">Restricted category</option>`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			page, data, _ := parse(t, changed)
			if err := unrestrictedCohortForm(page, data); err == nil {
				t.Fatal("restricted form accepted as neutral")
			}
		})
	}
}
