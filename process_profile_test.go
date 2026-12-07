package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProcessProfileRequiresNewTabsAndKeepsEmptyCostEvidence(t *testing.T) {
	f, server := fakeServer(t)
	f.extraTabs = true
	f.processTabs = true
	empty := ""
	f.costBody = &empty
	dir := t.TempDir()
	survival := func(c *Config) { c.Profile = "survival"; c.Attachments = false }
	report, _ := testRun(t, server, dir, "legacy", survival)
	if report["complete_selected_scope"] != true {
		t.Fatal(jsonString(report))
	}
	process := func(c *Config) { c.Profile = "process"; c.Attachments = false }
	report, _ = testRun(t, server, dir, "expanded", process)
	if report["complete_case_details"] != 3 || report["reused_case_details"] != 0 || report["complete_selected_scope"] != true {
		t.Fatal(jsonString(report))
	}
	files, _ := filepath.Glob(filepath.Join(dir, "courts", "*", "cases", "*.json"))
	for _, file := range files {
		store := &Store{Dir: filepath.Dir(filepath.Dir(file))}
		r, err := store.loadCase(strings.TrimSuffix(filepath.Base(file), ".json"))
		if err != nil {
			t.Fatal(err)
		}
		if !recordReady(r, "process") || recordReady(r, "survival") || recordReady(r, "full") || r.Detail.SurvivalComplete {
			t.Fatal("profile completeness conflated")
		}
		if len(r.Detail.Fragments) != 5 {
			t.Fatalf("required tab omitted: %v", r.Detail.Fragments)
		}
		for _, tab := range r.Detail.Fragments {
			if tab.Kind == "show_biaya_perkara" {
				if tab.ContentState != "observed_empty" || tab.Receipt.Bytes != 0 {
					t.Fatal("blank cost source lost")
				}
				if _, err = store.body(tab.Receipt); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err = store.verify(r.Detail); err != nil {
			t.Fatal(err)
		}
		damaged := *r.Detail
		damaged.Fragments = append([]Fragment{}, r.Detail.Fragments[1:]...)
		if store.verify(&damaged) == nil {
			t.Fatal("missing required process tab reused")
		}
	}
	report, _ = testRun(t, server, dir, "expanded_resume", process)
	if report["reused_case_details"] != 3 {
		t.Fatal(jsonString(report))
	}
}

func TestProcessEmptyCostsDoNotAcceptChallengesOrErrors(t *testing.T) {
	for _, body := range []string{`<script src="https://challenges.cloudflare.com/test"></script>`, `<h1>A Database Error Occurred</h1>`, `<input type="password">`, `<p>unrecognized output</p>`} {
		doc, err := parseDocument([]byte(body), "text/html")
		if err != nil {
			t.Fatal(err)
		}
		_, err = processCostContentState(Page{URL: "https://sipp.example.go.id/show_biaya_perkara/x", Body: []byte(body), Doc: doc, Receipt: Receipt{Status: 200}})
		if err == nil {
			t.Fatalf("unsafe empty-cost relaxation accepted %s", body)
		}
	}
}

func TestBrowserProcessRequiresAdvertisedTabsAndArchivesEmptyCost(t *testing.T) {
	dir := t.TempDir()
	base := "https://sipp.pa-test.go.id"
	number := "1/Pdt.G/2026/PA.Test"
	save := func(url, body string) BrowserEvidence {
		p := filepath.Join(dir, hash([]byte(body))+".html")
		if err := os.WriteFile(p, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return BrowserEvidence{URL: url, File: p, SHA: hash([]byte(body)), Kind: "browser_http_response", Status: 200, Retrieved: "2026-10-14T00:00:00Z"}
	}
	listing := `<h1>PENGADILAN AGAMA TEST</h1><script>var totalPage=1;</script><table><tr><td>1</td><td>` + number + `</td><td>02 Jan 2026</td><td>Cerai</td><td>Disamarkan</td><td>Persidangan</td><td>1 Hari</td><td><a href="/show_detil/x">detil</a></td></tr></table>`
	main := `<h1>PENGADILAN AGAMA TEST</h1><table><tr><td>Nomor Perkara</td><td>` + number + `</td></tr></table>`
	kinds := []string{"show_putusan", "show_riwayat_perkara", "show_jadwal_sidang", "show_penetapan", "show_biaya_perkara"}
	for i, kind := range kinds {
		tab := string(rune('2' + i))
		main += `<a href="#tabs` + tab + `">Tab</a><script>$('#tabs` + tab + `').load('/` + kind + `/x');</script>`
	}
	d := save(base+"/detil_perkara", main)
	court := Court{Name: "PENGADILAN AGAMA TEST", URL: base}
	bundle := BrowserBundle{Profile: "process", Court: court, From: "2026-01-01", To: "2026-10-07", Number: number, Listing: save(base+"/", listing), Detail: &d, Fragments: map[string]BrowserEvidence{}}
	for _, kind := range kinds[:4] {
		url := base + "/" + kind + "/x"
		bundle.Fragments[url] = save(url, `<table><tr><td>Header</td><td>Value</td></tr></table>`)
	}
	result, err := verifyBrowserBundle(bundle)
	if err != nil || result["profile_verified"] != false || len(result["required_fragments"].([]Fragment)) != 1 {
		t.Fatalf("missing process cost accepted: %v %v", result, err)
	}
	legacy := bundle
	legacy.Profile = "survival"
	result, err = verifyBrowserBundle(legacy)
	if err != nil || result["survival_verified"] != true {
		t.Fatal("legacy survival selection changed", err)
	}
	url := base + "/show_biaya_perkara/x"
	bundle.Fragments[url] = save(url, "")
	result, err = verifyBrowserBundle(bundle)
	if err != nil || result["process_verified"] != true || result["survival_verified"] != false {
		t.Fatalf("valid process evidence rejected: %v %v", result, err)
	}
	archiveDir := filepath.Join(dir, "archive")
	_, err = archiveOperation(archiveRequest{Profile: "process", Op: "case", Directory: archiveDir, Court: court, From: bundle.From, To: bundle.To, Run: "process_test", Bundle: bundle})
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{Dir: archiveDir}
	record, err := store.loadCase(hash([]byte(court.Name + "\x00" + number)))
	if err != nil || store.verify(record.Detail) != nil {
		t.Fatal("archived process evidence invalid", err)
	}
	bundle.Fragments[url] = save(url, `<script src="https://challenges.cloudflare.com/test"></script>`)
	if _, err = verifyBrowserBundle(bundle); err == nil {
		t.Fatal("challenge accepted as empty ledger")
	}
}
