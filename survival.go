package main

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// An advertised cost endpoint can legitimately return an empty fragment. Retain
// its receipt as observed_empty; never relax validation for challenge/error pages.
func processCostContentState(p Page) (string, error) {
	if p.Receipt.Status != 200 {
		return "", fmt.Errorf("process_cost_http_%d", p.Receipt.Status)
	}
	lower := strings.ToLower(string(p.Body))
	for _, marker := range []string{"challenges.cloudflare.com", "cf-chl-", "verify you are human", "verifikasi pengunjung", "verifikasi keamanan", "bot verification", "performing security verification", "just a moment..."} {
		if strings.Contains(lower, marker) {
			return "", fmt.Errorf("visitor_verification_challenge")
		}
	}
	u, _ := url.Parse(p.URL)
	if u != nil {
		for _, segment := range strings.Split(strings.ToLower(u.Path), "/") {
			if segment == "login" || segment == "auth" || segment == "signin" {
				return "", fmt.Errorf("authentication_required")
			}
		}
	}
	for _, n := range nodes(p.Doc, "") {
		if n.Data == "input" && strings.EqualFold(attr(n, "type"), "password") {
			return "", fmt.Errorf("authentication_form_returned")
		}
		if n.Data == "h1" || n.Data == "h2" || n.Data == "title" {
			label := strings.ToLower(content(n))
			if label == "database error" || label == "a database error occurred" || strings.Contains(label, "error was encountered") || label == "an uncaught exception was encountered" {
				return "", fmt.Errorf("application_error_page_returned")
			}
		}
	}
	text := strings.TrimSpace(strings.ToLower(content(p.Doc)))
	if strings.TrimSpace(string(p.Body)) == "" || text == "" || text == "data tidak ditemukan" || text == "tidak ada data" {
		return "observed_empty", nil
	}
	if len(parseTables(p.Doc)) == 0 {
		return "", fmt.Errorf("process_cost_unrecognized_fragment")
	}
	return "observed", nil
}

const survivalPolicy = "survival-v1"
const processPolicy = "process-v1"

func reducedProfile(profile string) bool { return profile == "survival" || profile == "process" }
func profilePolicy(profile string) string {
	if profile == "process" {
		return processPolicy
	}
	if profile == "survival" {
		return survivalPolicy
	}
	return "full"
}
func profileCoreTab(profile, kind string) bool {
	if coreTab(kind) {
		return true
	}
	return profile == "process" && (kind == "show_jadwal_sidang" || kind == "show_penetapan" || kind == "show_biaya_perkara")
}

var terminalHint = regexp.MustCompile(`(?i)putusan|putus|dicabut|pencabutan|gugur|minutasi|perdamaian|damai|dismissal|diversi berhasil|akta cerai|eksekusi`)
var numericRow = regexp.MustCompile(`^\d+$`)

func coreTab(kind string) bool {
	return kind == "show_putusan" || kind == "show_riwayat_perkara"
}

func fallbackTab(kind string) bool {
	switch kind {
	case "show_penetapan", "show_mediasi", "show_diversi", "show_dismissal":
		return true
	}
	return false
}

// This conservative rule only chooses extra evidence to download. It never
// turns a history date or a keyword in scheduled activity into an event date.
func terminationFallback(row Listing, d *Detail) string {
	dates := map[string]bool{}
	disposition := ""
	hint := terminalHint.MatchString(row.Status)
	guard := d.Retrieved
	if len(guard) >= 10 {
		guard = guard[:10]
	}
	for _, f := range d.Fragments {
		if !coreTab(f.Kind) {
			continue
		}
		for _, table := range f.Tables {
			for _, r := range table {
				if len(r.Cells) < 2 {
					continue
				}
				label := strings.TrimSpace(strings.TrimSuffix(strings.ToLower(r.Cells[0]), ":"))
				if f.Kind == "show_putusan" {
					if label == "tanggal putusan" {
						if date := parseDate(r.Cells[len(r.Cells)-1]); date != "" && date >= row.Date && date <= guard {
							dates[date] = true
						}
					}
					if label == "status putusan" {
						value := strings.TrimSpace(strings.ToLower(r.Cells[len(r.Cells)-1]))
						switch value {
						case "", "-", "belum putus", "belum diputus", "belum ada", "tidak ada data", "data tidak ditemukan":
						default:
							disposition = value
						}
					}
				}
				if f.Kind == "show_riwayat_perkara" && len(r.Cells) >= 4 && numericRow.MatchString(strings.TrimSpace(r.Cells[0])) {
					date := parseDate(r.Cells[1])
					if date != "" && date <= guard && terminalHint.MatchString(strings.Join(r.Cells[2:], " ")) {
						hint = true
					}
				}
			}
		}
	}
	if len(dates) == 1 && disposition != "" {
		return ""
	}
	if hint || disposition != "" || len(dates) > 0 {
		return "terminal_date_or_disposition_unresolved"
	}
	return ""
}

func recordReady(r CaseRecord, profile string) bool {
	if profile == "process" {
		return r.ScopeComplete && r.Detail != nil && r.Detail.Profile == processPolicy && r.Detail.ProcessComplete
	}
	if profile == "survival" {
		return r.ScopeComplete && r.Detail != nil && r.Detail.Profile == survivalPolicy && r.Detail.SurvivalComplete
	}
	return r.Complete
}
