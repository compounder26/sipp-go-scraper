package main

// A bounded registry prefix is complete only when a separately observed,
// controlled registration-date search certifies its cohort cardinality. A run
// of older dates, or an unverified ordering assumption, is never such proof.
import (
	"fmt"
	"net/url"
	"reflect"
	"strings"

	"golang.org/x/net/html"
)

type BrowserCohortProof struct {
	Version     int     `json:"version"`
	Mode        string  `json:"mode"`
	TargetTotal int     `json:"target_total"`
	FilterForm  Receipt `json:"filter_form"`
	EmptyFilter Receipt `json:"empty_filter"`
	StartFilter Receipt `json:"start_filter"`
	EndFilter   Receipt `json:"end_filter"`
	EndListing  Receipt `json:"end_listing"`
}

const browserFilteredCensus = "filtered_census"
const browserRegistryPrefixCensus = "registry_prefix_filtered_census"

func neutralCohortSelect(n *html.Node, value string) bool {
	for _, option := range nodes(n, "option") {
		if attr(option, "value") != value {
			continue
		}
		label := strings.ToLower(strings.TrimSpace(content(option)))
		// Public SIPP forms use an unselected, blank first option with the
		// sentinel -1. A populated label with -1 must not be treated as blank.
		if strings.Contains(label, "semua") || label == "all" || label == "" && (value == "" || value == "-1" || value == "0") {
			return true
		}
	}
	return false
}

func sameBrowserHost(a, b string) bool {
	x, e := url.Parse(a)
	y, f := url.Parse(b)
	return e == nil && f == nil && x.User == nil && y.User == nil &&
		(x.Scheme == "http" || x.Scheme == "https") && (y.Scheme == "http" || y.Scheme == "https") &&
		strings.EqualFold(x.Host, y.Host)
}

// Controls may contain session tokens in hidden inputs, but all user-facing
// non-date search fields must be neutral. Otherwise a valid date search could
// certify merely one category or one case number, rather than the whole cohort.
func unrestrictedCohortForm(p Page, data url.Values) error {
	for _, f := range nodes(p.Doc, "form") {
		matched := false
		for _, n := range nodes(f, "") {
			if attr(n, "name") == "from_tgl_pendaftaran" {
				matched = true
			}
		}
		if !matched {
			continue
		}
		neutralField := func(name string) bool {
			values, present := data[name]
			if !present || len(values) != 1 {
				return false
			}
			if values[0] == "" {
				return true
			}
			for _, field := range nodes(f, "select") {
				if attr(field, "name") == name && neutralCohortSelect(field, values[0]) {
					return true
				}
			}
			return false
		}
		for _, n := range nodes(f, "") {
			name := attr(n, "name")
			if name == "" || hasAttr(n, "disabled") || name == "tgl_pendaftaran_select" || name == "from_tgl_pendaftaran" || name == "to_tgl_pendaftaran" {
				continue
			}
			typ := strings.ToLower(attr(n, "type"))
			if n.Data == "button" || typ == "hidden" || typ == "submit" || typ == "button" || typ == "reset" || typ == "file" {
				continue
			}
			if (typ == "checkbox" || typ == "radio") && !hasAttr(n, "checked") {
				continue
			}
			if n.Data == "input" || n.Data == "textarea" {
				if strings.TrimSpace(data.Get(name)) != "" {
					return fmt.Errorf("cohort_filter_other_constraint:%s", name)
				}
			}
			if n.Data == "select" {
				value := data.Get(name)
				if value == "" {
					continue
				}
				if strings.HasSuffix(name, "_select") {
					base := strings.TrimSuffix(name, "_select")
					_, paired := data[base]
					_, fromPaired := data["from_"+base]
					_, toPaired := data["to_"+base]
					if paired && data.Get(base) == "" || fromPaired && toPaired && data.Get("from_"+base) == "" && data.Get("to_"+base) == "" {
						continue // comparator without a value adds no restriction
					}
					// Older public forms name the decision/minutation comparison
					// controls differently from their date inputs, and use a
					// process comparator next to a separate process dropdown.
					switch name {
					case "putusan_select", "minutasi_select":
						if neutralField("from_tgl_"+base) && neutralField("to_tgl_"+base) {
							continue
						}
					case "proses_select":
						if neutralField("id_proses") {
							continue
						}
					}
				}
				if !neutralCohortSelect(n, value) {
					return fmt.Errorf("cohort_filter_other_constraint:%s", name)
				}
			}
		}
		return nil
	}
	return fmt.Errorf("cohort_filter_form_missing")
}

func cohortSubmission(p Page, c Court, from, to, action string, actual map[string][]string) error {
	expectedAction, expected, err := filterForm(p, from, to)
	if err != nil {
		return err
	}
	// Accept only an exact TLS upgrade of the published action from an HTTPS
	// form. Host, path and query remain bound to the immutable original form.
	allowedAction := expectedAction
	formURL, _ := url.Parse(p.URL)
	publishedURL, parseErr := url.Parse(expectedAction)
	if parseErr == nil && formURL != nil && formURL.Scheme == "https" && publishedURL.Scheme == "http" && sameBrowserHost(p.URL, expectedAction) {
		publishedURL.Scheme = "https"
		allowedAction = publishedURL.String()
	}
	if !sameBrowserHost(c.URL, p.URL) || !sameBrowserHost(p.URL, expectedAction) || (action != expectedAction && action != allowedAction) {
		return fmt.Errorf("cohort_filter_action_mismatch")
	}
	if err := unrestrictedCohortForm(p, expected); err != nil {
		return err
	}
	for key, value := range expected {
		if !reflect.DeepEqual(value, actual[key]) {
			return fmt.Errorf("cohort_filter_request_mismatch:%s", key)
		}
	}
	// Native form submission can add the clicked submit button. Only buttons
	// present in the independently saved form may contribute extra parameters.
	buttons := map[string]map[string]bool{}
	for _, n := range nodes(p.Doc, "") {
		if (n.Data == "button" || n.Data == "input") && (strings.EqualFold(attr(n, "type"), "submit") || n.Data == "button" && attr(n, "type") == "") && attr(n, "name") != "" {
			name := attr(n, "name")
			if buttons[name] == nil {
				buttons[name] = map[string]bool{}
			}
			buttons[name][attr(n, "value")] = true
		}
	}
	for key, values := range actual {
		if _, known := expected[key]; known {
			continue
		}
		if len(values) != 1 || !buttons[key][values[0]] {
			return fmt.Errorf("cohort_filter_unobserved_request_field:%s", key)
		}
	}
	return nil
}

func (s *Store) cohortPage(r Receipt, c Court) (Page, error) {
	body, err := s.body(r)
	if err != nil {
		return Page{}, err
	}
	doc, err := parseDocument(body, "text/html; charset=utf-8")
	if err != nil {
		return Page{}, err
	}
	if !sameBrowserHost(c.URL, r.URL) {
		return Page{}, fmt.Errorf("cohort_evidence_host_mismatch")
	}
	return Page{URL: r.URL, Body: body, Doc: doc, Receipt: r}, nil
}

func sameCohortRows(a, b []Listing) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].Number != b[i].Number || a[i].Date != b[i].Date {
			return false
		}
	}
	return true
}

func (s *Store) cohortControl(r Receipt, c Court, from, to, kind string) (ListingPage, error) {
	p, err := s.cohortPage(r, c)
	if err != nil {
		return ListingPage{}, err
	}
	if r.Purpose != "browser_cohort_control:"+kind || r.BrowserFormReceipt == nil {
		return ListingPage{}, fmt.Errorf("cohort_control_source_missing")
	}
	f, err := s.cohortPage(*r.BrowserFormReceipt, c)
	if err != nil {
		return ListingPage{}, err
	}
	if err := cohortSubmission(f, c, from, to, r.BrowserRequestAction, r.BrowserRequestData); err != nil {
		return ListingPage{}, err
	}
	if err := identity(p, c); err != nil {
		return ListingPage{}, err
	}
	return parseListing(p, c, from, to)
}

func (s *Store) validateCohortProof(prior Summary, c Court, cfg Config) (ListingPage, ListingPage, error) {
	p := prior.CohortProof
	if p == nil || p.Version != 1 || (p.Mode != browserFilteredCensus && p.Mode != browserRegistryPrefixCensus) || p.TargetTotal < 0 || p.TargetTotal != prior.Listed {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_proof_invalid")
	}
	form, err := s.cohortPage(p.FilterForm, c)
	if err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	action, data, err := filterForm(form, cfg.From, cfg.To)
	if err != nil || !sameBrowserHost(c.URL, action) {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_form_invalid")
	}
	if err := unrestrictedCohortForm(form, data); err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	if p.StartFilter.BrowserFormReceipt == nil || p.StartFilter.BrowserFormReceipt.SHA != p.FilterForm.SHA || p.StartFilter.BrowserFormReceipt.URL != p.FilterForm.URL {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_start_form_mismatch")
	}
	empty, err := s.cohortControl(p.EmptyFilter, c, "2100-01-01", "2100-01-02", "empty")
	if err != nil || empty.Total != 0 || len(empty.Rows) != 0 {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_empty_control_failed")
	}
	start, err := s.cohortControl(p.StartFilter, c, cfg.From, cfg.To, "start")
	if err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	end, err := s.cohortControl(p.EndFilter, c, cfg.From, cfg.To, "end")
	if err != nil || start.Total != p.TargetTotal || end.Total != p.TargetTotal || !sameCohortRows(start.Rows, end.Rows) {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_ending_count_or_rows_changed")
	}
	endingPage, err := s.cohortPage(p.EndListing, c)
	if err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	if err := identity(endingPage, c); err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	ending, err := parseRegistry(endingPage, c)
	if err != nil {
		return ListingPage{}, ListingPage{}, err
	}
	if p.Mode == browserFilteredCensus && (p.EndListing.SHA != p.EndFilter.SHA || p.EndListing.URL != p.EndFilter.URL || *prior.StartTotal != p.TargetTotal) {
		return ListingPage{}, ListingPage{}, fmt.Errorf("cohort_filtered_listing_control_mismatch")
	}
	return start, ending, nil
}

func archiveCohortOperation(q archiveRequest) (any, error) {
	p, err := browserPage(q.Bundle.Listing)
	if err != nil || !sameBrowserHost(q.Court.URL, p.URL) {
		return nil, fmt.Errorf("browser_cohort_evidence_invalid")
	}
	s, err := newStore(q.Directory)
	if err != nil {
		return nil, err
	}
	defer s.close()
	r := p.Receipt
	r.Method, r.ContentType, r.RobotsUnavailablePolicy = "BROWSER", "text/html; charset=utf-8", "skip"
	if q.Op == "filter_form" {
		action, data, err := filterForm(p, q.From, q.To)
		if err != nil || !sameBrowserHost(q.Court.URL, action) {
			return nil, fmt.Errorf("browser_cohort_filter_form_invalid")
		}
		if err := unrestrictedCohortForm(p, data); err != nil {
			return nil, err
		}
		r.Purpose = "browser_cohort_filter_form"
		if err := s.save(p.Body, &r); err != nil {
			return nil, err
		}
		return map[string]any{"action": action, "data": data, "receipt": r}, nil
	}
	if err := identity(p, q.Court); err != nil {
		return nil, err
	}
	var lp ListingPage
	if q.ControlKind == "ending_registry" {
		lp, err = parseRegistry(p, q.Court)
	} else {
		if q.ControlKind != "empty" && q.ControlKind != "start" && q.ControlKind != "end" {
			return nil, fmt.Errorf("browser_cohort_control_kind_invalid")
		}
		if q.ControlKind == "empty" && (q.From != "2100-01-01" || q.To != "2100-01-02") {
			return nil, fmt.Errorf("browser_cohort_empty_range_invalid")
		}
		if q.FormReceipt == nil {
			return nil, fmt.Errorf("browser_cohort_control_form_missing")
		}
		form, e := s.cohortPage(*q.FormReceipt, q.Court)
		if e != nil {
			return nil, e
		}
		if err := cohortSubmission(form, q.Court, q.From, q.To, q.RequestAction, q.RequestData); err != nil {
			return nil, err
		}
		lp, err = parseListing(p, q.Court, q.From, q.To)
		r.BrowserRequestAction, r.BrowserRequestData, r.BrowserFormReceipt = q.RequestAction, q.RequestData, q.FormReceipt
	}
	if err != nil {
		return nil, err
	}
	r.Purpose = "browser_cohort_control:" + q.ControlKind
	if err := s.save(p.Body, &r); err != nil {
		return nil, err
	}
	if lp.Rows == nil {
		lp.Rows = []Listing{}
	}
	return map[string]any{"reported_total": lp.Total, "listing_rows": lp.Rows, "pagination_prefix": lp.Prefix, "pagination_suffix": lp.Suffix, "receipt": r}, nil
}
