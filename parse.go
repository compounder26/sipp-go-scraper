package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/html"
)

type Court struct {
	Name            string                `json:"court_name"`
	Branch          string                `json:"branch"`
	Type            string                `json:"court_type"`
	URL             string                `json:"preferred_sipp_url"`
	Alias           string                `json:"source_court_alias"`
	Status          string                `json:"live_status"`
	RouteBase       string                `json:"recovery_route_base_url,omitempty"`
	IdentityBinding *CourtIdentityBinding `json:"recovery_identity_binding,omitempty"`
	ListingMode     string                `json:"recovery_listing_mode,omitempty"`
}

type IdentitySource struct {
	URL string `json:"source_url"`
	SHA string `json:"source_sha256"`
}
type CourtIdentityBinding struct {
	Court        string           `json:"court_name"`
	Endpoint     string           `json:"endpoint_url"`
	CaseCode     string           `json:"case_code"`
	CodePosition string           `json:"case_code_position,omitempty"`
	Sources      []IdentitySource `json:"official_sources"`
}
type Listing struct {
	Registry       bool     `json:"full_registry_source,omitempty"`
	SourcePage     int      `json:"source_page,omitempty"`
	ID             string   `json:"case_id"`
	Court          string   `json:"court_key"`
	Number         string   `json:"case_number"`
	Date           string   `json:"register_date"`
	Cells          []string `json:"source_cells"`
	Classification string   `json:"classification"`
	Status         string   `json:"listing_status"`
	ProcessDays    string   `json:"displayed_process_days_text"`
	URL            string   `json:"detail_url"`
}
type TableRow struct {
	Cells []string `json:"cells"`
	Dates []string `json:"dates"`
}
type Tables [][]TableRow
type Fragment struct {
	ContentState string  `json:"content_state,omitempty"`
	ID           string  `json:"tab_id"`
	Kind         string  `json:"kind"`
	URL          string  `json:"url"`
	Receipt      Receipt `json:"receipt"`
	Tables       Tables  `json:"tables"`
}
type Page struct {
	URL     string
	Body    []byte
	Doc     *html.Node
	Receipt Receipt
}
type ListingPage struct {
	Registry       bool
	Rows           []Listing
	Total          int
	Prefix, Suffix string
	Page           Page
	Number         int
}

func hash(b []byte) string { v := sha256.Sum256(b); return hex.EncodeToString(v[:]) }
func attr(n *html.Node, key string) string {
	for _, a := range n.Attr {
		if a.Key == key {
			return a.Val
		}
	}
	return ""
}
func hasAttr(n *html.Node, key string) bool {
	for _, a := range n.Attr {
		if a.Key == key {
			return true
		}
	}
	return false
}
func nodes(root *html.Node, tag string) (out []*html.Node) {
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode && (tag == "" || n.Data == tag) {
			out = append(out, n)
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	if root != nil {
		walk(root)
	}
	return
}
func content(n *html.Node) string {
	var texts []string
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode {
			if s := strings.TrimSpace(n.Data); s != "" {
				texts = append(texts, s)
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return strings.Join(texts, " ")
}
func cells(tr *html.Node) (out []*html.Node) {
	for c := tr.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.ElementNode && (c.Data == "td" || c.Data == "th") {
			out = append(out, c)
		}
	}
	return
}
func absolute(base, ref string) string {
	u, e := url.Parse(base)
	if e != nil {
		return ""
	}
	r, e := url.Parse(strings.TrimSpace(ref))
	if e != nil {
		return ""
	}
	// Misconfigured installations publish e.g. "https:/search/TOKEN" and
	// hostless detail redirects. Retain only recognized public SIPP paths on
	// the page's verified origin, preserving its scheme and exact opaque token.
	// Fully qualified destinations and unrelated malformed URLs are untouched.
	if (r.Scheme == "http" || r.Scheme == "https") && r.Host == "" && r.Opaque == "" && hostlessSIPPRoute.MatchString(r.Path) {
		r.Scheme = ""
	}
	return u.ResolveReference(r).String()
}

var hostlessSIPPRoute = regexp.MustCompile(`^/(?:search|list_perkara|show_[a-z_]+|detil_perkara|index\.php)/`)

// Enabled only by an audited court-specific installation binding in inventory.
// It does not alter other hosts, robots paths, or paths already under that base.
func scopedPublicRoute(base, raw string) string {
	u, e := url.Parse(base)
	if e != nil || u.Host == "" || u.Path == "" || u.Path == "/" || !strings.HasSuffix(u.Path, "/") {
		return raw
	}
	r, e := url.Parse(absolute(base, raw))
	if e != nil || r.Scheme != u.Scheme || r.Host != u.Host || !hostlessSIPPRoute.MatchString(r.Path) {
		return raw
	}
	escaped := r.EscapedPath()
	hasRawPath := r.RawPath != ""
	r.Path = strings.TrimSuffix(u.Path, "/") + r.Path
	if hasRawPath {
		r.RawPath = strings.TrimSuffix(u.EscapedPath(), "/") + escaped
	}
	return r.String()
}

var dateRE = regexp.MustCompile(`\b(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})\b`)
var months = map[string]time.Month{"jan": 1, "januari": 1, "feb": 2, "februari": 2, "mar": 3, "maret": 3, "apr": 4, "april": 4, "mei": 5, "may": 5, "jun": 6, "juni": 6, "jul": 7, "juli": 7, "agu": 8, "agustus": 8, "aug": 8, "sep": 9, "september": 9, "okt": 10, "oktober": 10, "oct": 10, "nov": 11, "november": 11, "des": 12, "desember": 12, "dec": 12}

func parseDate(s string) string {
	m := dateRE.FindStringSubmatch(s)
	if m == nil {
		return ""
	}
	d, _ := strconv.Atoi(m[1])
	y, _ := strconv.Atoi(m[3])
	mon, ok := months[strings.ToLower(m[2])]
	if !ok {
		return ""
	}
	t := time.Date(y, mon, d, 0, 0, 0, 0, time.UTC)
	if t.Year() != y || t.Month() != mon || t.Day() != d {
		return ""
	}
	return t.Format("2006-01-02")
}

var countRE = regexp.MustCompile(`\bvar\s+totalPage\s*=\s*['"]?(\d+)`)
var pageRE = regexp.MustCompile(`window\.open\(\s*['"]([^'"]*list_perkara/(?:search_detail/)?page/)['"]\s*\+\s*pageNumber\s*\+\s*['"]([^'"]+)['"]`)
var searchRE = regexp.MustCompile(`popup_form\(\s*['"]([^'"]*/search/[^'"]+)['"]`)
var fragmentRE = regexp.MustCompile(`\$\(\s*['"](#[^'"]+)['"]\s*\)\s*\.load\(\s*['"]([^'"]+)['"]`)
var kindRE = regexp.MustCompile(`/(show_[a-zA-Z0-9_]+)/`)
var nonword = regexp.MustCompile(`[^A-Z0-9]+`)
var militaryNumbers = regexp.MustCompile(`\b(?:[IVX]+|\d+)\b`)

func normalized(s string) string {
	s = strings.TrimSpace(nonword.ReplaceAllString(strings.ToUpper(s), " "))
	replacements := [][2]string{{"PTTUN ", "PENGADILAN TINGGI TATA USAHA NEGARA "}, {"PTUN ", "PENGADILAN TATA USAHA NEGARA "}, {"PTA ", "PENGADILAN TINGGI AGAMA "}, {"PA ", "PENGADILAN AGAMA "}, {"PN ", "PENGADILAN NEGERI "}, {"MS ", "MAHKAMAH SYAR IYAH "}, {"DILMIL ", "PENGADILAN MILITER "}}
	for _, r := range replacements {
		if strings.HasPrefix(s, r[0]) {
			s = r[1] + strings.TrimPrefix(s, r[0])
			break
		}
	}
	s = strings.ReplaceAll(strings.ReplaceAll(s, "SYARIAH", "SYAR IYAH"), "SYAR IAH", "SYAR IYAH")
	if strings.HasPrefix(s, "PENGADILAN MILITER") {
		s = militaryNumbers.ReplaceAllString(s, "")
	}
	return strings.Join(strings.Fields(s), " ")
}
func identity(p Page, c Court) error {
	if c.IdentityBinding != nil && !bindingScopeAndBanners(p, c) {
		return fmt.Errorf("court_identity_binding_scope_or_banner_mismatch")
	}
	expected := map[string]bool{normalized(c.Name): true}
	if !strings.Contains(c.Name, "(") {
		for _, a := range strings.FieldsFunc(c.Alias, func(r rune) bool { return r == '|' || r == ';' }) {
			expected[normalized(a)] = true
		}
	}
	var match bool
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode && len(strings.TrimSpace(n.Data)) < 150 && expected[normalized(n.Data)] {
			match = true
		}
		for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
			walk(ch)
		}
	}
	walk(p.Doc)
	if c.IdentityBinding != nil {
		for _, label := range boundCourtLabels(p.Doc) {
			match = match || expected[normalized(label)]
		}
	}
	if !match {
		if sourceBoundIdentity(p, c) {
			return nil
		}
		return fmt.Errorf("court_identity_mismatch_or_unresolved")
	}
	return nil
}

func bindingScopeAndBanners(p Page, c Court) bool {
	b := c.IdentityBinding
	if b == nil || b.Court != c.Name || b.Endpoint != c.URL || b.CaseCode == "" || strings.Contains(b.CaseCode, "/") || len(b.Sources) == 0 || p.Doc == nil {
		return false
	}
	if b.CodePosition != "" && b.CodePosition != "terminal" && b.CodePosition != "segment" {
		return false
	}
	base, err := url.Parse(b.Endpoint)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || !strings.HasSuffix(base.Hostname(), ".go.id") || base.User != nil || !strings.HasPrefix(base.Path, "/") {
		return false
	}
	observed, err := url.Parse(p.URL)
	if err != nil || observed.User != nil || observed.Scheme != base.Scheme || observed.Host != base.Host {
		return false
	}
	for _, path := range []string{base.Path, observed.Path} {
		if strings.Contains(path, "\\") {
			return false
		}
		for _, segment := range strings.Split(path, "/") {
			if segment == "." || segment == ".." {
				return false
			}
		}
	}
	basePath := strings.TrimRight(base.Path, "/")
	if observed.Path != basePath && !strings.HasPrefix(observed.Path, basePath+"/") {
		return false
	}
	for _, source := range b.Sources {
		u, e := url.Parse(source.URL)
		if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || !strings.HasSuffix(u.Hostname(), ".go.id") || !bindingSHA.MatchString(source.SHA) {
			return false
		}
	}
	expected := map[string]bool{normalized(c.Name): true}
	if !strings.Contains(c.Name, "(") {
		for _, a := range strings.FieldsFunc(c.Alias, func(r rune) bool { return r == '|' || r == ';' }) {
			expected[normalized(a)] = true
		}
	}
	for _, label := range boundCourtLabels(p.Doc) {
		if !expected[normalized(label)] {
			return false
		}
	}
	return true
}

// Inspect short rendered heading/container labels as well as individual text
// nodes. Inline markup must not hide a conflicting court. Tables stay excluded.
func boundCourtLabels(doc *html.Node) (labels []string) {
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		label := ""
		if n.Type == html.TextNode {
			label = strings.TrimSpace(n.Data)
		} else if n.Type == html.ElementNode {
			switch n.Data {
			case "header", "h1", "h2", "h3", "h4", "h5", "h6", "strong", "b", "span", "div", "p", "title":
				if len(nodes(n, "table"))+len(nodes(n, "tr"))+len(nodes(n, "td"))+len(nodes(n, "th")) == 0 {
					label = content(n)
				}
			}
		}
		if len(label) < 150 && (strings.HasPrefix(normalized(label), "PENGADILAN ") || strings.HasPrefix(normalized(label), "MAHKAMAH SYAR ")) {
			labels = append(labels, label)
		}
		for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
			walk(ch)
		}
	}
	if doc != nil {
		walk(doc)
	}
	var complete []string
	for _, label := range labels {
		partial := false
		for _, other := range labels {
			if strings.HasPrefix(normalized(other), normalized(label)+" ") {
				partial = true
				break
			}
		}
		if !partial {
			complete = append(complete, label)
		}
	}
	return complete
}

var bindingSHA = regexp.MustCompile(`^[a-f0-9]{64}$`)

func boundCaseCodeMatches(number string, b *CourtIdentityBinding) bool {
	if b == nil || b.CaseCode == "" {
		return false
	}
	if b.CodePosition == "segment" {
		for _, segment := range strings.Split(number, "/") {
			if strings.TrimSpace(segment) == b.CaseCode {
				return true
			}
		}
		return false
	}
	return strings.HasSuffix(strings.TrimSpace(number), "/"+b.CaseCode)
}

func sourceBoundIdentity(p Page, c Court) bool {
	b := c.IdentityBinding
	if !bindingScopeAndBanners(p, c) {
		return false
	}
	seen := 0
	for _, a := range nodes(p.Doc, "a") {
		if !strings.Contains(attr(a, "href"), "show_detil") {
			continue
		}
		tr := a.Parent
		for tr != nil && tr.Data != "tr" {
			tr = tr.Parent
		}
		if tr == nil {
			return false
		}
		cs := cells(tr)
		if len(cs) < 3 || !boundCaseCodeMatches(content(cs[1]), b) {
			return false
		}
		seen++
	}
	return seen > 0
}
func parseListing(p Page, c Court, from, to string) (ListingPage, error) {
	lp := ListingPage{Page: p}
	if c.IdentityBinding != nil && !bindingScopeAndBanners(p, c) {
		return lp, fmt.Errorf("court_identity_binding_scope_or_banner_mismatch")
	}
	m := countRE.FindSubmatch(p.Body)
	if m == nil {
		return lp, fmt.Errorf("listing_total_not_observed")
	}
	lp.Total, _ = strconv.Atoi(string(m[1]))
	if m := pageRE.FindSubmatch(p.Body); m != nil {
		lp.Prefix = absolute(p.URL, string(m[1]))
		lp.Suffix = string(m[2])
	}
	seen := map[string]bool{}
	for _, a := range nodes(p.Doc, "a") {
		if !strings.Contains(attr(a, "href"), "show_detil") {
			continue
		}
		tr := a.Parent
		for tr != nil && tr.Data != "tr" {
			tr = tr.Parent
		}
		if tr == nil {
			continue
		}
		cs := cells(tr)
		if len(cs) < 3 {
			continue
		}
		r := Listing{Court: c.Name, URL: absolute(p.URL, attr(a, "href"))}
		for _, cell := range cs {
			r.Cells = append(r.Cells, content(cell))
		}
		r.Number = r.Cells[1]
		if c.IdentityBinding != nil && !boundCaseCodeMatches(r.Number, c.IdentityBinding) {
			return lp, fmt.Errorf("listing_case_code_binding_mismatch")
		}
		r.Date = parseDate(r.Cells[2])
		if r.Number == "" || r.Date == "" || r.Date < from || r.Date > to {
			return lp, fmt.Errorf("registration_filter_lost_or_date_unparseable")
		}
		r.ID = hash([]byte(c.Name + "\x00" + r.Number))
		if seen[r.ID] {
			return lp, fmt.Errorf("duplicate_case_on_listing_page")
		}
		seen[r.ID] = true
		if len(cs) == 8 {
			r.Classification = r.Cells[3]
			r.Status = r.Cells[5]
			r.ProcessDays = r.Cells[6]
		}
		lp.Rows = append(lp.Rows, r)
	}
	if lp.Total > 0 && len(lp.Rows) == 0 {
		return lp, fmt.Errorf("listing_adapter_not_supported")
	}
	return lp, nil
}
func parseTables(doc *html.Node) Tables {
	out := Tables{}
	for _, t := range nodes(doc, "table") {
		table := []TableRow{}
		for _, tr := range nodes(t, "tr") {
			cs := cells(tr)
			if len(cs) == 0 {
				continue
			}
			r := TableRow{Cells: []string{}, Dates: []string{}}
			for _, c := range cs {
				v := content(c)
				r.Cells = append(r.Cells, v)
				if d := parseDate(v); d != "" {
					r.Dates = append(r.Dates, d)
				}
			}
			table = append(table, r)
		}
		if len(table) > 0 {
			out = append(out, table)
		}
	}
	return out
}
func caseFragments(p Page, number string) ([]Fragment, int, error) {
	found := false
	for _, tr := range nodes(p.Doc, "tr") {
		cs := cells(tr)
		if len(cs) > 1 && strings.TrimSpace(strings.TrimSuffix(strings.ToLower(content(cs[0])), ":")) == "nomor perkara" && content(cs[len(cs)-1]) == number {
			found = true
		}
	}
	if !found {
		return nil, 0, fmt.Errorf("case_detail_number_mismatch_or_unresolved")
	}
	visible := map[string]bool{}
	for _, a := range nodes(p.Doc, "a") {
		if h := attr(a, "href"); strings.HasPrefix(h, "#tabs") {
			visible[h] = true
		}
	}
	if len(visible) == 0 {
		return nil, 0, fmt.Errorf("case_detail_tabs_not_observed")
	}
	covered := map[string]bool{"#tabs1": true}
	seen := map[string]bool{}
	out := []Fragment{}
	for _, m := range fragmentRE.FindAllSubmatch(p.Body, -1) {
		id := string(m[1])
		u := absolute(p.URL, string(m[2]))
		k := kindRE.FindStringSubmatch(u)
		if !visible[id] || k == nil || k[1] == "show_detil" {
			continue
		}
		covered[id] = true
		if !seen[u] {
			out = append(out, Fragment{ID: id, Kind: k[1], URL: u})
			seen[u] = true
		}
	}
	for id := range visible {
		if !covered[id] {
			return nil, 0, fmt.Errorf("visible_tab_routes_unresolved:%s", id)
		}
	}
	return out, len(visible), nil
}
func filterForm(p Page, from, to string) (string, url.Values, error) {
	for _, f := range nodes(p.Doc, "form") {
		hasFrom, between := false, false
		data := url.Values{}
		for _, n := range nodes(f, "") {
			name := attr(n, "name")
			if name == "" || hasAttr(n, "disabled") {
				continue
			}
			typ := strings.ToLower(attr(n, "type"))
			switch n.Data {
			case "input":
				if typ == "submit" || typ == "button" || typ == "reset" || typ == "file" || ((typ == "radio" || typ == "checkbox") && !hasAttr(n, "checked")) {
					continue
				}
				data.Add(name, attr(n, "value"))
				if name == "from_tgl_pendaftaran" {
					hasFrom = true
				}
			case "select":
				var chosen *html.Node
				for _, o := range nodes(n, "option") {
					if name == "tgl_pendaftaran_select" && attr(o, "value") == "6" && strings.Contains(strings.ToLower(content(o)), "antara") {
						between = true
					}
					if chosen == nil || hasAttr(o, "selected") {
						chosen = o
					}
				}
				if chosen != nil {
					data.Add(name, attr(chosen, "value"))
				}
			case "textarea":
				data.Add(name, content(n))
			}
		}
		if hasFrom && between {
			a, e := time.Parse("2006-01-02", from)
			if e != nil {
				return "", nil, e
			}
			b, e := time.Parse("2006-01-02", to)
			if e != nil {
				return "", nil, e
			}
			data.Set("tgl_pendaftaran_select", "6")
			data.Set("from_tgl_pendaftaran", a.Format("02/01/2006"))
			data.Set("to_tgl_pendaftaran", b.Format("02/01/2006"))
			if method := strings.ToUpper(attr(f, "method")); method != "POST" {
				return "", nil, fmt.Errorf("unsupported_filter_method:%s", method)
			}
			return absolute(p.URL, attr(f, "action")), data, nil
		}
	}
	return "", nil, fmt.Errorf("registration_filter_form_not_supported")
}
func attachmentLinks(p Page, main bool) []string {
	root := p.Doc
	if main {
		root = nil
		for _, n := range nodes(p.Doc, "") {
			if attr(n, "id") == "usual2" {
				root = n
				break
			}
		}
	}
	seen := map[string]bool{}
	out := []string{}
	for _, a := range nodes(root, "a") {
		skip := false
		for n := a.Parent; n != nil; n = n.Parent {
			if n.Data == "header" || n.Data == "footer" || n.Data == "nav" || attr(n, "id") == "header" || attr(n, "id") == "footer" {
				skip = true
			}
		}
		if skip {
			continue
		}
		u := absolute(p.URL, attr(a, "href"))
		parsed, e := url.Parse(u)
		if e != nil {
			continue
		}
		path := strings.ToLower(parsed.Path)
		if (strings.HasSuffix(path, ".pdf") || strings.HasSuffix(path, ".zip")) && !seen[u] {
			out = append(out, u)
			seen[u] = true
		}
	}
	return out
}
