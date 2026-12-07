package main

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Receipt struct {
	BrowserRequestAction    string              `json:"browser_request_action,omitempty"`
	BrowserRequestData      map[string][]string `json:"browser_request_data,omitempty"`
	BrowserFormReceipt      *Receipt            `json:"form_receipt,omitempty"`
	AJAX                    bool                `json:"ajax_request,omitempty"`
	RobotsUnavailablePolicy string              `json:"robots_unavailable_policy"`
	RobotsPolicyResolution  string              `json:"robots_policy_resolution,omitempty"`
	CaseID                  string              `json:"case_id,omitempty"`
	Retrieved               string              `json:"retrieved_utc"`
	Started                 string              `json:"started_utc"`
	Method                  string              `json:"method"`
	Purpose                 string              `json:"purpose"`
	URL                     string              `json:"url"`
	Status                  int                 `json:"status"`
	ContentType             string              `json:"content_type"`
	Redirect                string              `json:"redirect_location,omitempty"`
	RetryAfter              string              `json:"retry_after,omitempty"`
	SHA                     string              `json:"decoded_body_sha256"`
	Bytes                   int                 `json:"decoded_bytes"`
	BodyPath                string              `json:"body_gzip"`
	Error                   string              `json:"error,omitempty"`
	WaitMS                  float64             `json:"limiter_wait_ms"`
	HTTPMS                  float64             `json:"http_ms"`
	TTFBMS                  float64             `json:"ttfb_ms"`
	StoreMS                 float64             `json:"store_ms"`
	ReusedConnection        bool                `json:"connection_reused"`
}
type Detail struct {
	Profile          string     `json:"collection_profile,omitempty"`
	SurvivalComplete bool       `json:"survival_fields_complete"`
	ProcessComplete  bool       `json:"process_fields_complete,omitempty"`
	RequiredURLs     []string   `json:"required_fragment_urls,omitempty"`
	FallbackReason   string     `json:"termination_fallback_reason,omitempty"`
	SkippedKinds     []string   `json:"skipped_tab_kinds,omitempty"`
	TokenResolution  *Receipt   `json:"case_token_resolution_receipt,omitempty"`
	ID               string     `json:"case_id"`
	Number           string     `json:"case_number"`
	Retrieved        string     `json:"retrieved_utc"`
	Receipt          Receipt    `json:"detail_receipt"`
	Tables           Tables     `json:"detail_tables"`
	Fragments        []Fragment `json:"fragments"`
	Attachments      []Receipt  `json:"attachments"`
	Visible          int        `json:"observed_visible_tab_count"`
	AttachmentScope  string     `json:"attachments_scope"`
	Atomic           bool       `json:"public_observation_atomic"`
}
type CaseRecord struct {
	ScopeComplete bool    `json:"scope_complete"`
	Listing       Listing `json:"listing"`
	Detail        *Detail `json:"detail"`
	Complete      bool    `json:"detail_complete"`
	Run           string  `json:"last_seen_run"`
	Error         string  `json:"error,omitempty"`
}
type Store struct {
	HTTPConcurrency atomic.Int64
	Dir             string
	mu              sync.Mutex
	journal         *os.File
	listings        *os.File
}

func utc() string { return time.Now().UTC().Format(time.RFC3339Nano) }
func atomicJSON(path string, v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	return atomicBytes(path, append(b, '\n'))
}
func atomicBytes(path string, b []byte) error {
	if e := os.MkdirAll(filepath.Dir(path), 0755); e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".write-*")
	if e != nil {
		return e
	}
	name := f.Name()
	defer os.Remove(name)
	_, e = f.Write(b)
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	return retryAtomicRename(func() error { return os.Rename(name, path) })
}

// Windows readers can briefly deny replacement while holding a file handle.
// Keep the old file intact and retry only these sharing/access failures.
func retryAtomicRename(rename func() error) error {
	deadline := time.Now().Add(750 * time.Millisecond)
	delay := 10 * time.Millisecond
	for {
		err := rename()
		if err == nil || runtime.GOOS != "windows" || !(errors.Is(err, syscall.Errno(5)) || errors.Is(err, syscall.Errno(32)) || errors.Is(err, syscall.Errno(33))) {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		time.Sleep(min(delay, remaining))
		delay = min(40*time.Millisecond, delay*2)
	}
}
func newStore(dir string) (*Store, error) {
	for _, d := range []string{dir, filepath.Join(dir, "objects"), filepath.Join(dir, "cases")} {
		if e := os.MkdirAll(d, 0755); e != nil {
			return nil, e
		}
	}
	j, e := os.OpenFile(filepath.Join(dir, "requests.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if e != nil {
		return nil, e
	}
	l, e := os.OpenFile(filepath.Join(dir, "listing_pages.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if e != nil {
		j.Close()
		return nil, e
	}
	return &Store{Dir: dir, journal: j, listings: l}, nil
}
func (s *Store) close() { s.journal.Sync(); s.journal.Close(); s.listings.Sync(); s.listings.Close() }
func (s *Store) save(body []byte, r *Receipt) error {
	start := time.Now()
	r.SHA = hash(body)
	r.Bytes = len(body)
	r.BodyPath = filepath.ToSlash(filepath.Join("objects", r.SHA+".gz"))
	path := filepath.Join(s.Dir, filepath.FromSlash(r.BodyPath))
	// One archive writer per court serializes content-addressed creation and
	// journal lines. Network work happens outside this short critical section.
	s.mu.Lock()
	defer s.mu.Unlock()
	_, statErr := os.Stat(path)
	if statErr != nil && !os.IsNotExist(statErr) {
		return statErr
	}
	if os.IsNotExist(statErr) {
		f, e := os.CreateTemp(filepath.Dir(path), ".body-*")
		if e != nil {
			return e
		}
		name := f.Name()
		defer os.Remove(name)
		z, _ := gzip.NewWriterLevel(f, gzip.BestSpeed)
		_, e = z.Write(body)
		if ce := z.Close(); e == nil {
			e = ce
		}
		if ce := f.Close(); e == nil {
			e = ce
		}
		if e != nil {
			return e
		}
		if e = os.Rename(name, path); e != nil {
			return e
		}
	}
	r.StoreMS = float64(time.Since(start).Microseconds()) / 1000
	return json.NewEncoder(s.journal).Encode(r)
}
func (s *Store) page(p ListingPage, run string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.NewEncoder(s.listings).Encode(map[string]any{"run_id": run, "page": p.Number, "receipt": p.Page.Receipt, "rows": p.Rows, "total": p.Total, "full_registry_source": p.Registry})
}
func (s *Store) putCase(r CaseRecord) error {
	return atomicJSON(filepath.Join(s.Dir, "cases", r.Listing.ID+".json"), r)
}

func (s *Store) routeRepair(original Receipt, followed string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.OpenFile(filepath.Join(s.Dir, "routing_transforms.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewEncoder(f).Encode(map[string]any{"observed_receipt": original, "followed_destination": followed, "reason": "audited_Giri_Menang_published_sipp_mount_dropped_by_server_redirect"})
}
func (s *Store) loadCase(id string) (CaseRecord, error) {
	var r CaseRecord
	b, e := os.ReadFile(filepath.Join(s.Dir, "cases", id+".json"))
	if e != nil {
		return r, e
	}
	e = json.Unmarshal(b, &r)
	return r, e
}
func (s *Store) body(r Receipt) ([]byte, error) {
	clean := filepath.Clean(filepath.FromSlash(r.BodyPath))
	if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("checkpoint_path_outside_archive")
	}
	f, e := os.Open(filepath.Join(s.Dir, clean))
	if e != nil {
		return nil, e
	}
	defer f.Close()
	z, e := gzip.NewReader(f)
	if e != nil {
		return nil, e
	}
	defer z.Close()
	b, e := io.ReadAll(io.LimitReader(z, 50_000_001))
	if e == nil && hash(b) != r.SHA {
		e = fmt.Errorf("checkpoint_hash_mismatch")
	}
	return b, e
}
func (s *Store) verify(d *Detail) error {
	rs := []Receipt{d.Receipt}
	if d.TokenResolution != nil {
		rs = append(rs, *d.TokenResolution)
	}
	for _, f := range d.Fragments {
		rs = append(rs, f.Receipt)
	}
	rs = append(rs, d.Attachments...)
	for _, r := range rs {
		if _, e := s.body(r); e != nil {
			return e
		}
	}
	if d.Profile == processPolicy && d.ProcessComplete {
		body, err := s.body(d.Receipt)
		if err != nil {
			return err
		}
		doc, err := parseDocument(body, d.Receipt.ContentType)
		if err != nil {
			return err
		}
		available, _, err := caseFragments(Page{URL: d.Receipt.URL, Body: body, Doc: doc}, d.Number)
		if err != nil {
			return err
		}
		expected, actual, required := map[string]bool{}, map[string]bool{}, map[string]bool{}
		history := false
		for _, f := range available {
			if f.Kind == "show_riwayat_perkara" {
				history = true
			}
			if profileCoreTab("process", f.Kind) || d.FallbackReason != "" && fallbackTab(f.Kind) {
				expected[f.Kind+"\x00"+f.URL] = true
			}
		}
		for _, f := range d.Fragments {
			key := f.Kind + "\x00" + f.URL
			if actual[key] {
				return fmt.Errorf("process_duplicate_fragment")
			}
			actual[key] = true
			if f.Kind == "show_biaya_perkara" {
				b, er := s.body(f.Receipt)
				if er != nil {
					return er
				}
				doc, er := parseDocument(b, f.Receipt.ContentType)
				if er != nil {
					return er
				}
				state, er := processCostContentState(Page{URL: f.Receipt.URL, Body: b, Doc: doc, Receipt: f.Receipt})
				if er != nil {
					return er
				}
				if state != f.ContentState {
					return fmt.Errorf("process_cost_content_state_mismatch")
				}
			}
		}
		for _, u := range d.RequiredURLs {
			required[u] = true
		}
		if !history || len(expected) != len(actual) || len(required) != len(expected) {
			return fmt.Errorf("process_required_fragment_mismatch")
		}
		for key := range expected {
			if !actual[key] {
				return fmt.Errorf("process_required_fragment_mismatch")
			}
		}
		for _, f := range d.Fragments {
			if !required[f.URL] {
				return fmt.Errorf("process_required_fragment_receipt_mismatch")
			}
		}
	}
	return nil
}
