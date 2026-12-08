package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"golang.org/x/net/html"
	"golang.org/x/net/html/charset"
)

type Config struct {
	Profile                 string        `json:"profile"`
	AutoBalance             bool          `json:"auto_balance"`
	MaxPerHost              int           `json:"maximum_auto_per_host"`
	Inventory               string        `json:"inventory"`
	Output                  string        `json:"output"`
	From                    string        `json:"registered_from"`
	To                      string        `json:"registered_to"`
	Workers                 int           `json:"workers"`
	PerHost                 int           `json:"http_per_host"`
	CasesPerCourt           int           `json:"cases_per_court"`
	MinInterval             time.Duration `json:"minimum_request_interval_ns"`
	Timeout                 time.Duration `json:"request_timeout_ns"`
	Duration                time.Duration `json:"run_budget_ns"`
	MaxBytes                int64         `json:"max_response_bytes"`
	MaxCases                int           `json:"max_cases_per_court"`
	Attachments             bool          `json:"attachments"`
	ListingOnly             bool          `json:"listing_only"`
	SkipCompleteCourts      bool          `json:"skip_complete_courts"`
	RegistryFallback        bool          `json:"registry_fallback"`
	RegistryOnly            bool          `json:"registry_only"`
	StopBeforeFrom          bool          `json:"stop_before_from"`
	Refresh                 bool          `json:"refresh_details"`
	All                     bool          `json:"all"`
	Courts                  []string      `json:"courts"`
	Plan                    bool          `json:"plan"`
	RobotsUnavailablePolicy string        `json:"robots_unavailable_policy"`
}
type stringsFlag []string

func (s *stringsFlag) String() string     { return strings.Join(*s, ",") }
func (s *stringsFlag) Set(v string) error { *s = append(*s, v); return nil }
func jsonString(v any) string             { b, _ := json.Marshal(v); return string(b) }
func parseDocument(body []byte, contentType string) (*html.Node, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return html.Parse(bytes.NewReader(body))
	}
	r, e := charset.NewReader(bytes.NewReader(body), contentType)
	if e != nil {
		return nil, e
	}
	return html.Parse(r)
}
func selectCourts(raw []byte, cfg Config) ([]Court, []Court, error) {
	var inventory []Court
	if err := json.Unmarshal(bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf}), &inventory); err != nil {
		return nil, nil, err
	}
	wanted := map[string]bool{}
	for _, name := range cfg.Courts {
		wanted[normalized(name)] = false
	}
	selected, excluded := []Court{}, []Court{}
	for index, c := range inventory {
		if err := validateInventoryURLs(c); err != nil {
			return nil, nil, fmt.Errorf("inventory entry %d: %w", index+1, err)
		}
		_, named := wanted[normalized(c.Name)]
		if named {
			wanted[normalized(c.Name)] = true
		}
		if (cfg.All || named) && c.Status == "identity_verified_public_listing" && c.URL != "" {
			selected = append(selected, c)
		} else {
			excluded = append(excluded, c)
		}
	}
	for name, found := range wanted {
		if !found {
			return nil, nil, fmt.Errorf("court_not_in_inventory:%s", name)
		}
	}
	if len(selected) == 0 {
		return nil, nil, fmt.Errorf("no_identity_verified_selected_endpoints")
	}
	return selected, excluded, nil
}

func validateInventoryURLs(c Court) error {
	check := func(field, raw string) error {
		if raw == "" {
			return nil
		}
		parsed, err := url.Parse(raw)
		if err != nil {
			return fmt.Errorf("%s is not a valid URL", field)
		}
		if parsed.User != nil {
			return fmt.Errorf("%s must not contain credentials", field)
		}
		return nil
	}
	if err := check("preferred_sipp_url", c.URL); err != nil {
		return err
	}
	if err := check("recovery_route_base_url", c.RouteBase); err != nil {
		return err
	}
	if c.IdentityBinding != nil {
		if err := check("recovery_identity_binding.endpoint_url", c.IdentityBinding.Endpoint); err != nil {
			return err
		}
		for _, source := range c.IdentityBinding.Sources {
			if err := check("recovery_identity_binding.official_sources.source_url", source.URL); err != nil {
				return err
			}
		}
	}
	return nil
}
func collectionContext(parent context.Context, duration time.Duration) (context.Context, context.CancelFunc) {
	if duration > 0 {
		return context.WithTimeout(parent, duration)
	}
	return context.WithCancel(parent)
}

func command() int {
	cfg := Config{RobotsUnavailablePolicy: "strict"}
	var names stringsFlag
	flag.StringVar(&cfg.Inventory, "inventory", "", "Court inventory")
	flag.StringVar(&cfg.Output, "output", "./archive", "New or matching resumable archive")
	flag.StringVar(&cfg.Profile, "profile", "survival", "full, survival (outcomes), or process (outcomes plus costs, history, schedules and appointments); reduced profiles omit attachments")
	flag.StringVar(&cfg.From, "from", "2026-01-01", "Inclusive registration date")
	flag.StringVar(&cfg.To, "to", time.Now().In(time.FixedZone("WIB", 7*3600)).Format("2006-01-02"), "Inclusive registration date")
	flag.IntVar(&cfg.Workers, "workers", 8, "Global concurrent jobs and maximum HTTP requests")
	flag.IntVar(&cfg.PerHost, "per-host", 1, "Concurrent HTTP requests per hostname; initial limit with auto-balance")
	flag.BoolVar(&cfg.AutoBalance, "auto-balance", false, "Allocate case and HTTP concurrency by remaining backlog, reallocating as courts finish")
	flag.IntVar(&cfg.MaxPerHost, "max-per-host", 8, "Maximum automatic concurrency when auto-balance is enabled; spacing/backoff still apply")
	flag.IntVar(&cfg.CasesPerCourt, "cases-per-court", 1, "Concurrent cases with independent cookie jars")
	flag.DurationVar(&cfg.MinInterval, "min-interval", time.Second, "Request-start spacing floor; 0 disables fixed spacing, while robots and failure backoff still apply")
	flag.DurationVar(&cfg.Timeout, "timeout", 12*time.Second, "Full individual HTTP request deadline")
	flag.DurationVar(&cfg.Duration, "duration", 0, "Total network collection deadline; 0 or omitted means no overall time limit")
	flag.Int64Var(&cfg.MaxBytes, "max-bytes", 20_000_000, "Maximum encoded and decoded response bytes")
	flag.IntVar(&cfg.MaxCases, "max-cases", 0, "Per-court case cap for a pilot; 0 means unlimited")
	flag.BoolVar(&cfg.Attachments, "attachments", false, "Archive observed case PDF/ZIP links")
	flag.BoolVar(&cfg.ListingOnly, "listing-only", false, "Collect listings without case tabs")
	flag.BoolVar(&cfg.Refresh, "refresh", false, "Refetch completed cases and saved tabs")
	flag.BoolVar(&cfg.SkipCompleteCourts, "skip-complete-courts", false, "Verify saved complete courts locally and skip all their HTTP requests")
	flag.BoolVar(&cfg.RegistryFallback, "registry-fallback", false, "Use the public registry when date filtering is unsupported; select cohort details locally")
	flag.BoolVar(&cfg.RegistryOnly, "registry-only", false, "Use the full public registry without requesting date filters")
	flag.BoolVar(&cfg.StopBeforeFrom, "stop-before-from", true, "Stop descending registry pagination at the first registration before --from; observed order reversals retain exhaustive traversal")
	flag.BoolVar(&cfg.All, "all", false, "Select every previously identity-verified public endpoint")
	flag.Var(&names, "court", "Exact court name; repeatable")
	flag.BoolVar(&cfg.Plan, "plan", false, "Write scope manifest without contacting courts")
	flag.Parse()
	if cfg.Profile != "full" && !reducedProfile(cfg.Profile) {
		fmt.Fprintln(os.Stderr, "profile must be full, survival or process")
		return 1
	}
	if reducedProfile(cfg.Profile) {
		cfg.Attachments = false
	}
	if cfg.AutoBalance && (cfg.MaxPerHost < max(cfg.PerHost, cfg.CasesPerCourt) || cfg.MaxPerHost > 64) {
		fmt.Fprintln(os.Stderr, "max-per-host must be at least per-host and cases-per-court, and at most 64")
		return 1
	}
	cfg.Courts = names
	from, e := time.Parse("2006-01-02", cfg.From)
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	to, e := time.Parse("2006-01-02", cfg.To)
	if e != nil || from.After(to) {
		fmt.Fprintln(os.Stderr, "invalid date bounds")
		return 1
	}
	if cfg.All == (len(cfg.Courts) > 0) || cfg.Workers < 1 || cfg.Workers > 512 || cfg.PerHost < 1 || cfg.PerHost > 64 || cfg.CasesPerCourt < 1 || cfg.CasesPerCourt > 64 || cfg.MinInterval < 0 || cfg.Timeout <= 0 || cfg.Duration < 0 || cfg.MaxBytes < 1 || cfg.MaxBytes > 50_000_000 || cfg.MaxCases < 0 {
		fmt.Fprintln(os.Stderr, "choose --all or --court; workers 1..512; per-host and cases-per-court 1..64; interval >=0; positive request timeout and byte limit; duration and case cap >=0")
		return 1
	}
	cfg.Output, _ = filepath.Abs(cfg.Output)
	cfg.Inventory, _ = filepath.Abs(cfg.Inventory)
	raw, e := os.ReadFile(cfg.Inventory)
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	selected, excluded, e := selectCourts(raw, cfg)
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	if e = os.MkdirAll(cfg.Output, 0755); e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	lock := filepath.Join(cfg.Output, "writer.lock")
	f, e := os.OpenFile(lock, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if e != nil {
		fmt.Fprintln(os.Stderr, "writer lock exists or output unwritable; verify any recorded process before resuming:", e)
		return 1
	}
	fmt.Fprintf(f, "{\"pid\":%d,\"started_utc\":%q}\n", os.Getpid(), utc())
	f.Close()
	defer os.Remove(lock)
	runID := time.Now().UTC().Format("20060102T150405.000000000Z")
	scopeValues := map[string]any{"from": cfg.From, "to": cfg.To, "attachments": cfg.Attachments, "inventory_sha256": hash(raw), "courts": selected}
	scopeID := hash([]byte(jsonString(scopeValues)))
	if reducedProfile(cfg.Profile) {
		scopeID = hash([]byte(scopeID + ":" + profilePolicy(cfg.Profile)))
	}
	manifestPath := filepath.Join(cfg.Output, "coverage_manifest.json")
	if old, err := os.ReadFile(manifestPath); err == nil {
		var previous map[string]any
		if json.Unmarshal(old, &previous) != nil || previous["scope_id"] != scopeID {
			fmt.Fprintln(os.Stderr, "scope differs: choose a new output directory")
			return 1
		}
	}
	exe, _ := os.Executable()
	exeBytes, _ := os.ReadFile(exe)
	manifest := map[string]any{"format": "sipp-go-v1", "run_id": runID, "created_utc": utc(), "scope_id": scopeID, "settings": cfg, "selected_count": len(selected), "excluded_count": len(excluded), "selected_courts": selected, "excluded_courts": excluded, "inventory_sha256": hash(raw), "executable_sha256": hash(exeBytes), "go_version": runtime.Version(), "logical_cpus": runtime.NumCPU(), "national_coverage_certified": false, "scope": "Registration cohort; case detail, every supported visible tab, optional observed PDF/ZIP attachments", "limitations": []string{"Bounded pilot selection is not a representative population sample.", "Independent sessions isolate case context; tabs of one case remain sequential.", "Reused case/tab observations retain original retrieval timestamps.", "Listing coverage uses stable filtered counts, an exhaustive registry, or the recorded descending-date stopping policy."}}
	if cfg.Profile == "survival" {
		manifest["scope"] = "Registration cohort; main detail, visible judgment and history tabs, selective termination evidence; no attachments"
		manifest["survival_policy"] = survivalPolicy
	}
	if cfg.Profile == "process" {
		manifest["scope"] = "Registration cohort; main detail, advertised judgment, history, hearing schedules, appointments and costs, selective termination evidence; no attachments"
		manifest["process_policy"] = processPolicy
	}
	if cfg.Plan {
		path := filepath.Join(cfg.Output, "plan_"+runID+".json")
		if err := atomicJSON(path, manifest); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		fmt.Println(jsonString(map[string]any{"selected": len(selected), "output": cfg.Output, "plan": true, "manifest": path, "skip_complete_courts": cfg.SkipCompleteCourts}))
		return 0
	}
	if e = atomicJSON(manifestPath, manifest); e == nil {
		e = atomicJSON(filepath.Join(cfg.Output, "coverage_manifest_"+runID+".json"), manifest)
	}
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	if e = atomicBytes(filepath.Join(cfg.Output, "inventory_"+hash(raw)[:16]+".json"), raw); e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	for _, name := range []string{"main.go", "parse.go", "http.go", "store.go", "collect.go", "survival.go", "diagnostics.go", "resume.go", "registry.go", "browser_verify.go", "browser_archive.go", "browser_cohort.go", "registry_boundary.go", "go.mod", "go.sum"} {
		if b, err := os.ReadFile(name); err == nil {
			if e = atomicBytes(filepath.Join(cfg.Output, "source_scripts", hash(b)[:16]+"_"+filepath.Base(name)), b); e != nil {
				fmt.Fprintln(os.Stderr, e)
				return 1
			}
		}
	}
	fmt.Println(jsonString(map[string]any{"pid": os.Getpid(), "selected": len(selected), "workers": cfg.Workers, "from": cfg.From, "to": cfg.To, "output": cfg.Output, "plan": cfg.Plan}))
	if cfg.Plan {
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := collectionContext(ctx, cfg.Duration)
	defer cancel()
	engine := newEngine(cfg)
	engine.cancel = cancel
	defer engine.transport.CloseIdleConnections()
	report, e := run(ctx, engine, selected, cfg.Output, runID)
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		return 1
	}
	delete(report, "courts")
	fmt.Println(jsonString(report))
	if complete, _ := report["complete_selected_scope"].(bool); !complete {
		return 2
	}
	return 0
}
func main() { os.Exit(command()) }
