package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/temoto/robotstxt"
	"golang.org/x/net/publicsuffix"
)

const userAgent = "AcademicSippArchive/2.0 (research collector)"

var robotAgents = []string{"AcademicSippArchive"}

type Metrics struct {
	Requests   atomic.Int64
	Bytes      atomic.Int64
	Errors     atomic.Int64
	Redirects  atomic.Int64
	Reused     atomic.Int64
	HTTPUS     atomic.Int64
	WaitUS     atomic.Int64
	StoreUS    atomic.Int64
	ParseUS    atomic.Int64
	CachedTabs atomic.Int64
}

func (m *Metrics) snapshot() map[string]any {
	return map[string]any{"requests": m.Requests.Load(), "decoded_bytes": m.Bytes.Load(), "errors": m.Errors.Load(), "redirects": m.Redirects.Load(), "reused_connections": m.Reused.Load(), "http_seconds_sum": float64(m.HTTPUS.Load()) / 1e6, "limiter_wait_seconds_sum": float64(m.WaitUS.Load()) / 1e6, "storage_seconds_sum": float64(m.StoreUS.Load()) / 1e6, "parse_seconds_sum": float64(m.ParseUS.Load()) / 1e6, "cached_tabs": m.CachedTabs.Load()}
}

type hostGate struct {
	mu        sync.Mutex
	active    int
	next      time.Time
	interval  time.Duration
	minimum   time.Duration
	cooldown  time.Time
	blocked   string
	successes int
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func (g *hostGate) acquire(ctx context.Context, limit int, robotsDelay time.Duration) error {
	return g.acquireDynamic(ctx, func() int { return limit }, robotsDelay)
}

func (g *hostGate) acquireDynamic(ctx context.Context, limit func() int, robotsDelay time.Duration) error {
	for {
		g.mu.Lock()
		if g.blocked != "" {
			msg := g.blocked
			g.mu.Unlock()
			return fmt.Errorf("origin_blocked:%s", msg)
		}
		now := time.Now()
		wait := time.Until(g.next)
		if d := time.Until(g.cooldown); d > wait {
			wait = d
		}
		if g.active < limit() && wait <= 0 {
			g.active++
			spacing := g.interval
			if robotsDelay > spacing {
				spacing = robotsDelay
			}
			g.next = now.Add(spacing)
			g.mu.Unlock()
			return nil
		}
		if wait < 10*time.Millisecond {
			wait = 10 * time.Millisecond
		}
		g.mu.Unlock()
		if e := sleepContext(ctx, wait); e != nil {
			return e
		}
	}
}
func (g *hostGate) release(status int, elapsed time.Duration, retryAfter string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	if status == 403 || status == 401 {
		g.blocked = fmt.Sprintf("http_%d", status)
	}
	if status == 429 {
		d := 60 * time.Second
		if n, e := strconv.Atoi(retryAfter); e == nil && time.Duration(n)*time.Second > d {
			d = time.Duration(n) * time.Second
		} else if t, e := http.ParseTime(retryAfter); e == nil && time.Until(t) > d {
			d = time.Until(t)
		}
		g.cooldown = time.Now().Add(d)
	}
	if status == 0 || status == 429 || status >= 500 {
		g.successes = 0
		g.interval = min(5*time.Second, max(g.minimum, 500*time.Millisecond, g.interval*2))
		return
	}
	// In zero-spacing mode, concurrency bounds outstanding work. A valid but
	// slow response alone must not compound an artificial delay on that host.
	if g.minimum > 0 && elapsed > 3*time.Second {
		g.interval = min(5*time.Second, max(g.minimum, 100*time.Millisecond, g.interval*5/4))
		g.successes = 0
		return
	}
	if status >= 200 && status < 400 {
		g.successes++
		if g.successes >= 16 {
			g.interval = max(g.minimum, g.interval*3/4)
			if g.minimum == 0 && g.interval < time.Millisecond {
				g.interval = 0
			}
			g.successes = 0
		}
	}
}

type policyEntry struct {
	ready chan struct{}
	data  *robotstxt.RobotsData
	delay time.Duration
	err   error
}
type Engine struct {
	hostConcurrency atomic.Int64
	cfg             Config
	transport       *http.Transport
	slots           chan struct{}
	mu              sync.Mutex
	hosts           map[string]*hostGate
	policies        map[string]*policyEntry
	cooldownsLoaded map[string]bool
	metrics         Metrics
	allowLocal      bool
	cancel          context.CancelFunc
}
type Session struct {
	engine    *Engine
	client    *http.Client
	store     *Store
	caseID    string
	routeBase string
	referer   string
}

func newEngine(c Config) *Engine {
	c.RobotsUnavailablePolicy = "strict"
	maximum := c.PerHost
	if c.AutoBalance {
		maximum = max(maximum, c.MaxPerHost)
	}
	t := &http.Transport{Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: c.Timeout, KeepAlive: 30 * time.Second}).DialContext, ForceAttemptHTTP2: true, MaxIdleConns: c.Workers * 4, MaxIdleConnsPerHost: maximum + 2, MaxConnsPerHost: maximum, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: c.Timeout, ResponseHeaderTimeout: c.Timeout, DisableCompression: true}
	e := &Engine{cfg: c, transport: t, slots: make(chan struct{}, c.Workers), hosts: map[string]*hostGate{}, policies: map[string]*policyEntry{}}
	e.hostConcurrency.Store(int64(c.PerHost))
	return e
}
func (e *Engine) session(s *Store) *Session {
	jar, _ := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	return &Session{engine: e, client: &http.Client{Transport: e.transport, Jar: jar, Timeout: e.cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, store: s}
}

type originCooldown struct {
	Origin    string  `json:"origin"`
	NotBefore string  `json:"not_before_utc"`
	Receipt   Receipt `json:"rate_limit_receipt"`
}

func cooldownPath(store *Store, u *url.URL) string {
	return filepath.Join(store.Dir, "network_cooldowns", hash([]byte(hostGateKey(u)))+".json")
}

// A restart must not forget an advertised Retry-After deadline. Only stopped
// augmentation metadata is read; the source base archive stays immutable.
func (s *Session) restoreCooldown(u *url.URL) error {
	if s.engine.cfg.Profile != "process" {
		return nil
	}
	key := cooldownPath(s.store, u)
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	if s.engine.cooldownsLoaded == nil {
		s.engine.cooldownsLoaded = map[string]bool{}
	}
	if s.engine.cooldownsLoaded[key] {
		return nil
	}
	body, err := os.ReadFile(key)
	if errors.Is(err, os.ErrNotExist) {
		s.engine.cooldownsLoaded[key] = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("read_origin_cooldown:%w", err)
	}
	var saved originCooldown
	if err = json.Unmarshal(body, &saved); err != nil {
		return fmt.Errorf("invalid_origin_cooldown:%w", err)
	}
	until, err := time.Parse(time.RFC3339Nano, saved.NotBefore)
	savedURL, urlErr := url.Parse(saved.Origin)
	if err != nil || urlErr != nil || hostGateKey(savedURL) != hostGateKey(u) || saved.Receipt.Status != 429 {
		return fmt.Errorf("invalid_origin_cooldown_identity")
	}
	if until.After(time.Now()) {
		gateKey := hostGateKey(u)
		g := s.engine.hosts[gateKey]
		if g == nil {
			g = &hostGate{interval: s.engine.cfg.MinInterval, minimum: s.engine.cfg.MinInterval}
			s.engine.hosts[gateKey] = g
		}
		g.mu.Lock()
		if until.After(g.cooldown) {
			g.cooldown = until
		}
		// Leave this host for a later run instead of occupying a court worker.
		g.blocked = "http_429_persisted_cooldown"
		g.mu.Unlock()
	}
	s.engine.cooldownsLoaded[key] = true
	return nil
}
func (e *Engine) destination(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil {
		return nil, fmt.Errorf("unsupported_url")
	}
	if !strings.HasSuffix(strings.ToLower(u.Hostname()), ".go.id") && !(e.allowLocal && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost")) {
		return nil, fmt.Errorf("non_government_destination")
	}
	return u, nil
}
func hostGateKey(u *url.URL) string {
	key := strings.ToLower(u.Hostname())
	if p := u.Port(); p != "" && p != "80" && p != "443" {
		key += ":" + p
	}
	return key
}
func (e *Engine) gate(u *url.URL) *hostGate {
	key := hostGateKey(u)
	e.mu.Lock()
	defer e.mu.Unlock()
	g := e.hosts[key]
	if g == nil {
		g = &hostGate{interval: max(e.cfg.MinInterval, 500*time.Millisecond), minimum: e.cfg.MinInterval}
		if e.cfg.MinInterval == 0 {
			g.interval = 0
		}
		e.hosts[key] = g
	}
	return g
}
func (s *Session) raw(ctx context.Context, method, raw string, data url.Values, purpose string, delay time.Duration) (Page, error) {
	var p Page
	u, err := s.engine.destination(raw)
	if err != nil {
		return p, err
	}
	if err = s.restoreCooldown(u); err != nil {
		return p, err
	}
	g := s.engine.gate(u)
	waitStart := time.Now()
	if err = g.acquireDynamic(ctx, func() int {
		if s.store != nil && s.store.HTTPConcurrency.Load() > 0 {
			return int(s.store.HTTPConcurrency.Load())
		}
		return s.engine.cfg.PerHost
	}, delay); err != nil {
		return p, err
	}
	select {
	case s.engine.slots <- struct{}{}:
	case <-ctx.Done():
		g.release(0, 0, "")
		return p, ctx.Err()
	}
	wait := time.Since(waitStart)
	defer func() { <-s.engine.slots }()
	var reader io.Reader
	if data != nil {
		reader = strings.NewReader(data.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, raw, reader)
	if err != nil {
		g.release(0, 0, "")
		return p, err
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept-Encoding", "gzip")
	if ajaxPurpose(purpose) {
		// Published jQuery .load()/popup routes are AJAX endpoints. Some SIPP
		// versions return empty 201 or 403 when this standard header is absent.
		req.Header.Set("X-Requested-With", "XMLHttpRequest")
	}
	if previous, er := url.Parse(s.referer); er == nil && previous.Host == u.Host && previous.Scheme == u.Scheme {
		req.Header.Set("Referer", s.referer)
	}
	if data != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	start := time.Now()
	var ttfb time.Duration
	var reused bool
	trace := &httptrace.ClientTrace{GotFirstResponseByte: func() { ttfb = time.Since(start) }, GotConn: func(i httptrace.GotConnInfo) { reused = i.Reused }}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	r := Receipt{Started: start.UTC().Format(time.RFC3339Nano), Method: method, Purpose: purpose, URL: raw, WaitMS: float64(wait.Microseconds()) / 1000}
	r.RobotsUnavailablePolicy = s.engine.cfg.RobotsUnavailablePolicy
	r.CaseID = s.caseID
	r.AJAX = ajaxPurpose(purpose)
	s.engine.metrics.Requests.Add(1)
	resp, requestErr := s.client.Do(req)
	var body []byte
	retryAfter := ""
	if resp != nil {
		r.Status = resp.StatusCode
		r.ContentType = resp.Header.Get("Content-Type")
		if loc := resp.Header.Get("Location"); loc != "" {
			r.Redirect = absolute(raw, loc)
		}
		retryAfter = resp.Header.Get("Retry-After")
		r.RetryAfter = retryAfter
		body, err = io.ReadAll(io.LimitReader(resp.Body, s.engine.cfg.MaxBytes+1))
		resp.Body.Close()
		if err == nil && int64(len(body)) > s.engine.cfg.MaxBytes {
			err = fmt.Errorf("response_exceeds_max_bytes")
		}
		if err == nil {
			body, err = decodeHTTPBody(body, s.engine.cfg.MaxBytes)
		}
		if err != nil {
			requestErr = err
		}
	}
	elapsed := time.Since(start)
	gateStatus := r.Status
	if requestErr != nil && r.Status != 401 && r.Status != 403 && r.Status != 429 {
		gateStatus = 0
	}
	g.release(gateStatus, elapsed, retryAfter)
	r.Retrieved = utc()
	r.HTTPMS = float64(elapsed.Microseconds()) / 1000
	r.TTFBMS = float64(ttfb.Microseconds()) / 1000
	r.ReusedConnection = reused
	if requestErr != nil {
		r.Error = requestErr.Error()
	}
	if purpose == "robots" && r.Status == 403 {
		r.RobotsPolicyResolution = "unresolved_http_403"
	}
	if err = s.store.save(body, &r); err != nil {
		if s.engine.cancel != nil {
			s.engine.cancel()
		}
		return p, fmt.Errorf("archive_write_failed:%w", err)
	}
	if r.Status == 429 && s.engine.cfg.Profile == "process" {
		g.mu.Lock()
		until := g.cooldown.UTC().Format(time.RFC3339Nano)
		g.mu.Unlock()
		s.store.mu.Lock()
		err = atomicJSON(cooldownPath(s.store, u), originCooldown{Origin: u.Scheme + "://" + u.Host, NotBefore: until, Receipt: r})
		s.store.mu.Unlock()
		if err != nil {
			if s.engine.cancel != nil {
				s.engine.cancel()
			}
			return p, fmt.Errorf("archive_write_failed:rate_limit_receipt:%w", err)
		}
	}
	m := &s.engine.metrics
	m.Bytes.Add(int64(len(body)))
	m.HTTPUS.Add(elapsed.Microseconds())
	m.WaitUS.Add(wait.Microseconds())
	m.StoreUS.Add(int64(r.StoreMS * 1000))
	if reused {
		m.Reused.Add(1)
	}
	if r.Status >= 300 && r.Status < 400 {
		m.Redirects.Add(1)
	}
	if requestErr != nil || r.Status >= 400 {
		m.Errors.Add(1)
	}
	p = Page{URL: raw, Body: body, Receipt: r}
	return p, requestErr
}

// Some portals gzip an already-gzipped application response. Decode observed
// gzip layers, including mislabeled responses, with limits on every layer.
// CodeIgniter can also emit this complete plain-text PHP Notice before gzip.
// Match its entire observed structure; never scan through arbitrary HTML for
// embedded compressed content, especially scripts or verification pages.
var phpNoticePrefixRE = regexp.MustCompile(`\A<div style="border:1px solid #990000;padding-left:20px;margin:0 0 10px 0;">[\r\n\t ]*<h4>A PHP Error was encountered</h4>[\r\n\t ]*<p>Severity: Notice</p>[\r\n\t ]*<p>Message: [^<>\r\n]+</p>[\r\n\t ]*<p>Filename: [A-Za-z0-9_./-]+</p>[\r\n\t ]*<p>Line Number: [0-9]+</p>[\r\n\t ]*</div>[\r\n\t ]*`)

func phpNoticeGzipPrefix(body []byte) int {
	const maximumPrefix = 4096
	// Include two extra bytes to check that magic immediately follows the
	// bounded Notice; a longer prefix must remain untouched.
	end := min(len(body), maximumPrefix+2)
	m := phpNoticePrefixRE.FindIndex(body[:end])
	if m == nil || m[1] > maximumPrefix || m[1]+1 >= len(body) || body[m[1]] != 0x1f || body[m[1]+1] != 0x8b {
		return 0
	}
	return m[1]
}

func decodeHTTPBody(body []byte, maximum int64) ([]byte, error) {
	var notices []byte
	withNotices := func(b []byte) []byte {
		if len(notices) == 0 {
			return b
		}
		return append(append([]byte(nil), notices...), b...)
	}
	for layer := 0; ; layer++ {
		if int64(len(body))+int64(len(notices)) > maximum {
			return withNotices(body), fmt.Errorf("decoded_response_exceeds_max_bytes")
		}
		if prefix := phpNoticeGzipPrefix(body); prefix > 0 {
			notices = append(notices, body[:prefix]...)
			body = body[prefix:]
		}
		// A few SIPP deployments emit stray CR/LF bytes before compressed
		// output. Remove only an observed short prefix directly before magic;
		// preserve leading whitespace in ordinary uncompressed responses.
		prefix := 0
		for prefix < len(body) && prefix < 8 && (body[prefix] == '\r' || body[prefix] == '\n') {
			prefix++
		}
		if prefix+1 < len(body) && body[prefix] == 0x1f && body[prefix+1] == 0x8b {
			body = body[prefix:]
		}
		if len(body) < 2 || body[0] != 0x1f || body[1] != 0x8b {
			return withNotices(body), nil
		}
		if layer >= 3 {
			return withNotices(body), fmt.Errorf("too_many_gzip_layers")
		}
		z, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return withNotices(body), err
		}
		body, err = io.ReadAll(io.LimitReader(z, maximum-int64(len(notices))+1))
		z.Close()
		if err != nil {
			return withNotices(body), err
		}
	}
}

var robotsHTMLRE = regexp.MustCompile(`(?i)<(?:html|body|script|div|h[1-6])\b`)

func robotsChallengeBody(body []byte) bool {
	if robotsHTMLRE.Match(body) {
		return true
	}
	lower := strings.ToLower(string(body))
	for _, marker := range []string{"challenges.cloudflare.com", "cf-chl-", "verify you are human", "verifikasi pengunjung", "verifikasi keamanan", "bot verification", "performing security verification", "just a moment..."} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func (s *Session) policy(ctx context.Context, u *url.URL) (*policyEntry, error) {
	origin := u.Scheme + "://" + u.Host
	s.engine.mu.Lock()
	entry, exists := s.engine.policies[origin]
	if !exists {
		entry = &policyEntry{ready: make(chan struct{})}
		s.engine.policies[origin] = entry
	}
	s.engine.mu.Unlock()
	if exists {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-entry.ready:
			return entry, entry.err
		}
	}
	defer close(entry.ready)
	raw := origin + "/robots.txt"
	for hop := 0; hop < 5; hop++ {
		p, err := s.retryRaw(ctx, "GET", raw, nil, "robots", 0)
		if err != nil {
			entry.err = err
			return entry, err
		}
		status := p.Receipt.Status
		if status >= 300 && status < 400 {
			target, e := s.engine.destination(p.Receipt.Redirect)
			if e != nil || target.Hostname() != u.Hostname() || target.Port() != u.Port() {
				entry.err = fmt.Errorf("robots_cross_host_redirect_unresolved")
				return entry, entry.err
			}
			raw = target.String()
			continue
		}
		switch {
		case status == 404 || status == 410:
			entry.data, entry.err = robotstxt.FromBytes(nil)
		case status == 200 && !robotsChallengeBody(p.Body):
			entry.data, entry.err = robotstxt.FromBytes(p.Body)
		default:
			entry.err = fmt.Errorf("robots_unresolved_http_%d", status)
		}
		if entry.err == nil {
			for _, a := range robotAgents {
				entry.delay = max(entry.delay, entry.data.FindGroup(a).CrawlDelay)
			}
		}
		return entry, entry.err
	}
	entry.err = fmt.Errorf("robots_redirect_loop")
	return entry, entry.err
}
func (s *Session) fetch(ctx context.Context, method, raw string, data url.Values, purpose string) (Page, error) {
	var p Page
	for hop := 0; hop < 10; hop++ {
		raw = scopedPublicRoute(s.routeBase, raw)
		u, err := s.engine.destination(raw)
		if err != nil {
			return p, err
		}
		policy, err := s.policy(ctx, u)
		if err != nil {
			return p, err
		}
		for _, a := range robotAgents {
			if !policy.data.TestAgent(u.RequestURI(), a) {
				return p, fmt.Errorf("robots_disallowed")
			}
		}
		p, err = s.retryRaw(ctx, method, raw, data, purpose, policy.delay)
		if err != nil {
			return p, err
		}
		status := p.Receipt.Status
		if status == 301 || status == 302 || status == 303 || status == 307 || status == 308 {
			if p.Receipt.Redirect == "" {
				return p, fmt.Errorf("redirect_missing_location")
			}
			if status == 303 || ((status == 301 || status == 302) && method == "POST") {
				method = "GET"
				data = nil
			}
			raw = p.Receipt.Redirect
			if method == "GET" {
				if repaired := publishedMountRedirect(p.URL, raw, purpose); repaired != raw {
					if err := s.store.routeRepair(p.Receipt, repaired); err != nil {
						return p, err
					}
					raw = repaired
				}
			}
			continue
		}
		if status != 200 {
			return p, fmt.Errorf("http_%d", status)
		}
		if strings.Contains(strings.ToLower(p.Receipt.ContentType), "html") || bytes.HasPrefix(bytes.TrimSpace(p.Body), []byte("<")) {
			start := time.Now()
			var e error
			p.Doc, e = parseDocument(p.Body, p.Receipt.ContentType)
			s.engine.metrics.ParseUS.Add(time.Since(start).Microseconds())
			if e != nil {
				return p, e
			}
			lower := strings.ToLower(string(p.Body))
			for _, marker := range []string{"challenges.cloudflare.com", "cf-chl-", "verify you are human", "verifikasi pengunjung", "just a moment..."} {
				if strings.Contains(lower, marker) {
					return p, fmt.Errorf("visitor_verification_challenge")
				}
			}
			for _, n := range nodes(p.Doc, "") {
				if n.Data == "input" && strings.EqualFold(attr(n, "type"), "password") {
					return p, fmt.Errorf("authentication_form_returned")
				}
				if (n.Data == "h1" || n.Data == "h2") && (strings.Contains(strings.ToLower(content(n)), "error was encountered") || strings.EqualFold(content(n), "a database error occurred") || strings.EqualFold(content(n), "an uncaught exception was encountered")) {
					return p, fmt.Errorf("application_error_page_returned")
				}
			}
			path := strings.ToLower(u.Path)
			for _, segment := range strings.Split(path, "/") {
				if segment == "login" || segment == "auth" || segment == "signin" {
					return p, fmt.Errorf("authentication_required")
				}
			}
		}
		if !ajaxPurpose(purpose) {
			s.referer = p.URL
		}
		return p, nil
	}
	return p, fmt.Errorf("redirect_loop")
}

func ajaxPurpose(purpose string) bool {
	return purpose == "advanced_search_form" || (strings.HasPrefix(purpose, "show_") && purpose != "show_detil")
}

// Exact redirect repair already independently verified by mounted_client.py.
// The source is the published /sipp installation; no case identifier is changed.
func publishedMountRedirect(source, destination, purpose string) string {
	u, err := url.Parse(source)
	if err != nil || u.Scheme != "https" || u.Host != "pa-girimenang.go.id" || !strings.HasPrefix(u.Path, "/sipp/") {
		return destination
	}
	v, err := url.Parse(destination)
	if err != nil || v.Scheme != u.Scheme || v.Host != u.Host || v.User != nil {
		return destination
	}
	controller := strings.TrimPrefix(v.Path, "/")
	detail := (purpose == "case_detail" || purpose == "case_detail_rebound") && v.Path == "/detil_perkara"
	fragment := strings.HasPrefix(purpose, "show_") && controller != "" && !strings.Contains(controller, "/") && controller != "login" && controller != "auth" && controller != "signin" && u.Path == "/sipp/index.php/"+controller
	if !detail && !fragment {
		return destination
	}
	v.Path = "/sipp" + v.Path
	return v.String()
}

// Ordinary collection retries the same rate-limited request after Retry-After.
// Process augmentation hands a rate-limited host off instead: it retains the
// negative receipt and does not occupy one worker on repeated cooldowns. The
// host remains blocked for this run and its original cooldown is preserved.
func (s *Session) retryRaw(ctx context.Context, method, raw string, data url.Values, purpose string, delay time.Duration) (p Page, err error) {
	for attempt := 0; attempt < 3; attempt++ {
		p, err = s.raw(ctx, method, raw, data, purpose, delay)
		status := p.Receipt.Status
		if err != nil && strings.HasPrefix(err.Error(), "origin_blocked:") {
			break
		}
		if status == 429 && s.engine.cfg.Profile == "process" {
			u, parseErr := url.Parse(raw)
			if parseErr == nil {
				gate := s.engine.gate(u)
				gate.mu.Lock()
				if gate.blocked == "" {
					gate.blocked = "http_429_process_deferred"
				}
				gate.mu.Unlock()
			}
			break
		}
		retry := err != nil || status == 429 || status == 500 || status == 502 || status == 503 || status == 504 || status == 508
		if !retry || attempt == 2 || ctx.Err() != nil {
			break
		}
		if err = sleepContext(ctx, time.Duration(1<<attempt)*time.Second); err != nil {
			break
		}
	}
	return p, err
}
