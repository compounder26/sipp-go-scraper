package offline

// Raw completion proof deliberately does not call NormalizeCase: an ingested
// source row is not evidence that a source response satisfies completion rules.
import (
	"bufio"
	"bytes"
	"compress/gzip"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/html"
)

type CompletionFacts struct{ Court, Number, Registration, URL string }
type CompletionStore struct {
	Directory          string
	RecordIDs, SideIDs map[string]bool
}
type CompletionFrame struct {
	Order  []string
	Facts  map[string]CompletionFacts
	Stores []CompletionStore
}
type CompletionCoverage struct {
	Status               string   `json:"status"`
	ObservedAt           string   `json:"observed_at,omitempty"`
	BodySHA256           string   `json:"body_sha256,omitempty"`
	ExplicitEmpty        bool     `json:"-"`
	BodySHA256Candidates []string `json:"body_sha256_candidates,omitempty"`
}

func (c CompletionCoverage) MarshalJSON() ([]byte, error) {
	r := Row{"status": c.Status}
	if c.ObservedAt != "" {
		r["observed_at"] = c.ObservedAt
	}
	if c.BodySHA256 != "" {
		r["body_sha256"] = c.BodySHA256
	}
	if c.Status == "verified_response" {
		r["explicit_empty"] = c.ExplicitEmpty
	}
	if c.BodySHA256Candidates != nil {
		r["body_sha256_candidates"] = c.BodySHA256Candidates
	}
	return json.Marshal(r)
}

type CompletionCaseResult struct {
	Covered       bool                          `json:"covered"`
	Missing       []string                      `json:"missing"`
	Coverage      map[string]CompletionCoverage `json:"coverage"`
	Problems      []string                      `json:"problems"`
	SidecarStates []Row                         `json:"sidecar_states"`
}

type completionError struct{ Class, Message string }

func (e completionError) Error() string { return e.Message }
func completionErrorClass(err error) string {
	var e *completionError
	if errors.As(err, &e) {
		return e.Class
	}
	var value completionError
	if errors.As(err, &value) {
		return value.Class
	}
	return ""
}
func completionValueError(s string) error { return &completionError{"ValueError", s} }
func completionTypeError(s string) error  { return &completionError{"TypeError", s} }
func completionSourceError(err error) bool {
	switch completionErrorClass(err) {
	case "ValueError", "OSError", "FileNotFoundError", "PermissionError", "IsADirectoryError", "EOFError", "BadGzipFile":
		return true
	}
	return false
}
func completionIOError(err error, path string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	class := "OSError"
	if errors.Is(err, os.ErrNotExist) {
		class = "FileNotFoundError"
	}
	if errors.Is(err, os.ErrPermission) {
		class = "PermissionError"
	}
	return &completionError{class, filesystemError(err, path).Error()}
}

// Ordered objects preserve Python dict insertion order, including replacement
// of a duplicate key at its original position.
type completionMap struct {
	Values Row
	Keys   []string
}

// Entry points must call completionJSONPreflight on their original UTF-8 bytes
// before token decoding. encoding/json replaces invalid input and unpaired
// surrogates with U+FFFD; the decoded value cannot distinguish those cases from
// a legitimate U+FFFD already present in an archive.
func completionDecode(dec *json.Decoder) (any, error) {
	t, err := dec.Token()
	if err != nil {
		return nil, err
	}
	d, ok := t.(json.Delim)
	if !ok {
		return t, nil
	}
	if d == '{' {
		m := &completionMap{Values: Row{}}
		for dec.More() {
			t, e := dec.Token()
			if e != nil {
				return nil, e
			}
			k := t.(string)
			v, e := completionDecode(dec)
			if e != nil {
				return nil, e
			}
			if _, found := m.Values[k]; !found {
				m.Keys = append(m.Keys, k)
			}
			m.Values[k] = v
		}
		_, err = dec.Token()
		return m, err
	}
	if d == '[' {
		a := []any{}
		for dec.More() {
			v, e := completionDecode(dec)
			if e != nil {
				return nil, e
			}
			a = append(a, v)
		}
		_, err = dec.Token()
		return a, err
	}
	return nil, completionValueError("invalid JSON delimiter")
}

func completionJSONPreflight(raw []byte) error {
	if !utf8.Valid(raw) {
		return &CompletionReferenceRequired{Reason: "invalid JSON UTF-8 requires reference text decoder"}
	}
	hexUnit := func(start int) (uint16, bool) {
		if start+4 > len(raw) {
			return 0, false
		}
		var unit uint16
		for _, c := range raw[start : start+4] {
			unit <<= 4
			switch {
			case c >= '0' && c <= '9':
				unit += uint16(c - '0')
			case c >= 'a' && c <= 'f':
				unit += uint16(c - 'a' + 10)
			case c >= 'A' && c <= 'F':
				unit += uint16(c - 'A' + 10)
			default:
				return 0, false
			}
		}
		return unit, true
	}
	inString := false
	for i := 0; i < len(raw); i++ {
		if !inString {
			if raw[i] == '"' {
				inString = true
			}
			continue
		}
		if raw[i] == '"' {
			inString = false
			continue
		}
		if raw[i] != '\\' {
			continue
		}
		i++ // Skip escaped backslashes and all other one-character escapes.
		if i >= len(raw) || raw[i] != 'u' {
			continue
		}
		unit, valid := hexUnit(i + 1)
		if !valid {
			continue
		} // The ordinary decoder owns JSON syntax errors.
		i += 4
		if unit >= 0xdc00 && unit <= 0xdfff {
			return &CompletionReferenceRequired{Reason: "unpaired JSON low surrogate requires reference decoder"}
		}
		if unit < 0xd800 || unit > 0xdbff {
			continue
		}
		if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
			return &CompletionReferenceRequired{Reason: "unpaired JSON high surrogate requires reference decoder"}
		}
		low, valid := hexUnit(i + 3)
		if !valid || low < 0xdc00 || low > 0xdfff {
			return &CompletionReferenceRequired{Reason: "unpaired JSON high surrogate requires reference decoder"}
		}
		i += 6
	}
	return nil
}

func completionReadJSON(ctx context.Context, path string) (any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, completionIOError(err, path)
	}
	defer f.Close()
	if stat, e := f.Stat(); e == nil && stat.Size() > 8<<20 {
		return nil, &CompletionReferenceRequired{Reason: "large metadata object requires reference resource path"}
	}
	raw, err := io.ReadAll(io.LimitReader(&completionContextReader{ctx: ctx, r: f}, (8<<20)+1))
	if err != nil {
		return nil, completionIOError(err, path)
	}
	if len(raw) > 8<<20 {
		return nil, &CompletionReferenceRequired{Reason: "large metadata object requires reference resource path"}
	}
	raw = bytes.TrimPrefix(raw, []byte{239, 187, 191})
	if err = completionJSONPreflight(raw); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	v, err := completionDecode(dec)
	if err == nil {
		var extra any
		err = dec.Decode(&extra)
		if err == io.EOF {
			err = nil
		} else if err == nil {
			err = errors.New("Extra data")
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var reference *CompletionReferenceRequired
		if errors.As(err, &reference) {
			return nil, err
		}
		if strings.Contains(err.Error(), "invalid character 'N'") || strings.Contains(err.Error(), "invalid character 'I'") {
			return nil, &CompletionReferenceRequired{Reason: "Python non-finite JSON numeric domain"}
		}
		return nil, &CompletionReferenceRequired{Reason: "JSON syntax diagnostics require reference decoder: " + err.Error()}
	}
	return v, nil
}
func completionTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "NoneType"
	case *completionMap, Row:
		return "dict"
	case []any:
		return "list"
	case string:
		return "str"
	case bool:
		return "bool"
	case json.Number:
		if strings.ContainsAny(string(v.(json.Number)), ".eE") {
			return "float"
		}
		return "int"
	}
	return fmt.Sprintf("%T", v)
}
func completionMapping(v any) (*completionMap, error) {
	if m, ok := v.(*completionMap); ok {
		return m, nil
	}
	if m, ok := v.(map[string]any); ok {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		return &completionMap{m, keys}, nil
	}
	return nil, &completionError{"AttributeError", fmt.Sprintf("'%s' object has no attribute 'get'", completionTypeName(v))}
}
func completionOrMap(v any) (*completionMap, error) {
	if !completionTruth(v) {
		return &completionMap{Values: Row{}}, nil
	}
	return completionMapping(v)
}
func completionTruth(v any) bool {
	if m, ok := v.(*completionMap); ok {
		return len(m.Values) > 0
	}
	if n, ok := v.(json.Number); ok {
		if strings.ContainsAny(string(n), ".eE") {
			f, _ := strconv.ParseFloat(string(n), 64)
			return f != 0
		}
		return string(n) != "0" && string(n) != "-0"
	}
	return truth(v)
}
func completionFirst(a, b any) any {
	if completionTruth(a) {
		return a
	}
	return b
}
func completionList(v any) ([]any, error) {
	if !completionTruth(v) {
		return []any{}, nil
	}
	switch a := v.(type) {
	case []any:
		return append([]any{}, a...), nil
	case string:
		r := []any{}
		for _, c := range a {
			r = append(r, string(c))
		}
		return r, nil
	case *completionMap:
		r := []any{}
		for _, k := range a.Keys {
			r = append(r, k)
		}
		return r, nil
	}
	return nil, completionTypeError(fmt.Sprintf("'%s' object is not iterable", completionTypeName(v)))
}
func completionString(v any) (string, error) {
	if s, ok := v.(string); ok {
		return s, nil
	}
	return "", completionTypeError("expected a string")
}
func completionIdentity(v any) (string, CompletionFacts, error) {
	m, err := completionMapping(v)
	if err != nil {
		return "", CompletionFacts{}, err
	}
	r := m.Values
	name := completionFirst(r["court_key"], r["court_name"])
	number, cid := r["case_number"], r["case_id"]
	if !completionTruth(name) || !completionTruth(number) || !completionTruth(cid) {
		return "", CompletionFacts{}, completionValueError("stable_case_identity_mismatch")
	}
	n, e := completionString(name)
	if e != nil {
		return "", CompletionFacts{}, e
	}
	num, e := completionString(number)
	if e != nil {
		return "", CompletionFacts{}, e
	}
	if cid != digestString(n+"\x00"+num) {
		return "", CompletionFacts{}, completionValueError("stable_case_identity_mismatch")
	}
	reg := completionFirst(r["register_date"], r["registration_date"])
	u := completionFirst(r["detail_url"], r["source_url"])
	str := func(v any) string {
		if v == nil {
			return ""
		}
		return pyStr(v)
	}
	return cid.(string), CompletionFacts{n, num, str(reg), str(u)}, nil
}
func completionSameFacts(a, b CompletionFacts) bool {
	return a.Court == b.Court && a.Number == b.Number && a.Registration == b.Registration
}
func completionWindow(v any) (bool, error) {
	if !completionTruth(v) {
		return false, nil
	}
	s, e := completionString(v)
	if e != nil {
		return false, e
	}
	return "2026-01-01" <= s && s < "2027-01-01", nil
}
func completionJournalLine(br *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, e := br.ReadSlice('\n')
		if len(line)+len(part) > 8<<20 {
			return nil, &CompletionReferenceRequired{Reason: "large journal page requires reference resource path"}
		}
		line = append(line, part...)
		if e == bufio.ErrBufferFull {
			continue
		}
		return line, e
	}
}
func completionStore(ctx context.Context, directory string) (CompletionStore, error) {
	s := CompletionStore{Directory: directory, RecordIDs: map[string]bool{}, SideIDs: map[string]bool{}}
	for _, sub := range []string{"cases", "process_status"} {
		dest := s.RecordIDs
		if sub == "process_status" {
			dest = s.SideIDs
		}
		if err := ctx.Err(); err != nil {
			return s, err
		}
		entries, err := os.ReadDir(filepath.Join(directory, sub))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return s, completionIOError(err, filepath.Join(directory, sub))
		}
		for _, p := range entries {
			if strings.HasSuffix(p.Name(), ".json") {
				dest[strings.TrimSuffix(p.Name(), ".json")] = true
			}
		}
	}
	return s, nil
}
func completionArchiveStores(ctx context.Context, archives []string, missing string) ([]CompletionStore, error) {
	stores := []CompletionStore{}
	err := completionWalkStores(ctx, archives, missing, func(s CompletionStore) error { stores = append(stores, s); return nil })
	return stores, err
}
func completionWalkStores(ctx context.Context, archives []string, missing string, visit func(CompletionStore) error) error {
	for _, archive := range archives {
		if err := ctx.Err(); err != nil {
			return err
		}
		courts := filepath.Join(archive, "courts")
		stat, e := os.Stat(courts)
		if e != nil || !stat.IsDir() {
			return completionValueError(missing + archive)
		}
		entries, e := os.ReadDir(courts)
		if e != nil {
			return completionIOError(e, courts)
		}
		for _, p := range entries {
			info, e := os.Stat(filepath.Join(courts, p.Name()))
			if e != nil {
				return completionIOError(e, filepath.Join(courts, p.Name()))
			}
			if !info.IsDir() {
				continue
			}
			directory, e := resolvedPath(filepath.Join(courts, p.Name()))
			if e != nil {
				return e
			}
			s, e := completionStore(ctx, directory)
			if e != nil {
				return e
			}
			if e = visit(s); e != nil {
				return e
			}
		}
	}
	return nil
}
func completionOverlayStores(ctx context.Context, overlays []string) ([]CompletionStore, error) {
	return completionArchiveStores(ctx, overlays, "overlay_missing_courts:")
}
func buildCompletionFrame(ctx context.Context, bases []string) (CompletionFrame, error) {
	f := CompletionFrame{Order: []string{}, Facts: map[string]CompletionFacts{}, Stores: []CompletionStore{}}
	add := func(cid string, facts CompletionFacts) error {
		if prior, ok := f.Facts[cid]; ok {
			if !completionSameFacts(prior, facts) {
				return completionValueError("base_identity_or_registration_conflict:" + cid)
			}
		} else {
			f.Order = append(f.Order, cid)
		}
		f.Facts[cid] = facts
		return nil
	}
	process := func(store CompletionStore) (CompletionFrame, error) {
		journal := filepath.Join(store.Directory, "listing_pages.jsonl")
		file, e := os.Open(journal)
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return f, completionIOError(e, journal)
		}
		if e == nil {
			br := bufio.NewReader(&completionContextReader{ctx: ctx, r: file})
			firstLine := true
			for {
				line, re := completionJournalLine(br)
				var reference *CompletionReferenceRequired
				if errors.As(re, &reference) {
					file.Close()
					return f, re
				}
				if firstLine {
					line = bytes.TrimPrefix(line, []byte{239, 187, 191})
					firstLine = false
				}
				if pe := completionJSONPreflight(line); pe != nil {
					file.Close()
					return f, pe
				}
				if len(bytes.TrimSpace(line)) > 0 {
					dec := json.NewDecoder(bytes.NewReader(line))
					dec.UseNumber()
					v, de := completionDecode(dec)
					if de != nil {
						file.Close()
						return f, &CompletionReferenceRequired{Reason: "journal JSON decoding requires reference: " + de.Error()}
					}
					var extra any
					if de = dec.Decode(&extra); de != io.EOF {
						file.Close()
						return f, &CompletionReferenceRequired{Reason: "journal JSON extra data diagnostics require reference"}
					}
					page, de := completionMapping(v)
					if de != nil {
						file.Close()
						return f, de
					}
					rows, de := completionList(page.Values["rows"])
					if de != nil {
						file.Close()
						return f, de
					}
					for _, row := range rows {
						m, de := completionMapping(row)
						if de != nil {
							file.Close()
							return f, de
						}
						inside, de := completionWindow(m.Values["register_date"])
						if de != nil {
							file.Close()
							return f, de
						}
						if inside {
							cid, facts, de := completionIdentity(row)
							if de != nil {
								file.Close()
								return f, de
							}
							if de = add(cid, facts); de != nil {
								file.Close()
								return f, de
							}
						}
					}
				}
				if re != nil {
					file.Close()
					if re != io.EOF {
						return f, completionIOError(re, journal)
					}
					break
				}
			}
		}
		// Shared deterministic contract: listing order, then sorted orphan IDs.
		ids := make([]string, 0, len(store.RecordIDs))
		for cid := range store.RecordIDs {
			ids = append(ids, cid)
		}
		sort.Strings(ids)
		for _, cid := range ids {
			if err := ctx.Err(); err != nil {
				return f, err
			}
			if _, ok := f.Facts[cid]; ok {
				continue
			}
			v, e := completionReadJSON(ctx, filepath.Join(store.Directory, "cases", cid+".json"))
			if e != nil {
				return f, e
			}
			r, e := completionMapping(v)
			if e != nil {
				return f, e
			}
			row, e := completionOrMap(r.Values["listing"])
			if e != nil {
				return f, e
			}
			inside, e := completionWindow(row.Values["register_date"])
			if e != nil {
				return f, e
			}
			if inside {
				actual, facts, e := completionIdentity(row)
				if e != nil {
					return f, e
				}
				if actual != cid {
					return f, completionValueError("base_case_filename_identity_mismatch:" + cid)
				}
				if e = add(cid, facts); e != nil {
					return f, e
				}
			}
		}
		return f, nil
	}
	err := completionWalkStores(ctx, bases, "base_missing_courts:", func(store CompletionStore) error {
		f.Stores = append(f.Stores, store)
		_, e := process(store)
		return e
	})
	return f, err
}

type completionContextReader struct {
	ctx context.Context
	r   io.Reader
}

type completionGzipInput struct {
	r    *bufio.Reader
	tail [8]byte
	n    uint64
}

func (r *completionGzipInput) record(p []byte) {
	for _, b := range p {
		r.tail[r.n%8] = b
		r.n++
	}
}
func (r *completionGzipInput) Read(p []byte) (int, error) {
	n, e := r.r.Read(p)
	r.record(p[:n])
	return n, e
}
func (r *completionGzipInput) ReadByte() (byte, error) {
	b, e := r.r.ReadByte()
	if e == nil {
		r.record([]byte{b})
	}
	return b, e
}
func (r *completionGzipInput) trailer() []byte {
	p := make([]byte, 8)
	for i := range p {
		p[i] = r.tail[(r.n+uint64(i))%8]
	}
	return p
}

func (r *completionContextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(p)
}

// Large objects spill to a private temporary file. Compressed input is streamed,
// so the normalizer's 64 MiB domain restriction is not inherited. A bounded
// number of materializations can run at once; all waits observe cancellation.
type completionBody struct {
	raw                      []byte
	temp, actual, sha        string
	size                     int64
	challenge, sourceFailure bool
}

func completionCheckClaims(receipt Row, size int64, sha string) error {
	want := completionFirst(receipt["decoded_body_sha256"], receipt["sha256"])
	claimed, ok := want.(string)
	if !ok || claimed == "" || claimed != sha {
		return completionValueError("body_hash_mismatch")
	}
	if !completionNumericEqual(receipt["decoded_bytes"], size) {
		return completionValueError("body_length_mismatch")
	}
	return nil
}

type completionReadSeeker interface {
	io.Reader
	io.Seeker
	io.Closer
}
type completionBytesReader struct{ *bytes.Reader }

func (completionBytesReader) Close() error { return nil }
func (b *completionBody) open() (completionReadSeeker, error) {
	if b.temp != "" {
		return os.Open(b.temp)
	}
	return completionBytesReader{bytes.NewReader(b.raw)}, nil
}
func (b *completionBody) cleanup() {
	if b.temp != "" {
		_ = os.Remove(b.temp)
	}
}

// Python bytes.strip() removes only these ASCII bytes. Use the immutable
// memory body directly; a spill keeps the bounded, cancellation-aware reader.
func (b *completionBody) empty(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if b.temp == "" {
		empty := len(bytes.Trim(b.raw, " \t\n\r\v\f")) == 0
		return empty, ctx.Err()
	}
	rd, err := b.open()
	if err != nil {
		return false, err
	}
	defer rd.Close()
	buf := make([]byte, 32<<10)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n, err := rd.Read(buf)
		if len(bytes.Trim(buf[:n], " \t\n\r\v\f")) > 0 {
			return false, nil
		}
		if err != nil {
			if err == io.EOF {
				return true, nil
			}
			return false, err
		}
	}
}

type completionCacheEntry struct {
	key   objectLogicalKey
	body  *completionBody
	bytes int
}
type completionObjectCache struct {
	mu                             sync.Mutex
	limit, bytes                   int
	index                          map[objectLogicalKey]*list.Element
	flights                        map[objectLogicalKey]chan struct{}
	lru                            list.List
	gate                           chan struct{}
	hits, misses, loads, evictions uint64
}

func newCompletionObjectCache(limit, workers int) *completionObjectCache {
	return &completionObjectCache{
		limit: limit, index: map[objectLogicalKey]*list.Element{},
		flights: map[objectLogicalKey]chan struct{}{}, gate: make(chan struct{}, min(8, max(1, workers))),
	}
}
func (c *completionObjectCache) Stats() ObjectCacheStats {
	if c == nil {
		return ObjectCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return ObjectCacheStats{c.hits, c.misses, c.loads, c.evictions, len(c.index), c.bytes, c.limit}
}
func (c *completionObjectCache) retain(k objectLogicalKey, b *completionBody) {
	size := 1024 + len(k.root) + len(k.path) + len(b.actual) + len(b.sha) + cap(b.raw)
	if b.temp != "" || size > c.limit || c.limit <= 0 {
		return
	}
	for c.bytes > c.limit-size {
		el := c.lru.Back()
		e := el.Value.(*completionCacheEntry)
		delete(c.index, e.key)
		c.bytes -= e.bytes
		c.lru.Remove(el)
		c.evictions++
	}
	c.index[k] = c.lru.PushFront(&completionCacheEntry{k, b, size})
	c.bytes += size
}
func (c *completionObjectCache) body(ctx context.Context, receipt Row, root string) (*completionBody, error) {
	if !completionTruth(receipt["body_gzip"]) {
		return nil, completionValueError("body_receipt_missing")
	}
	logical, ok := receipt["body_gzip"].(string)
	if !ok {
		return nil, completionTypeError("unsupported operand type(s) for /: 'WindowsPath' and '" + completionTypeName(receipt["body_gzip"]) + "'")
	}
	if !filepath.IsAbs(logical) {
		logical = filepath.Join(root, logical)
	}
	k := objectLogicalKey{root, logical}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if el := c.index[k]; el != nil {
			c.hits++
			c.lru.MoveToFront(el)
			b := el.Value.(*completionCacheEntry).body
			c.mu.Unlock()
			if e := completionCheckClaims(receipt, b.size, b.sha); e != nil {
				return nil, completionValueError(e.Error())
			}
			return b, nil
		}
		if done := c.flights[k]; done != nil {
			c.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		c.misses++
		done := make(chan struct{})
		c.flights[k] = done
		c.mu.Unlock()
		// Flights only announce completion, never a receipt-specific result.
		// Invalid claims cannot poison another receipt, and uncached/spilled
		// bodies are loaded privately so their temporary lifetimes never overlap.
		defer func() {
			c.mu.Lock()
			delete(c.flights, k)
			close(done)
			c.mu.Unlock()
		}()
		break
	}
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-c.gate }()
	c.mu.Lock()
	c.loads++
	c.mu.Unlock()
	b, e := completionLoadBody(ctx, receipt, root, logical)
	if e != nil {
		return nil, e
	}
	if e = completionCheckClaims(receipt, b.size, b.sha); e != nil {
		b.cleanup()
		return nil, completionValueError(e.Error())
	}
	if e = completionScanBody(ctx, b); e != nil {
		b.cleanup()
		return nil, e
	}
	c.mu.Lock()
	c.retain(k, b)
	c.mu.Unlock()
	return b, nil
}
func completionScanBody(ctx context.Context, body *completionBody) error {
	scan := func(re *regexp.Regexp) (bool, error) {
		if e := ctx.Err(); e != nil {
			return false, e
		}
		if body.temp == "" {
			found := re.Match(body.raw)
			return found, ctx.Err()
		}
		rd, e := body.open()
		if e != nil {
			return false, completionIOError(e, body.temp)
		}
		defer rd.Close()
		found := re.MatchReader(bufio.NewReader(&completionContextReader{ctx: ctx, r: rd}))
		return found, ctx.Err()
	}
	var err error
	body.challenge, err = scan(completionChallenge)
	if err != nil {
		return err
	}
	if !body.challenge {
		body.sourceFailure, err = scan(completionSourceFailure)
	}
	return err
}
func completionLoadBody(ctx context.Context, receipt Row, root, target string) (body *completionBody, err error) {
	f, e := os.Open(target)
	if e != nil {
		resolved, re := resolvedPath(target)
		if re != nil {
			return nil, re
		}
		if !withinRoot(root, resolved) {
			return nil, completionValueError("body_path_outside_source_root")
		}
		return nil, completionIOError(e, resolved)
	}
	defer f.Close()
	actual, e := openedFilePath(f, target)
	if e != nil {
		return nil, e
	}
	if !withinRoot(root, actual) {
		return nil, completionValueError("body_path_outside_source_root")
	}
	b := &completionBody{actual: actual}
	defer func() {
		if err != nil {
			b.cleanup()
		}
	}()
	var memory bytes.Buffer
	var disk *os.File
	defer func() {
		if disk != nil {
			disk.Close()
		}
	}()
	hash := sha256.New()
	write := func(p []byte) error {
		if e := ctx.Err(); e != nil {
			return e
		}
		if disk == nil && memory.Len()+len(p) > 2<<20 {
			var e error
			disk, e = os.CreateTemp("", "sipp-completion-body-*")
			if e != nil {
				return completionIOError(e, os.TempDir())
			}
			b.temp = disk.Name()
			if _, e = disk.Write(memory.Bytes()); e != nil {
				return e
			}
			memory = bytes.Buffer{}
		}
		if disk != nil {
			if _, e := disk.Write(p); e != nil {
				return e
			}
		} else {
			_, _ = memory.Write(p)
		}
		_, _ = hash.Write(p)
		b.size += int64(len(p))
		return nil
	}
	br := bufio.NewReader(&completionContextReader{ctx: ctx, r: f})
	buf := make([]byte, 64<<10)
	for {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		magic, e := br.Peek(2)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if e != nil && e != io.EOF {
			return nil, completionIOError(e, actual)
		}
		if e == io.EOF && len(magic) == 0 {
			break
		}
		if len(magic) < 2 || magic[0] != 31 || magic[1] != 139 {
			return nil, &completionError{"BadGzipFile", "Not a gzipped file (" + pythonBytes(magic) + ")"}
		}
		input := &completionGzipInput{r: br}
		gz, e := gzip.NewReader(input)
		if e != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(e, gzip.ErrHeader) {
				return nil, &CompletionReferenceRequired{Reason: "gzip header semantics require reference decoder"}
			}
			return nil, &completionError{"EOFError", "Compressed file ended before the end-of-stream marker was reached"}
		}
		gz.Multistream(false)
		crc := crc32.NewIEEE()
		var size uint32
		for {
			n, re := gz.Read(buf)
			if n > 0 {
				_, _ = crc.Write(buf[:n])
				size += uint32(n)
				if e = write(buf[:n]); e != nil {
					gz.Close()
					return nil, e
				}
			}
			if re != nil {
				gz.Close()
				if re != io.EOF {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					if errors.Is(re, io.ErrUnexpectedEOF) {
						return nil, &completionError{"EOFError", "Compressed file ended before the end-of-stream marker was reached"}
					}
					if errors.Is(re, gzip.ErrChecksum) {
						if input.n >= 8 && crc.Sum32() == binary.LittleEndian.Uint32(input.trailer()[:4]) {
							return nil, &completionError{"BadGzipFile", "Incorrect length of data produced"}
						}
						return nil, &completionError{"BadGzipFile", "CRC check failed"}
					}
					return nil, &CompletionReferenceRequired{Reason: "deflate diagnostic requires reference zlib decoder: " + re.Error()}
				}
				break
			}
		}
		_ = crc
		_ = size
		for {
			p, e := br.Peek(1)
			if e != nil {
				break
			}
			if p[0] != 0 {
				break
			}
			_, _ = br.Discard(1)
		}
	}
	if disk == nil {
		b.raw = memory.Bytes()
	}
	b.sha = hex.EncodeToString(hash.Sum(nil))
	return b, nil
}

const completionSpace = `[\t\n\v\f\r\x1c-\x1f \x{0085}\x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]`

func completionRE(pattern string) *regexp.Regexp {
	return regexp.MustCompile("(?i)" + strings.ReplaceAll(strings.TrimPrefix(pattern, "(?i)"), "i", "[iİı]"))
}

var completionChallenge = completionRE(`(?i)challenges\.cloudflare\.com|cf-chl-|verify you are human|verifikasi pengunjung|verifikasi keamanan|captcha|just a moment|type` + completionSpace + `*=` + completionSpace + `*["']?password`)
var completionSourceFailure = completionRE(`(?i)(?:^|[^\p{L}\p{N}_])(?:404|403|500|502|503|504)` + completionSpace + `+(?:not found|forbidden|internal server error|bad gateway|service unavailable|gateway timeout)|<title[^>]*>` + completionSpace + `*(?:error|not found|forbidden)|invalid (?:request|token)|sesi (?:anda )?(?:telah )?berakhir`)
var completionLoads = regexp.MustCompile(`\$\(` + completionSpace + `*['"](#[^'"]+)['"]` + completionSpace + `*\)` + completionSpace + `*\.load\(` + completionSpace + `*['"]([^'"]+)['"]`)
var completionShow = completionRE(`(?i)(?:^|/)(show_[a-z0-9_İı]+)(?:/|$)`)

func completionNumericEqual(v any, n int64) bool {
	switch x := v.(type) {
	case json.Number:
		if strings.ContainsAny(string(x), ".eE") {
			f, _ := strconv.ParseFloat(string(x), 64)
			return f == float64(n)
		}
		return string(x) == strconv.FormatInt(n, 10) || (n == 0 && string(x) == "-0")
	case float64:
		return x == float64(n)
	case int:
		return int64(x) == n
	case int64:
		return x == n
	case bool:
		return !x && n == 0 || x && n == 1
	}
	return false
}
func completionLengthInteger(v any) bool {
	switch x := v.(type) {
	case bool:
		return true
	case int:
		return x >= 0
	case int64:
		return x >= 0
	case json.Number:
		if strings.ContainsAny(string(x), ".eE") {
			return false
		}
		return !strings.HasPrefix(string(x), "-") || string(x) == "-0"
	}
	return false
}

type completionEvaluator struct {
	cache     *completionObjectCache
	mainCache *completionMainCache
}

func newCompletionEvaluator(cache *completionObjectCache) *completionEvaluator {
	if cache == nil {
		cache = newCompletionObjectCache(0, 1)
	}
	return &completionEvaluator{cache: cache}
}
func (e *completionEvaluator) checkedBody(ctx context.Context, value any, directory string, main bool) (*completionBody, string, error) {
	if !completionTruth(value) {
		return nil, "", completionValueError("receipt_decoded_length_missing")
	}
	m, err := completionMapping(value)
	if err != nil {
		return nil, "", err
	}
	r := m.Values
	if !completionLengthInteger(r["decoded_bytes"]) {
		return nil, "", completionValueError("receipt_decoded_length_missing")
	}
	status := r["status"]
	browser := false
	if completionNumericEqual(status, 0) {
		if r["method"] == "BROWSER" {
			browser = true
		} else {
			purpose, purposeExists := r["purpose"]
			if !purposeExists {
				purpose = ""
			}
			switch p := purpose.(type) {
			case string:
				browser = strings.Contains(p, "rendered_browser_dom")
			case []any:
				for _, v := range p {
					if v == "rendered_browser_dom" {
						browser = true
					}
				}
			case *completionMap:
				_, browser = p.Values["rendered_browser_dom"]
			default:
				return nil, "", completionTypeError("argument of type '" + completionTypeName(purpose) + "' is not iterable")
			}
		}
	}
	if !completionNumericEqual(status, 200) && !(main && browser) {
		return nil, "", completionValueError("unsuccessful_source_status:" + pyStr(status))
	}
	stampValue := r["retrieved_utc"]
	if s, ok := stampValue.(string); ok {
		stampValue = strings.TrimFunc(s, func(r rune) bool { return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f })
	}
	stamp, _ := Instant(stampValue).(string)
	if stamp == "" {
		return nil, "", completionValueError("source_capture_timestamp_missing")
	}
	body, err := e.cache.body(ctx, r, directory)
	if err != nil {
		return nil, "", err
	}
	if body.challenge {
		body.cleanup()
		return nil, "", completionValueError("challenge_or_authentication_response")
	}
	if body.sourceFailure {
		body.cleanup()
		return nil, "", completionValueError("source_error_response")
	}
	return body, stamp, nil
}

type completionMain struct {
	ObservedAt, BodySHA256 string
	Advertised             map[string]bool
	Unresolved             bool
}

func completionURLKind(value any) (string, error) {
	s := ""
	if completionTruth(value) {
		s = pyStr(value)
	}
	u, e := url.Parse(s)
	if e != nil {
		return "", &CompletionReferenceRequired{Reason: "Python URL parsing domain: " + e.Error()}
	}
	path := u.EscapedPath()
	if u.Opaque != "" {
		path = u.Opaque
	}
	if m := completionShow.FindStringSubmatch(path); m != nil {
		return fold.String(m[1]), nil
	}
	return "", nil
}
func completionURLJoin(base, ref string) (string, error) {
	u, e := url.Parse(ref)
	if e != nil {
		return "", &CompletionReferenceRequired{Reason: "Python URL reference domain: " + e.Error()}
	}
	if u.IsAbs() {
		return u.String(), nil
	}
	b, e := url.Parse(base)
	if e != nil {
		return "", &CompletionReferenceRequired{Reason: "Python URL base domain: " + e.Error()}
	}
	if b.Scheme != "" && b.Scheme != "http" && b.Scheme != "https" {
		return "", &CompletionReferenceRequired{Reason: "non-HTTP relative URL resolution"}
	}
	// urllib.urljoin preserves a network-path reference's path, including its
	// dot segments; it also preserves the base path for fragment/query-only refs.
	u.Scheme = b.Scheme
	if u.Host != "" {
		return u.String(), nil
	}
	u.Host = b.Host
	u.User = b.User
	if u.Path == "" {
		u.Path = b.Path
		u.RawPath = b.RawPath
		if u.RawQuery == "" && !u.ForceQuery {
			u.RawQuery = b.RawQuery
			u.ForceQuery = b.ForceQuery
		}
		return u.String(), nil
	}
	path := u.EscapedPath()
	var segments []string
	if strings.HasPrefix(path, "/") {
		segments = strings.Split(path, "/")
	} else {
		parts := strings.Split(b.EscapedPath(), "/")
		if len(parts) > 0 && parts[len(parts)-1] != "" {
			parts = parts[:len(parts)-1]
		}
		segments = append(parts, strings.Split(path, "/")...)
		if len(segments) > 2 {
			filtered := []string{segments[0]}
			for _, s := range segments[1 : len(segments)-1] {
				if s != "" {
					filtered = append(filtered, s)
				}
			}
			segments = append(filtered, segments[len(segments)-1])
		}
	}
	resolved := []string{}
	for _, s := range segments {
		switch s {
		case "..":
			if len(resolved) > 0 {
				resolved = resolved[:len(resolved)-1]
			}
		case ".":
		default:
			resolved = append(resolved, s)
		}
	}
	if len(segments) > 0 && (segments[len(segments)-1] == "." || segments[len(segments)-1] == "..") {
		resolved = append(resolved, "")
	}
	path = strings.Join(resolved, "/")
	if path == "" {
		path = "/"
	}
	decoded, e := url.PathUnescape(path)
	if e != nil {
		return "", &CompletionReferenceRequired{Reason: "URL path escape semantics"}
	}
	u.Path = decoded
	u.RawPath = path
	return u.String(), nil
}

// Token.Token discards duplicate attributes. Python HTMLParser reports them,
// and dict(attrs) retains the LAST href, including a valueless None attribute.
func completionAnchorHref(raw string) (string, error) {
	r := []rune(raw)
	i := 1
	for i < len(r) && !unicode.IsSpace(r[i]) && r[i] != '>' && r[i] != '/' {
		i++
	}
	href := ""
	space := func(c rune) bool { return unicode.IsSpace(c) || c >= 0x1c && c <= 0x1f }
	for i < len(r) {
		for i < len(r) && (space(r[i]) || r[i] == '/') {
			i++
		}
		if i >= len(r) || r[i] == '>' {
			break
		}
		start := i
		for i < len(r) && !space(r[i]) && r[i] != '=' && r[i] != '>' && r[i] != '/' {
			i++
		}
		if i == start {
			return "", &CompletionReferenceRequired{Reason: "malformed anchor attribute tokenization"}
		}
		name := strings.ToLower(string(r[start:i]))
		for i < len(r) && space(r[i]) {
			i++
		}
		present := false
		value := ""
		if i < len(r) && r[i] == '=' {
			present = true
			for i < len(r) && r[i] == '=' {
				i++
			}
			for i < len(r) && space(r[i]) {
				i++
			}
			if i < len(r) && (r[i] == '\'' || r[i] == '"') {
				quote := r[i]
				i++
				start = i
				for i < len(r) && r[i] != quote {
					i++
				}
				value = string(r[start:i])
				if i < len(r) {
					i++
				}
			} else {
				start = i
				for i < len(r) && !space(r[i]) && r[i] != '>' {
					i++
				}
				value = string(r[start:i])
			}
		}
		if name == "href" {
			if !present {
				return "", &completionError{"AttributeError", "'NoneType' object has no attribute 'startswith'"}
			}
			href = html.UnescapeString(value)
		}
	}
	return href, nil
}

type completionUTF8Reader struct {
	r       *bufio.Reader
	pending []byte
	buffer  [4]byte
}

func (r *completionUTF8Reader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if len(r.pending) > 0 {
			k := copy(p[n:], r.pending)
			n += k
			r.pending = r.pending[k:]
			continue
		}
		c, _, e := r.r.ReadRune()
		if e != nil {
			if n > 0 {
				return n, nil
			}
			return 0, e
		}
		if c < utf8.RuneSelf {
			p[n] = byte(c)
			n++
			continue
		}
		r.pending = utf8.AppendRune(r.buffer[:0], c)
	}
	return n, nil
}
func completionDecodedString(raw []byte) string { return string([]rune(string(raw))) }

// mainMarkup uses tokenizer events, rather than a repaired DOM. Only canonical
// completed table rows contribute explicit numbers; anchor text is independent.
func completionMainMarkup(ctx context.Context, body *completionBody) (map[string]bool, []string, map[string][]string, error) {
	rd, err := body.open()
	if err != nil {
		return nil, nil, nil, err
	}
	defer rd.Close()
	z := html.NewTokenizer(&completionUTF8Reader{r: bufio.NewReader(&completionContextReader{ctx: ctx, r: rd})})
	z.SetMaxBuf(2 << 20)
	numbers := map[string]bool{}
	anchors := map[string][]string{}
	order := []string{}
	active := ""
	inScript := false
	rawElement := ""
	markupBytes := 0
	// Account for retained state, not tokens already consumed. A long table
	// with ordinary discarded rows has constant live state.
	type mainFrame struct {
		tableFrame
		rowBytes, cellBytes, rowsBytes int
	}
	stack := []*mainFrame{}
	start := func(tok html.Token) {
		tag := tok.Data
		if tag == "a" {
			href := ""
			for _, a := range tok.Attr {
				if a.Key == "href" {
					href = a.Val
				}
			}
			if strings.HasPrefix(href, "#tabs") {
				active = href
				if _, ok := anchors[href]; !ok {
					anchors[href] = []string{}
					order = append(order, href)
					markupBytes += 128 + len(href)
				}
			}
		}
		if tag == "table" {
			if len(stack) > 0 && stack[len(stack)-1].cell != nil {
				stack[len(stack)-1].nested = true
			}
			stack = append(stack, &mainFrame{})
			markupBytes += 256
			return
		}
		if len(stack) == 0 {
			return
		}
		f := stack[len(stack)-1]
		switch tag {
		case "tr":
			markupBytes -= f.rowBytes + f.cellBytes
			f.rowBytes, f.cellBytes = 64, 0
			markupBytes += f.rowBytes
			f.row = []string{}
			f.cell = nil
			f.nested = false
		case "td", "th":
			markupBytes -= f.cellBytes
			f.cellBytes = 64
			markupBytes += f.cellBytes
			f.cell = []string{}
		case "br":
			if f.cell != nil {
				f.cell = append(f.cell, " ")
				f.cellBytes += 33
				markupBytes += 33
			}
		}
	}
	end := func(tag string) {
		if tag == "a" {
			active = ""
		}
		if len(stack) == 0 {
			return
		}
		f := stack[len(stack)-1]
		switch tag {
		case "td", "th":
			if f.cell != nil {
				if f.row != nil {
					value := strings.Clone(textValue(strings.Join(f.cell, " ")))
					f.row = append(f.row, value)
					f.rowBytes += len(value) + 32
					markupBytes += len(value) + 32
				}
				f.cell = nil
				markupBytes -= f.cellBytes
				f.cellBytes = 0
			}
		case "tr":
			if len(f.row) >= 2 && !f.nested && key(f.row[0]) == "nomor perkara" {
				f.rows = append(f.rows, f.row)
				f.rowsBytes += f.rowBytes
			} else {
				markupBytes -= f.rowBytes
			}
			markupBytes -= f.cellBytes
			f.rowBytes, f.cellBytes = 0, 0
			f.row = nil
			f.cell = nil
			f.nested = false
		case "table":
			for _, cells := range f.rows {
				if len(cells) < 2 || key(cells[0]) != "nomor perkara" {
					continue
				}
				canonical := true
				for _, c := range cells[1 : len(cells)-1] {
					if key(c) != "" {
						canonical = false
					}
				}
				if canonical {
					number := strings.Clone(strings.TrimFunc(cells[len(cells)-1], func(r rune) bool { return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f }))
					if !numbers[number] {
						markupBytes += len(number) + 128
					}
					numbers[number] = true
				}
			}
			markupBytes -= 256 + f.rowBytes + f.cellBytes + f.rowsBytes
			stack = stack[:len(stack)-1]
		}
	}
	for {
		if err = ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		tt := z.Next()
		if tt == html.ErrorToken {
			if z.Err() == html.ErrBufferExceeded {
				return nil, nil, nil, &CompletionReferenceRequired{Reason: "large HTML token requires reference parser"}
			}
			if z.Err() != io.EOF {
				return nil, nil, nil, z.Err()
			}
			break
		}
		rawToken := ""
		if tt == html.StartTagToken || tt == html.SelfClosingTagToken {
			rawToken = string(z.Raw())
		}
		tok := z.Token()
		isRuntimeRaw := func(s string) bool {
			switch s {
			case "textarea", "title", "xmp", "iframe", "noembed", "noframes", "plaintext":
				return true
			}
			return false
		}
		if tt == html.StartTagToken && isRuntimeRaw(tok.Data) {
			rawElement = tok.Data
		}
		if tt == html.EndTagToken && tok.Data == rawElement {
			rawElement = ""
		}
		if tt == html.TextToken && rawElement != "" && strings.Contains(tok.Data, "<") {
			return nil, nil, nil, &CompletionReferenceRequired{Reason: "embedded raw-text markup requires runtime-matched reference parser"}
		}
		if tt == html.StartTagToken && tok.Data == "script" {
			inScript = true
		}
		if tt == html.EndTagToken && tok.Data == "script" {
			inScript = false
		}
		if tt == html.TextToken && inScript && strings.Contains(strings.ToLower(tok.Data), "<script") {
			return nil, nil, nil, &CompletionReferenceRequired{Reason: "script escaped states require reference HTMLParser"}
		}
		if (tt == html.StartTagToken || tt == html.SelfClosingTagToken) && tok.Data == "a" {
			href, er := completionAnchorHref(rawToken)
			if er != nil {
				return nil, nil, nil, er
			}
			tok.Attr = []html.Attribute{{Key: "href", Val: href}}
		}
		switch tt {
		case html.StartTagToken:
			start(tok)
			if tok.Data != "script" && tok.Data != "style" && !isRuntimeRaw(tok.Data) {
				z.NextIsNotRawText()
			}
		case html.SelfClosingTagToken:
			start(tok)
			end(tok.Data)
			z.NextIsNotRawText()
		case html.EndTagToken:
			end(tok.Data)
		case html.TextToken:
			if active != "" {
				anchors[active] = append(anchors[active], tok.Data)
				markupBytes += len(tok.Data) + 32
			}
			if len(stack) > 0 && stack[len(stack)-1].cell != nil {
				f := stack[len(stack)-1]
				f.cell = append(f.cell, tok.Data)
				f.cellBytes += len(tok.Data) + 32
				markupBytes += len(tok.Data) + 32
			}
		}
		if markupBytes > 8<<20 {
			return nil, nil, nil, &CompletionReferenceRequired{Reason: "large retained main parser context requires reference resource path"}
		}
	}
	return numbers, order, anchors, nil
}
func completionMainLoads(ctx context.Context, body *completionBody, base string) (map[string]string, error) {
	rd, err := body.open()
	if err != nil {
		return nil, err
	}
	defer rd.Close()
	loads := map[string]string{}
	var offset int64
	loadBytes := 0
	for {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		_, e := rd.Seek(offset, io.SeekStart)
		if e != nil {
			return nil, e
		}
		m := completionLoads.FindReaderSubmatchIndex(bufio.NewReader(&completionContextReader{ctx: ctx, r: rd}))
		if m == nil {
			if e := ctx.Err(); e != nil {
				return nil, e
			}
			break
		}
		if m[3]-m[2] > 2<<20 || m[5]-m[4] > 2<<20 {
			return nil, &CompletionReferenceRequired{Reason: "large main route capture requires reference parser"}
		}
		get := func(a, b int) (string, error) {
			_, e := rd.Seek(offset+int64(a), io.SeekStart)
			if e != nil {
				return "", e
			}
			raw := make([]byte, b-a)
			_, e = io.ReadFull(rd, raw)
			return completionDecodedString(raw), e
		}
		target, e := get(m[2], m[3])
		if e != nil {
			return nil, e
		}
		ref, e := get(m[4], m[5])
		if e != nil {
			return nil, e
		}
		joined, e := completionURLJoin(base, ref)
		if e != nil {
			return nil, e
		}
		loads[target] = joined
		loadBytes += len(target) + len(joined) + 128
		if loadBytes > 8<<20 {
			return nil, &CompletionReferenceRequired{Reason: "large main route map requires reference resource path"}
		}
		offset += int64(m[1])
	}
	return loads, nil
}
func (e *completionEvaluator) checkedMain(ctx context.Context, receipt any, directory string, facts CompletionFacts) (*completionMain, error) {
	body, stamp, err := e.checkedBody(ctx, receipt, directory, true)
	if err != nil {
		return nil, err
	}
	defer body.cleanup()
	// Only look up native parser facts after revalidating the actual body and
	// every receipt claim. Capture time and expected identity are never cached.
	r, mapErr := completionMapping(receipt)
	if mapErr != nil {
		return nil, mapErr
	}
	baseValue, baseOK := r.Values["url"].(string)
	if baseOK || !completionTruth(r.Values["url"]) {
		cached, cacheErr := e.mainCache.get(body.sha, baseValue)
		if cacheErr != nil {
			return nil, cacheErr
		}
		if cached != nil {
			if len(cached.Numbers) != 1 || !cached.Numbers[facts.Number] {
				return nil, completionValueError("main_explicit_case_number_identity_mismatch")
			}
			return &completionMain{ObservedAt: stamp, BodySHA256: body.sha, Advertised: cached.Advertised, Unresolved: cached.Unresolved}, nil
		}
	}
	numbers, order, anchors, err := completionMainMarkup(ctx, body)
	if err != nil {
		return nil, err
	}
	if len(numbers) != 1 || !numbers[facts.Number] {
		return nil, completionValueError("main_explicit_case_number_identity_mismatch")
	}
	base := ""
	if completionTruth(r.Values["url"]) {
		var ok bool
		base, ok = r.Values["url"].(string)
		if !ok {
			return nil, completionTypeError("Cannot mix str and non-str arguments")
		}
	}
	loads, err := completionMainLoads(ctx, body, base)
	if err != nil {
		return nil, err
	}
	proof := &completionMain{ObservedAt: stamp, BodySHA256: body.sha, Advertised: map[string]bool{}}
	labels := map[string]string{"putusan": "show_putusan", "riwayat perkara": "show_riwayat_perkara", "jadwal sidang": "show_jadwal_sidang", "jadwal persidangan": "show_jadwal_sidang", "penetapan": "show_penetapan", "biaya perkara": "show_biaya_perkara"}
	for _, target := range order {
		label := key(strings.Join(anchors[target], " "))
		kind, e := completionURLKind(loads[target])
		if e != nil {
			return nil, e
		}
		if kind == "" {
			kind = labels[label]
		}
		if kind != "" {
			proof.Advertised[kind] = true
		} else if label != "data umum" && label != "informasi umum" && label != "informasi perkara" {
			proof.Unresolved = true
		}
	}
	if err := e.mainCache.put(body.sha, base, completionMainFacts{Numbers: numbers, Advertised: proof.Advertised, Unresolved: proof.Unresolved}); err != nil {
		return nil, err
	}
	return proof, nil
}

type completionSourceRecord struct {
	directory    string
	detail, side *completionMap
}

func (e *completionEvaluator) Evaluate(ctx context.Context, cid string, facts CompletionFacts, stores []CompletionStore, verifyObjects bool) (CompletionCaseResult, error) {
	result := CompletionCaseResult{Missing: []string{}, Coverage: map[string]CompletionCoverage{}, Problems: []string{}, SidecarStates: []Row{}}
	records := []completionSourceRecord{}
	var metadataBytes int64
	readRecord := func(path string) (any, error) {
		if stat, er := os.Stat(path); er == nil {
			metadataBytes += stat.Size() + 256
			if metadataBytes > 16<<20 {
				return nil, &CompletionReferenceRequired{Reason: "large per-case metadata set requires reference resource path"}
			}
		}
		return completionReadJSON(ctx, path)
	}
	// Identity/structure checks are a separate first phase, exactly as Python.
	for _, store := range stores {
		if er := ctx.Err(); er != nil {
			return result, er
		}
		if store.RecordIDs[cid] {
			path := filepath.Join(store.Directory, "cases", cid+".json")
			v, er := readRecord(path)
			if er != nil {
				return result, er
			}
			record, er := completionMapping(v)
			if er != nil {
				return result, er
			}
			listing, er := completionOrMap(record.Values["listing"])
			if er != nil {
				return result, er
			}
			actual, other, er := completionIdentity(listing)
			if er != nil {
				return result, er
			}
			if actual != cid || !completionSameFacts(other, facts) {
				return result, completionValueError("source_case_identity_or_registration_conflict:" + path)
			}
			if d := record.Values["detail"]; completionTruth(d) {
				if _, ok := d.(*completionMap); !ok {
					return result, &CompletionReferenceRequired{Reason: "Python dict conversion for non-object detail"}
				}
			}
			detail, er := completionOrMap(record.Values["detail"])
			if er != nil {
				return result, er
			}
			copyDetail := &completionMap{Values: Row{}, Keys: append([]string{}, detail.Keys...)}
			for k, v := range detail.Values {
				copyDetail.Values[k] = v
			}
			detail = copyDetail
			if completionTruth(record.Values["required_fragment_urls"]) {
				urls, er := completionList(detail.Values["required_fragment_urls"])
				if er != nil {
					return result, er
				}
				top, ok := record.Values["required_fragment_urls"].([]any)
				if !ok {
					return result, completionTypeError("can only concatenate list (not \"" + completionTypeName(record.Values["required_fragment_urls"]) + "\") to list")
				}
				detail.Values["required_fragment_urls"] = append(urls, top...)
			}
			if len(detail.Values) > 0 && (detail.Values["case_id"] != cid || detail.Values["case_number"] != facts.Number) {
				return result, completionValueError("source_detail_identity_mismatch:" + path)
			}
			records = append(records, completionSourceRecord{directory: store.Directory, detail: detail})
		}
		if store.SideIDs[cid] {
			path := filepath.Join(store.Directory, "process_status", cid+".json")
			v, er := readRecord(path)
			if er != nil {
				return result, er
			}
			side, er := completionMapping(v)
			if er != nil {
				return result, er
			}
			if side.Values["case_id"] != cid || side.Values["case_number"] != facts.Number {
				return result, completionValueError("sidecar_case_identity_mismatch:" + path)
			}
			records = append(records, completionSourceRecord{directory: store.Directory, side: side})
		}
	}
	required, explicit := map[string]bool{}, map[string]bool{}
	for _, k := range Kinds {
		required[k] = true
	}
	positives := map[string]CompletionCoverage{}
	mains := []*completionMain{}
	problem := func(s string) {
		if len(result.Problems) < 20 {
			result.Problems = append(result.Problems, s)
		}
	}
	unresolvedExplicit := false
	for _, record := range records {
		if er := ctx.Err(); er != nil {
			return result, er
		}
		detail := record.detail
		if detail == nil {
			detail = &completionMap{Values: Row{}}
		}
		var receipt any
		if record.detail != nil {
			receipt = detail.Values["detail_receipt"]
		} else {
			receipt = completionFirst(record.side.Values["main_source"], record.side.Values["main_receipt"])
		}
		fragments, er := completionList(detail.Values["fragments"])
		if er != nil {
			return result, er
		}
		urls, er := completionList(detail.Values["required_fragment_urls"])
		if er != nil {
			return result, er
		}
		byURL := map[string]any{}
		for _, v := range fragments {
			f, er := completionMapping(v)
			if er != nil {
				return result, er
			}
			u := f.Values["url"]
			if u == nil {
				byURL["\x00"] = f.Values["kind"]
			} else if s, ok := u.(string); ok {
				byURL[s] = f.Values["kind"]
			} else {
				return result, completionTypeError("unhashable type: '" + completionTypeName(u) + "'")
			}
		}
		for _, u := range urls {
			kind, er := completionURLKind(u)
			if er != nil {
				return result, er
			}
			if kind == "" {
				s := "\x00"
				if u != nil {
					var ok bool
					s, ok = u.(string)
					if !ok {
						return result, completionTypeError("unhashable type: '" + completionTypeName(u) + "'")
					}
				}
				v := byURL[s]
				if completionTruth(v) {
					var ok bool
					kind, ok = v.(string)
					if !ok {
						return result, completionTypeError("unhashable type: '" + completionTypeName(v) + "'")
					}
				}
			}
			if kind != "" {
				required[kind] = true
				explicit[kind] = true
			} else {
				problem("unresolved_explicit_required_route:" + pyStr(u))
				unresolvedExplicit = true
			}
		}
		if !verifyObjects {
			continue
		}
		var proof *completionMain
		if completionTruth(receipt) {
			proof, er = e.checkedMain(ctx, receipt, record.directory, facts)
			if er != nil {
				if !completionSourceError(er) {
					return result, er
				}
				problem("main:" + er.Error())
			} else {
				skippedValue, skippedExists := detail.Values["skipped_tab_kinds"]
				if skippedExists {
					switch skippedValue.(type) {
					case nil, bool, json.Number:
						return result, completionTypeError("'" + completionTypeName(skippedValue) + "' object is not iterable")
					}
				}
				skipped, er := completionList(skippedValue)
				if er != nil {
					return result, er
				}
				for _, v := range skipped {
					for _, k := range Kinds {
						if v == k {
							proof.Advertised[k] = true
						}
					}
				}
				mains = append(mains, proof)
			}
		}
		if record.detail == nil {
			tabs, er := completionOrMap(record.side.Values["tabs"])
			if er != nil {
				return result, er
			}
			fragments = []any{}
			for _, kind := range tabs.Keys {
				tab, er := completionMapping(tabs.Values[kind])
				if er != nil {
					return result, er
				}
				status := tab.Values["status"]
				switch status.(type) {
				case *completionMap, []any:
					return result, completionTypeError("unhashable type: '" + completionTypeName(status) + "'")
				}
				result.SidecarStates = append(result.SidecarStates, Row{"kind": kind, "status": status, "updated_utc": record.side.Values["updated_utc"]})
				if status == "observed_data" || status == "observed_empty" {
					fragments = append(fragments, &completionMap{Values: Row{"kind": kind, "receipt": tab.Values["receipt"], "content_state": status}})
				}
			}
		}
		if proof == nil {
			continue
		}
		for _, v := range fragments {
			if er := ctx.Err(); er != nil {
				return result, er
			}
			fragment, er := completionMapping(v)
			if er != nil {
				return result, er
			}
			kind, ok := fragment.Values["kind"].(string)
			if !ok {
				if fragment.Values["kind"] == nil {
					continue
				}
				return result, completionTypeError("unhashable type: '" + completionTypeName(fragment.Values["kind"]) + "'")
			}
			if !required[kind] {
				continue
			}
			body, stamp, er := e.checkedBody(ctx, fragment.Values["receipt"], record.directory, false)
			if er == nil {
				empty, re := body.empty(ctx)
				if re != nil {
					body.cleanup()
					return result, re
				}
				if empty && fragment.Values["content_state"] != "observed_empty" {
					er = completionValueError("empty_response_not_explicitly_validated")
				}
				if er == nil {
					if old, found := positives[kind]; !found || stamp > old.ObservedAt {
						positives[kind] = CompletionCoverage{Status: "verified_response", ObservedAt: stamp, BodySHA256: body.sha, ExplicitEmpty: fragment.Values["content_state"] == "observed_empty"}
					}
				}
				body.cleanup()
			}
			if er != nil {
				if !completionSourceError(er) {
					return result, er
				}
				problem(kind + ":" + er.Error())
			}
		}
	}
	latest := ""
	for _, m := range mains {
		if m.ObservedAt > latest {
			latest = m.ObservedAt
		}
	}
	latestMains := []*completionMain{}
	for _, m := range mains {
		if m.ObservedAt == latest {
			latestMains = append(latestMains, m)
		}
	}
	kinds := make([]string, 0, len(required))
	for k := range required {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		if p, ok := positives[kind]; ok {
			result.Coverage[kind] = p
			continue
		}
		absent := verifyObjects && len(latestMains) > 0
		for _, m := range latestMains {
			if m.Unresolved || m.Advertised[kind] {
				absent = false
			}
		}
		if absent {
			hashes := map[string]bool{}
			for _, m := range latestMains {
				hashes[m.BodySHA256] = true
			}
			candidates := []string{}
			for h := range hashes {
				candidates = append(candidates, h)
			}
			sort.Strings(candidates)
			result.Coverage[kind] = CompletionCoverage{Status: "verified_not_advertised", ObservedAt: latest, BodySHA256Candidates: candidates}
			if explicit[kind] {
				result.Coverage[kind] = CompletionCoverage{Status: "explicit_required_response_missing"}
				result.Missing = append(result.Missing, kind)
			}
		} else {
			status := "missing_or_unknown"
			if !verifyObjects {
				status = "object_verification_not_requested"
			}
			result.Coverage[kind] = CompletionCoverage{Status: status}
			result.Missing = append(result.Missing, kind)
		}
	}
	result.Covered = verifyObjects && len(result.Missing) == 0 && !unresolvedExplicit
	return result, nil
}
