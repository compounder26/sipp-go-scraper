package offline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

// Options describe offline immutable inputs. Native ingestion deliberately does
// not certify snapshots, the wide research schema, or collection completeness.
type Options struct {
	ExternalLock                            bool
	Archives                                []string
	Database, AuditLive, CaseList, From, To string
	Workers, BatchSize, Limit               int
	Progress                                io.Writer
}

type Stats struct {
	Engine          string  `json:"engine"`
	Format          string  `json:"format"`
	Database        string  `json:"database"`
	SQLite          string  `json:"sqlite_version"`
	Started         string  `json:"started_utc"`
	Finished        string  `json:"finished_utc,omitempty"`
	Processed       int     `json:"processed"`
	Unchanged       int     `json:"unchanged"`
	Rejected        int     `json:"rejected"`
	Skipped         int     `json:"skipped_outside_window"`
	ListingRows     int     `json:"listing_rows"`
	ListingRejected int     `json:"listing_rejected"`
	Elapsed         float64 `json:"elapsed_seconds"`
	Normalization   float64 `json:"normalization_wall_seconds"`
	Writer          float64 `json:"writer_wall_seconds"`
	Stopped         bool    `json:"stopped"`
}

type ingester struct {
	bulkJSONMode   sqliteTransferMode
	normalizer     *Normalizer
	db             *nativesqlite.DB
	opts           Options
	stats          Stats
	selected       map[string]bool
	allowed        map[string]bool
	started        time.Time
	progressBucket int
}

func utcNow() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000000+00:00") }
func stringValue(x any) string {
	if x == nil {
		return ""
	}
	s, _ := x.(string)
	return s
}
func objectValue(x any) map[string]any {
	m, _ := x.(map[string]any)
	if m == nil {
		return map[string]any{}
	}
	return m
}
func arrayValue(x any) []any { v, _ := x.([]any); return v }
func decodeJSON(raw []byte) (map[string]any, error) {
	var r map[string]any
	d := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(raw, []byte{239, 187, 191})))
	d.UseNumber()
	if err := d.Decode(&r); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, errors.New("input is not a JSON object")
	}
	var trailing any
	if err := d.Decode(&trailing); err != io.EOF {
		return nil, errors.New("trailing data in JSON input")
	}
	return r, nil
}

func resolveExisting(path string) (string, error) {
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(p)
}

// Resolve links in the nearest existing ancestor before creating anything.
func resolveDestination(path string) (string, error) {
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var suffix []string
	for {
		_, err = os.Lstat(p)
		if err == nil {
			break
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(p)
		if parent == p {
			return "", err
		}
		suffix = append(suffix, filepath.Base(p))
		p = parent
	}
	p, err = filepath.EvalSymlinks(p)
	if err != nil {
		return "", err
	}
	for i := len(suffix) - 1; i >= 0; i-- {
		p = filepath.Join(p, suffix[i])
	}
	return p, nil
}

func Ingest(ctx context.Context, opts Options) (stats Stats, err error) {
	if opts.Workers < 1 || opts.Workers > 16 {
		return stats, errors.New("workers must be between 1 and 16")
	}
	if opts.BatchSize < 1 {
		return stats, errors.New("batch size must be positive")
	}
	if opts.From == "" {
		opts.From = "2026-01-01"
	}
	if opts.To == "" {
		opts.To = "2027-01-01"
	}
	if _, e := time.Parse("2006-01-02", opts.From); e != nil {
		return stats, e
	}
	if _, e := time.Parse("2006-01-02", opts.To); e != nil {
		return stats, e
	}
	if opts.From >= opts.To {
		return stats, errors.New("registration window must have positive length")
	}
	if len(opts.Archives) == 0 {
		return stats, errors.New("at least one archive required")
	}
	if opts.Limit < 0 {
		return stats, errors.New("limit must not be negative")
	}
	if opts.Progress == nil {
		opts.Progress = io.Discard
	}
	for i, p := range opts.Archives {
		opts.Archives[i], err = resolveExisting(p)
		if err != nil {
			return stats, err
		}
		if _, e := os.Stat(filepath.Join(opts.Archives[i], "writer.lock")); !os.IsNotExist(e) {
			return stats, fmt.Errorf("archive has active/unresolved writer.lock: %s", p)
		}
		if info, e := os.Stat(filepath.Join(opts.Archives[i], "courts")); e != nil || !info.IsDir() {
			return stats, fmt.Errorf("missing courts directory: %s", p)
		}
	}
	opts.Database, err = resolveDestination(opts.Database)
	if err != nil {
		return stats, err
	}
	if opts.AuditLive != "" {
		opts.AuditLive, err = resolveExisting(opts.AuditLive)
		if err != nil {
			return stats, err
		}
	}
	protected := append([]string{}, opts.Archives...)
	if opts.AuditLive != "" {
		protected = append(protected, filepath.Dir(opts.AuditLive))
	}
	for _, root := range protected {
		rel, e := filepath.Rel(root, opts.Database)
		if e == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return stats, errors.New("database must be outside source archives")
		}
	}
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	transfer, err := probeSQLite()
	if err != nil {
		return stats, err
	}
	fmt.Fprintf(opts.Progress, "Native SQLite %s: %s\n", nativesqlite.Version(), transfer)
	if err = os.MkdirAll(filepath.Dir(opts.Database), 0755); err != nil {
		return stats, err
	}
	lockPath := filepath.Join(filepath.Dir(opts.Database), "export_writer.lock")
	if opts.ExternalLock {
		if _, e := os.Stat(lockPath); e != nil {
			return stats, errors.New("external export writer lease is missing")
		}
	} else {
		lock, e := os.OpenFile(lockPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return stats, fmt.Errorf("export writer lock unavailable: %w", e)
		}
		defer func() { lock.Close(); os.Remove(lockPath) }()
		body, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "started_utc": utcNow()})
		if _, e = lock.Write(body); e != nil {
			return stats, e
		}
		if e = lock.Sync(); e != nil {
			return stats, e
		}
	}
	if e := ctx.Err(); e != nil {
		return stats, e
	}
	db, e := nativesqlite.Open(opts.Database, false)
	if e != nil {
		return stats, e
	}
	defer db.Close()
	g := &ingester{db: db, opts: opts, bulkJSONMode: transfer, allowed: map[string]bool{}, started: time.Now(), normalizer: NewNormalizer(64 << 20)}
	g.stats = Stats{Engine: "go-native", Format: Version, SQLite: nativesqlite.Version(), Database: opts.Database, Started: utcNow()}
	defer func() {
		g.stats.Elapsed = time.Since(g.started).Seconds()
		g.stats.Stopped = errors.Is(err, context.Canceled)
		if err == nil {
			g.stats.Finished = utcNow()
		}
		stats = g.stats
	}()
	if g.selected, err = readSelection(opts.CaseList); err != nil {
		return stats, err
	}
	if err = g.initialize(); err != nil {
		return stats, err
	}
	for _, archive := range opts.Archives {
		courts, e := os.ReadDir(filepath.Join(archive, "courts"))
		if e != nil {
			return stats, e
		}
		for _, court := range courts {
			if !court.IsDir() {
				continue
			}
			if e = ctx.Err(); e != nil {
				return stats, e
			}
			root := filepath.Join(archive, "courts", court.Name())
			if err = g.journal(ctx, filepath.Join(root, "listing_pages.jsonl")); err != nil {
				return stats, err
			}
			if err = g.paths(ctx, filepath.Join(root, "cases"), false, false); err != nil {
				return stats, err
			}
			if err = g.paths(ctx, filepath.Join(root, "process_status"), false, true); err != nil {
				return stats, err
			}
		}
	}
	if opts.AuditLive != "" {
		if err = g.paths(ctx, opts.AuditLive, true, false); err != nil {
			return stats, err
		}
	}
	return g.stats, ctx.Err()
}

func (g *ingester) initialize() error {
	rows, err := g.db.Query("SELECT name FROM sqlite_master WHERE type='table' AND name='metadata'")
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		v, e := g.db.Query("SELECT value FROM metadata WHERE key='version'")
		if e != nil {
			return e
		}
		if len(v) > 0 && v[0][0] != Version {
			return errors.New("unsupported database version; use separate output")
		}
	}
	if err = g.db.Script("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;" + schemaSQL); err != nil {
		return err
	}
	for _, t := range EventTables {
		for _, c := range []string{"source_id", "case_id"} {
			suffix := "source"
			if c == "case_id" {
				suffix = "case"
			}
			if err = g.db.Exec("CREATE INDEX IF NOT EXISTS " + t + "_" + suffix + " ON " + t + "(" + c + ")"); err != nil {
				return err
			}
		}
	}
	if err = g.db.Exec("BEGIN IMMEDIATE"); err != nil {
		return err
	}
	defer g.db.Exec("ROLLBACK")
	for k, v := range map[string]string{"version": Version, "temporal_rule": "Event date is not publication date. Date-only cutoffs start Jakarta day; prior events use dates strictly before cutoff day. No censoring certification.", "model_snapshot_status": "not_rebuilt_in_this_run"} {
		if err = g.db.Exec("INSERT OR REPLACE INTO metadata VALUES(?,?)", k, v); err != nil {
			return err
		}
	}
	wide, err := g.db.Query("SELECT value FROM metadata WHERE key='casewide_export_status'")
	if err != nil {
		return err
	}
	if len(wide) > 0 {
		if err = g.db.Exec("INSERT OR REPLACE INTO metadata VALUES('casewide_export_status','interrupted')"); err != nil {
			return err
		}
		if err = g.db.Exec("INSERT OR REPLACE INTO metadata VALUES('casewide_export_updated_utc',?)", utcNow()); err != nil {
			return err
		}
		detail, e := g.db.Query("SELECT value FROM metadata WHERE key='casewide_export_detail'")
		if e != nil {
			return e
		}
		if len(detail) > 0 {
			var d map[string]any
			if json.Unmarshal([]byte(stringValue(detail[0][0])), &d) == nil && d != nil {
				d["status"] = "interrupted"
				b, _ := json.Marshal(d)
				if err = g.db.Exec("INSERT OR REPLACE INTO metadata VALUES('casewide_export_detail',?)", string(b)); err != nil {
					return err
				}
			}
		}
	}
	return g.db.Exec("COMMIT")
}

func readSelection(path string) (map[string]bool, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw = bytes.TrimPrefix(raw, []byte{239, 187, 191})
	selected := map[string]bool{}
	trim := bytes.TrimSpace(raw)
	if len(trim) > 0 && trim[0] == '[' {
		var values []any
		if err = json.Unmarshal(raw, &values); err != nil {
			return nil, err
		}
		for _, v := range values {
			if s, ok := v.(string); ok {
				selected[s] = true
			} else if r, ok := v.(map[string]any); ok {
				selected[stringValue(r["case_id"])] = true
			} else {
				return nil, errors.New("invalid selected case entry")
			}
		}
		return selected, nil
	}
	first := strings.SplitN(string(raw), "\n", 2)[0]
	if strings.Contains(first, "case_id") && strings.Contains(first, ",") {
		r := csv.NewReader(bytes.NewReader(raw))
		header, e := r.Read()
		if e != nil {
			return nil, e
		}
		pos := -1
		for i, c := range header {
			if c == "case_id" {
				pos = i
			}
		}
		if pos < 0 {
			return nil, errors.New("selection CSV missing case_id")
		}
		for {
			row, e := r.Read()
			if e == io.EOF {
				break
			}
			if e != nil {
				return nil, e
			}
			selected[row[pos]] = true
		}
		return selected, nil
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && line != "case_id" {
			selected[line] = true
		}
	}
	return selected, nil
}

func (g *ingester) permitted(id string) bool { return g.selected == nil || g.selected[id] }
func (g *ingester) reserve(id string) bool {
	if g.opts.Limit == 0 {
		return true
	}
	if g.opts.Limit > 0 && !g.allowed[id] && len(g.allowed) >= g.opts.Limit {
		return false
	}
	g.allowed[id] = true
	return true
}

func (g *ingester) journal(ctx context.Context, path string) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	before := g.stats
	committed := false
	defer func() {
		if !committed {
			g.stats = before
		}
	}()
	if err = g.db.Exec("BEGIN IMMEDIATE"); err != nil {
		return err
	}
	defer g.db.Exec("ROLLBACK")
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 65536), 64<<20)
	for scanner.Scan() {
		if err = ctx.Err(); err != nil {
			return err
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		page, e := decodeJSON(line)
		if e != nil {
			return e
		}
		receipt := objectValue(page["receipt"])
		observed := Instant(receipt["retrieved_utc"])
		for _, v := range arrayValue(page["rows"]) {
			row := objectValue(v)
			id := stringValue(row["case_id"])
			reg := stringValue(row["register_date"])
			if id == "" || reg < g.opts.From || reg >= g.opts.To || !g.permitted(id) || !g.reserve(id) {
				continue
			}
			if e = g.storeCase(caseFromListing(row)); e != nil {
				var identity *identityError
				if errors.As(e, &identity) {
					if e = g.quality(id, path, "listing_rejected", identity.Error()); e != nil {
						return e
					}
					g.stats.ListingRejected++
					continue
				}
				return e
			}
			stamp := stringValue(observed)
			if observed == nil {
				stamp = "None"
			}
			status := stringValue(row["listing_status"])
			if row["listing_status"] == nil {
				status = "None"
			}
			if e = g.insert("listing_observations", Row{"listing_observation_id": Digest([]byte(id + "|" + stamp + "|" + status)), "case_id": id, "observed_at": observed, "listing_status": row["listing_status"], "source_path": path}); e != nil {
				return e
			}
			g.stats.ListingRows++
		}
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	if err = g.db.Exec("COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

func caseFromListing(r map[string]any) Row {
	court := r["court_name"]
	if stringValue(court) == "" {
		court = r["court_key"]
	}
	reg := r["registration_date"]
	if stringValue(reg) == "" {
		reg = r["register_date"]
	}
	typ := r["court_type"]
	if stringValue(typ) == "" {
		name := strings.ToLower(stringValue(court))
		for _, p := range [][2]string{{"militer tinggi", "DILMILTI"}, {"militer", "DILMIL"}, {"tinggi tata usaha", "PTTUN"}, {"tata usaha", "PTUN"}, {"syar", "MS"}, {"agama", "PA"}, {"negeri", "PN"}} {
			if strings.Contains(name, p[0]) {
				typ = p[1]
				break
			}
		}
	}
	url := r["source_url"]
	if stringValue(url) == "" {
		url = r["detail_url"]
	}
	return Row{"case_id": r["case_id"], "case_number": r["case_number"], "court_name": court, "court_type": typ, "classification": r["classification"], "registration_date": reg, "source_url": url}
}

type identityError struct{ message string }

func (e *identityError) Error() string { return e.message }

func (g *ingester) storeCase(row Row) error {
	id, num, court := stringValue(row["case_id"]), stringValue(row["case_number"]), stringValue(row["court_name"])
	if id == "" || num == "" {
		return &identityError{"case_identity_missing"}
	}
	if court != "" && id != Digest([]byte(court+"\x00"+num)) {
		return &identityError{"stable_case_identity_mismatch"}
	}
	old, err := g.db.Query("SELECT case_number,court_name,registration_date FROM cases WHERE case_id=?", id)
	if err != nil {
		return err
	}
	if len(old) > 0 {
		r := old[0]
		reg := stringValue(row["registration_date"])
		if r[0] != num || (stringValue(r[1]) != "" && court != "" && r[1] != court) || (stringValue(r[2]) != "" && reg != "" && r[2] != reg) {
			return &identityError{"case_identity_or_registration_conflict"}
		}
	}
	return g.db.Exec(`INSERT INTO cases VALUES(?,?,?,?,?,?,?) ON CONFLICT(case_id) DO UPDATE SET court_type=COALESCE(excluded.court_type,cases.court_type),classification=COALESCE(excluded.classification,cases.classification),registration_date=COALESCE(cases.registration_date,excluded.registration_date)`, row["case_id"], row["case_number"], row["court_name"], row["court_type"], row["classification"], row["registration_date"], row["source_url"])
}

func (g *ingester) insert(table string, row Row) error {
	keys := make([]string, 0, len(row))
	for k := range row {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	values := make([]any, len(keys))
	marks := make([]string, len(keys))
	for i, k := range keys {
		values[i] = row[k]
		marks[i] = "?"
	}
	return g.db.Exec("INSERT OR IGNORE INTO "+table+"("+strings.Join(keys, ",")+") VALUES("+strings.Join(marks, ",")+")", values...)
}

func (g *ingester) quality(id, path, code, message string) error {
	return g.insert("quality_events", Row{"quality_id": Digest([]byte(id + "|" + path + "|" + code + "|" + message)), "case_id": id, "source_path": path, "code": code, "message": message})
}

func (g *ingester) source(row Row) (string, error) {
	old, err := g.db.Query(`SELECT source_id FROM source_status WHERE case_id=? AND kind=? AND observed_at IS ? AND origin=? AND status=? AND body_sha256 IS ? LIMIT 1`, row["case_id"], row["kind"], row["observed_at"], row["origin"], row["status"], row["body_sha256"])
	if err != nil {
		return "", err
	}
	if len(old) > 0 {
		return stringValue(old[0][0]), nil
	}
	if err = g.insert("source_status", row); err != nil {
		return "", err
	}
	return stringValue(row["source_id"]), nil
}

type preparedInput struct {
	path, sha, id      string
	result             Normalized
	err                error
	raw                []byte
	fatal              bool
	excluded           bool
	unchanged, skipped bool
}

func (g *ingester) paths(ctx context.Context, directory string, live, sidecar bool) error {
	entries, err := os.ReadDir(directory)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	known := map[string]string{}
	prefix := directory + string(os.PathSeparator)
	if err = g.db.Each("SELECT path,sha256 FROM inputs WHERE path>=? AND path<? AND version=?", []any{prefix, prefix + "\U0010ffff", Version}, func(r []any) error { known[stringValue(r[0])] = stringValue(r[1]); return nil }); err != nil {
		return err
	}
	var paths []string
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		if !g.permitted(id) {
			continue
		}
		if sidecar && g.opts.Limit > 0 && !g.allowed[id] {
			continue
		}
		if g.opts.Limit > 0 && len(g.allowed) >= g.opts.Limit && !g.allowed[id] {
			continue
		}
		paths = append(paths, filepath.Join(directory, e.Name()))
	}
	// Chunk boundaries bound both raw/parsed memory and the amount of work that
	// can remain after a stop request. Commit order follows source path order.
	// Amortize reconciliation and WAL commits without increasing simultaneous
	// normalizers. Retained input count is capped independently of worker count;
	// selected/limited runs below retain their serial reservation semantics.
	chunkSize := min(g.opts.Workers*16, 128)
	if chunkSize > g.opts.BatchSize {
		chunkSize = g.opts.BatchSize
	}
	// Limited selection reserves slots in deterministic order before another
	// input is read. In particular, unselected unreadable files must not abort it.
	if g.opts.Limit > 0 {
		chunkSize = 1
	}
	count := (len(paths) + chunkSize - 1) / chunkSize
	return runPreparedChunks(ctx, count, g.opts.Limit == 0,
		func(index int) preparedChunk {
			start := index * chunkSize
			return g.prepareInputs(paths[start:min(start+chunkSize, len(paths))], known, live, sidecar)
		},
		func(chunk preparedChunk) error { return g.consumeInputs(chunk, sidecar) })
}

func (g *ingester) report() {
	n := g.stats.Processed + g.stats.Unchanged + g.stats.Rejected
	if n/5000 > g.progressBucket {
		g.progressBucket = n / 5000
		g.stats.Elapsed = time.Since(g.started).Seconds()
		b, _ := json.Marshal(g.stats)
		fmt.Fprintln(g.opts.Progress, string(b))
	}
}

func (g *ingester) apply(p preparedInput) error {
	if err := g.db.Exec("SAVEPOINT input_record"); err != nil {
		return err
	}
	e := p.err
	if e == nil {
		e = g.applyNormalized(p.result)
	}
	if e != nil {
		if err := g.db.Exec("ROLLBACK TO input_record"); err != nil {
			return err
		}
		if err := g.db.Exec("RELEASE input_record"); err != nil {
			return err
		}
		// Database failures abort the run; they must never become input rejects.
		if strings.HasPrefix(e.Error(), "SQLite (") {
			return e
		}
		if err := g.quality(p.id, p.path, "input_rejected", "ValueError: "+e.Error()); err != nil {
			return err
		}
		g.stats.Rejected++
		return nil
	}
	if err := g.mark(p.path, p.sha); err != nil {
		return err
	}
	if err := g.db.Exec("RELEASE input_record"); err != nil {
		return err
	}
	g.stats.Processed++
	return nil
}

func (g *ingester) applyNormalized(n Normalized) error {
	if n.Case != nil {
		if err := g.storeCase(n.Case); err != nil {
			return err
		}
	}
	sourceMap := map[string]string{}
	for _, r := range n.Sources {
		id, err := g.source(r)
		if err != nil {
			return err
		}
		sourceMap[stringValue(r["source_id"])] = id
	}
	for _, table := range EventTables {
		for _, row := range n.Events[table] {
			source, ok := sourceMap[stringValue(row["source_id"])]
			if !ok {
				return errors.New("normalized event has no source")
			}
			row["source_id"] = source
			row["row_id"] = Digest([]byte(source + "|" + table + "|" + stringValue(row["event_key"])))
			if err := g.insert(table, row); err != nil {
				return err
			}
		}
	}
	for _, row := range n.Quality {
		if err := g.insert("quality_events", row); err != nil {
			return err
		}
	}
	return nil
}

func (g *ingester) mark(path, sha string) error {
	return g.db.Exec("INSERT OR REPLACE INTO inputs VALUES(?,?,?,?)", path, sha, Version, utcNow())
}

func (g *ingester) sidecar(path, sha string, raw []byte) error {
	record, err := decodeJSON(raw)
	if err != nil {
		return err
	}
	id := stringValue(record["case_id"])
	exists, err := g.db.Query("SELECT 1 FROM cases WHERE case_id=?", id)
	if err != nil {
		return err
	}
	if len(exists) == 0 {
		g.stats.Rejected++
		return g.quality(id, path, "sidecar_case_missing", "No base/listing case record was materialized")
	}
	main := objectValue(record["main_source"])
	if len(main) == 0 {
		main = objectValue(record["main_receipt"])
	}
	mainObserved := main["retrieved_utc"]
	attempt := record["updated_utc"]
	for _, key := range []string{"finished_utc", "retrieved_utc", "started_utc"} {
		if stringValue(attempt) == "" {
			attempt = record[key]
		}
	}
	mapping := map[string]string{"advertised_missing": "not_collected", "advertised_unknown": "access_unknown", "not_advertised": "not_advertised", "visibility_unknown": "visibility_unknown"}
	tabs := objectValue(record["tabs"])
	for _, kind := range Kinds {
		tab := objectValue(tabs[kind])
		status := stringValue(tab["status"])
		mapped := mapping[status]
		if mapped == "" {
			continue
		}
		receipt := objectValue(tab["receipt"])
		observed := attempt
		flags := []any{"collection_attempt_or_capture_time_not_value_publication_time"}
		if status == "not_advertised" || status == "advertised_missing" {
			observed = mainObserved
			if stringValue(observed) == "" {
				observed = attempt
			}
			flags = []any{"main_capture_time_not_value_publication_time"}
			if stringValue(mainObserved) == "" {
				flags = append(flags, "main_capture_time_missing_using_collection_attempt_time")
			}
			if stringValue(main["url"]) != "" {
				receipt["url"] = main["url"]
			}
		} else if stringValue(observed) == "" {
			observed = mainObserved
		}
		if stringValue(tab["error"]) != "" {
			flags = append(flags, tab["error"])
		}
		stamp := Instant(observed)
		if stamp == nil {
			flags = append(flags, "observation_time_missing")
		}
		sourceID := Digest([]byte(PythonJSON([]any{id, kind, stamp, "augmentation_status", mapped, "", path}, true)))
		_, err = g.source(Row{"source_id": sourceID, "case_id": id, "kind": kind, "observed_at": stamp, "origin": "augmentation_status", "status": mapped, "source_url": receipt["url"], "body_sha256": nil, "source_path": path, "row_count": 0, "quality_flags": PythonJSON(flags, true)})
		if err != nil {
			return err
		}
	}
	if err = g.mark(path, sha); err != nil {
		return err
	}
	g.stats.Processed++
	return nil
}
