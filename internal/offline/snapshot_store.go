package offline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

type SnapshotOptions struct {
	Options
	Cutoff        string
	LandmarkDays  int
	Retrospective bool
}

type SnapshotStats struct {
	Engine  string  `json:"engine"`
	Cases   int     `json:"cases"`
	Rows    int     `json:"model_snapshots"`
	Workers int     `json:"workers"`
	Elapsed float64 `json:"elapsed_seconds"`
}

// Ordered exactly like the reference build_model_snapshot dictionary.
const snapshotColumns = `case_id TEXT
case_number TEXT
court_type TEXT
registration_date TEXT
prediction_cutoff_utc TEXT
prediction_day_jakarta TEXT
snapshot_label TEXT
temporal_mode TEXT
temporal_certification TEXT
same_day_event_policy TEXT
risk_state TEXT
recorded_decision_date TEXT
model_eligible INTEGER
model_eligibility_reason TEXT
biaya_perkara_source_status TEXT
biaya_perkara_observed_at TEXT
riwayat_perkara_source_status TEXT
riwayat_perkara_observed_at TEXT
jadwal_sidang_source_status TEXT
jadwal_sidang_observed_at TEXT
penetapan_source_status TEXT
penetapan_observed_at TEXT
putusan_source_status TEXT
putusan_observed_at TEXT
income_idr_to_date INTEGER
ledger_outflow_idr_to_date INTEGER
procedural_expense_idr_to_date INTEGER
refund_idr_to_date INTEGER
cost_transaction_count_to_date INTEGER
all_ledger_income_idr_to_date INTEGER
all_ledger_outflow_idr_to_date INTEGER
all_ledger_refund_idr_to_date INTEGER
all_ledger_transaction_count_to_date INTEGER
first_instance_procedural_expense_idr_to_date INTEGER
cost_scope_interpretation TEXT
history_event_count_to_date INTEGER
observed_scheduled_hearing_row_count INTEGER
observed_scheduled_hearing_day_count INTEGER
past_scheduled_hearing_row_count INTEGER
past_scheduled_hearing_day_count INTEGER
last_past_scheduled_hearing_date TEXT
schedule_history_matching_prior_hearing_day_count INTEGER
supported_hearing_day_interpretation TEXT
completed_hearing_session_count INTEGER
completed_hearing_day_count INTEGER
next_recorded_scheduled_hearing_date TEXT
first_hearing_setting_date TEXT
first_hearing_scheduled_date TEXT
first_hearing_set_by_date INTEGER
earliest_recorded_judge_appointment_date TEXT
earliest_day_recorded_judge_count INTEGER
earliest_roster_status TEXT
earliest_roster_interpretation TEXT
observed_active_judge_count INTEGER
observed_active_roster_status TEXT
active_roster_observed_at TEXT
judge_appointment_row_count_to_date INTEGER
scheduled_same_day_duplicate_row_count INTEGER`

func snapshotSchema(table string, empty bool) string {
	if empty {
		return "CREATE TABLE " + table + "(case_id TEXT,prediction_cutoff_utc TEXT,temporal_mode TEXT)"
	}
	return "CREATE TABLE " + table + "(" + strings.ReplaceAll(snapshotColumns, "\n", ",") + ",PRIMARY KEY(case_id,prediction_cutoff_utc,snapshot_label,temporal_mode))"
}

// Use one TEXT result per row rather than dozens of native syscall crossings.
// SQL and identifiers here are all internal constants, not command-line input.
func snapshotJSONSelect(fields string) string {
	var parts []string
	for _, field := range strings.Split(fields, ",") {
		parts = append(parts, "'"+field+"'", field)
	}
	return "SELECT json_object(" + strings.Join(parts, ",") + ")"
}

var errSnapshotChunkLimit = errors.New("snapshot chunk exceeds memory resource limit")

func loadSnapshotChunk(ctx context.Context, db *nativesqlite.DB, after string, limit int) ([]snapshotCase, error) {
	var cases []snapshotCase
	byID := map[string]int{}
	var bytes int64
	read := func(query string, args []any, visit func(Row) error) error {
		return db.Each(query, args, func(values []any) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw := stringValue(values[0])
			// Account for decoded maps/strings and field overhead, not only JSON.
			bytes += int64(len(raw))*4 + 512
			if bytes > 128<<20 {
				return fmt.Errorf("%w: input exceeds 128 MiB", errSnapshotChunkLimit)
			}
			row, err := decodeJSON([]byte(raw))
			if err != nil {
				return err
			}
			return visit(row)
		})
	}
	err := read(snapshotJSONSelect("case_id,case_number,court_type,registration_date")+" FROM cases WHERE case_id>? ORDER BY case_id LIMIT ?", []any{after, limit}, func(row Row) error {
		byID[stringValue(row["case_id"])] = len(cases)
		cases = append(cases, snapshotCase{caseRow: row, events: map[string][]Row{}, eventsBySource: map[string]map[string][]Row{}})
		return nil
	})
	if err != nil || len(cases) == 0 {
		return cases, err
	}
	ids := make([]string, len(cases))
	for i, c := range cases {
		ids[i] = stringValue(c.caseRow["case_id"])
	}
	wanted, args, err := sqliteWantedIDs(ids)
	if err != nil {
		return nil, err
	}
	for _, spec := range []struct{ table, fields string }{
		{"source_status", "case_id,source_id,kind,observed_at,status,quality_flags"},
		{"listing_observations", "case_id,observed_at"},
		{"cost_transactions", "case_id,source_id,transaction_date,ledger_stage,transaction_type,income_idr,expense_idr,quality_flags"},
		{"history_events", "case_id,source_id,event_date,event_type"},
		{"hearing_schedule", "case_id,source_id,scheduled_date"},
		{"first_hearing_settings", "case_id,source_id,setting_date,scheduled_date"},
		{"judge_appointments", "case_id,source_id,appointment_date,role,active_at_observation"},
		{"decision_dates", "case_id,source_id,decision_date,eligible_date,observed_at"},
	} {
		err = read(wanted+snapshotJSONSelect(spec.fields)+" FROM "+spec.table+" WHERE case_id IN(SELECT value FROM wanted) ORDER BY rowid", args, func(row Row) error {
			c := &cases[byID[stringValue(row["case_id"])]]
			if spec.table == "source_status" || spec.table == "listing_observations" {
				if stamp := stringValue(row["observed_at"]); stamp > c.latest {
					c.latest = stamp
				}
			}
			switch spec.table {
			case "source_status":
				c.sources = append(c.sources, row)
			case "listing_observations": // latest capture only; no event payload.
			default:
				c.events[spec.table] = append(c.events[spec.table], row)
				if c.eventsBySource[spec.table] == nil {
					c.eventsBySource[spec.table] = map[string][]Row{}
				}
				source := stringValue(row["source_id"])
				c.eventsBySource[spec.table][source] = append(c.eventsBySource[spec.table][source], row)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return cases, nil
}

func computeSnapshotChunk(ctx context.Context, cases []snapshotCase, opts SnapshotOptions) ([]Row, error) {
	type result struct {
		rows []Row
		err  error
	}
	results := make([]result, len(cases))
	jobs := make(chan int)
	var wg sync.WaitGroup
	var outputBytes atomic.Int64
	for worker := 0; worker < opts.Workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				func() {
					cutoffs, err := snapshotCutoffs(ctx, cases[i], opts.Cutoff, opts.LandmarkDays)
					if err != nil {
						results[i].err = err
						return
					}
					if len(cutoffs) > 4096 {
						results[i].err = errors.New("more than 4096 snapshot cutoffs for one case")
						return
					}
					for _, cutoff := range cutoffs {
						modes := []bool{false}
						if opts.Retrospective {
							modes = append(modes, true)
						}
						for _, retrospective := range modes {
							if err := ctx.Err(); err != nil {
								results[i].err = err
								return
							}
							row, err := computeSnapshot(cases[i], cutoff, retrospective)
							if err != nil {
								results[i].err = err
								return
							}
							// Include map/entry overhead in the shared output memory bound.
							raw, err := json.Marshal(row)
							if err != nil {
								results[i].err = err
								return
							}
							if outputBytes.Add(int64(len(raw))*3+int64(len(row))*64) > 128<<20 {
								results[i].err = fmt.Errorf("%w: output exceeds 128 MiB", errSnapshotChunkLimit)
								return
							}
							results[i].rows = append(results[i].rows, row)
						}
					}
				}()
			}
		}()
	}
	for i := range cases {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	var rows []Row
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		rows = append(rows, r.rows...)
	}
	return rows, nil
}

// MaterializeSnapshots requires stopped immutable archives and exclusive export
// ownership just like ingestion. Existing snapshots remain readable until the
// complete staged result is published atomically; stale metadata is committed
// first, so a stop/error can never certify the old table as current.
func MaterializeSnapshots(ctx context.Context, opts SnapshotOptions) (stats SnapshotStats, err error) {
	started := time.Now()
	stats.Engine = "go-native-snapshots"
	stats.Workers = opts.Workers
	defer func() { stats.Elapsed = time.Since(started).Seconds() }()
	if opts.Workers < 1 || opts.Workers > 16 {
		return stats, errors.New("workers must be between 1 and 16")
	}
	if opts.LandmarkDays < 0 || opts.LandmarkDays > 3652059 {
		return stats, errors.New("invalid landmark days")
	}
	if opts.Cutoff != "" && Instant(opts.Cutoff) == nil {
		return stats, errors.New("invalid prediction cutoff")
	}
	if len(opts.Archives) == 0 {
		return stats, errors.New("snapshot source archives are required")
	}
	database, err := resolveExisting(opts.Database)
	if err != nil {
		return stats, err
	}
	protected := append([]string{}, opts.Archives...)
	if opts.AuditLive != "" {
		protected = append(protected, filepath.Dir(opts.AuditLive))
	}
	for _, path := range protected {
		root, e := resolveExisting(path)
		if e != nil {
			return stats, e
		}
		rel, e := filepath.Rel(root, database)
		if e == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return stats, errors.New("database must be outside source archives")
		}
		if _, e := os.Stat(filepath.Join(root, "writer.lock")); !os.IsNotExist(e) {
			return stats, fmt.Errorf("archive has active/unresolved writer.lock: %s", root)
		}
	}
	if opts.Progress == nil {
		opts.Progress = io.Discard
	}
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	transfer, err := probeSQLite()
	if err != nil {
		return stats, err
	}
	fmt.Fprintf(opts.Progress, "Native SQLite %s: %s\n", nativesqlite.Version(), transfer)
	lockPath := filepath.Join(filepath.Dir(database), "export_writer.lock")
	if opts.ExternalLock {
		if _, e := os.Stat(lockPath); e != nil {
			return stats, errors.New("external export writer lease is missing")
		}
	} else {
		lock, e := os.OpenFile(lockPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return stats, e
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
	db, err := nativesqlite.Open(database, false)
	if err != nil {
		return stats, err
	}
	defer db.Close()
	version, err := db.Query("SELECT value FROM metadata WHERE key='version'")
	if err != nil {
		return stats, err
	}
	if len(version) != 1 || version[0][0] != Version {
		return stats, errors.New("unsupported process database version")
	}
	if err = db.Script("PRAGMA journal_mode=WAL;PRAGMA synchronous=NORMAL;BEGIN IMMEDIATE;INSERT OR REPLACE INTO metadata VALUES('model_snapshot_status','not_rebuilt_in_this_run');DROP TABLE IF EXISTS _native_model_snapshots;" + snapshotSchema("_native_model_snapshots", false) + ";COMMIT;"); err != nil {
		return stats, err
	}
	g := ingester{db: db, bulkJSONMode: transfer}
	after := ""
	for {
		if err = ctx.Err(); err != nil {
			return stats, err
		}
		var cases []snapshotCase
		var rows []Row
		var e error
		// Daily landmarks and heavily versioned cases can require a smaller
		// chunk. Retry without writing/checkpointing any partial result.
		for limit := 64; ; limit = max(1, limit/2) {
			cases, e = loadSnapshotChunk(ctx, db, after, limit)
			if e == nil {
				rows, e = computeSnapshotChunk(ctx, cases, opts)
			}
			if errors.Is(e, errSnapshotChunkLimit) && limit > 1 {
				continue
			}
			break
		}
		if e != nil {
			return stats, e
		}
		if len(cases) == 0 {
			break
		}
		if err = db.Exec("BEGIN IMMEDIATE"); err != nil {
			return stats, err
		}
		if err = g.bulkRows("_native_model_snapshots", rows, false); err != nil {
			db.Exec("ROLLBACK")
			return stats, err
		}
		if err = db.Exec("COMMIT"); err != nil {
			db.Exec("ROLLBACK")
			return stats, err
		}
		stats.Cases += len(cases)
		stats.Rows += len(rows)
		after = stringValue(cases[len(cases)-1].caseRow["case_id"])
		if stats.Cases%1024 == 0 {
			b, _ := json.Marshal(stats)
			fmt.Fprintln(opts.Progress, string(b))
		}
	}
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	if err = db.Exec("BEGIN IMMEDIATE"); err != nil {
		return stats, err
	}
	defer func() {
		if err != nil {
			db.Exec("ROLLBACK")
		}
	}()
	if err = db.Script("DROP TABLE IF EXISTS model_snapshots;" + snapshotSchema("model_snapshots", stats.Rows == 0) + ";"); err != nil {
		return stats, err
	}
	if stats.Rows > 0 {
		if err = db.Exec("INSERT INTO model_snapshots SELECT * FROM _native_model_snapshots"); err != nil {
			return stats, err
		}
	}
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	if err = db.Script("DROP TABLE _native_model_snapshots;INSERT OR REPLACE INTO metadata VALUES('model_snapshot_status','current');COMMIT;"); err != nil {
		return stats, err
	}
	return stats, nil
}
