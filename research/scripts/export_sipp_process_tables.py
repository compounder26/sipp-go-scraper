"""Stream stopped SIPP archives into versioned process SQLite and machine CSVs.

No HTTP requests; no source archive writes. Re-running resumes by input hash.
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import time
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
from pathlib import Path

from sipp_process_tables import (VERSION, KINDS, EVENT_TABLES, add_source, digest, export_csv_tables, flag,
    ingest_case_record, ingest_live_record, initialize_database, instant, insert, store_case, materialize_model_snapshots)


def selected_cases(path):
    if not path:
        return None
    path = Path(path)
    with path.open(encoding="utf-8-sig", newline="") as handle:
        first = handle.readline()
        handle.seek(0)
        if first.strip().startswith("["):
            data = json.load(handle)
            return {r["case_id"] if isinstance(r, dict) else str(r) for r in data}
        if "case_id" in first and "," in first:
            return {r["case_id"] for r in csv.DictReader(handle)}
        return {line.strip() for line in handle if line.strip() and line.strip() != "case_id"}


def input_done(db, path, sha):
    old = db.execute("SELECT sha256,version FROM inputs WHERE path=?", (str(path),)).fetchone()
    return bool(old and old[0] == sha and old[1] == VERSION)


def mark_input(db, path, sha):
    db.execute("INSERT OR REPLACE INTO inputs VALUES(?,?,?,?)", (str(path), sha, VERSION, datetime.now(timezone.utc).isoformat()))


def process_case_file(db, path, live=False, raw=None, record=None):
    raw = path.read_bytes() if raw is None else raw
    sha = digest(raw)
    if input_done(db, path, sha):
        return "unchanged"
    record = json.loads(raw.decode("utf-8-sig")) if record is None else record
    db.execute("SAVEPOINT case_input")
    try:
        if live:
            ingest_live_record(db, record, path)
        else:
            ingest_case_record(db, record, path)
        mark_input(db, path, sha)
        db.execute("RELEASE case_input")
        return "processed"
    except Exception as exc:
        db.execute("ROLLBACK TO case_input")
        db.execute("RELEASE case_input")
        case_id = record.get("case_id") or record.get("listing", {}).get("case_id")
        flag(db, case_id, path, "input_rejected", type(exc).__name__ + ": " + str(exc))
        return "rejected"


def normalize_batch(payload):
    """CPU worker: verify/normalize a bounded batch in an isolated memory DB."""
    items, lower, upper, live = payload
    db = initialize_database(":memory:")
    stats = {"processed": 0, "unchanged": 0, "rejected": 0, "skipped_outside_window": 0}
    try:
        for path_text, raw in items:
            path = Path(path_text)
            try:
                record = json.loads(raw.decode("utf-8-sig"))
                reg = record.get("registration_date") if live else record.get("listing", {}).get("register_date")
                if not reg or not lower <= reg < upper:
                    stats["skipped_outside_window"] += 1
                    continue
                outcome = process_case_file(db, path, live=live, raw=raw, record=record)
                stats[outcome] += 1
            except (ValueError, UnicodeError) as exc:
                flag(db, path.stem, path, "input_rejected", type(exc).__name__ + ": " + str(exc))
                stats["rejected"] += 1
        result = {}
        for table in ("cases", "source_status", *EVENT_TABLES, "quality_events", "inputs"):
            cursor = db.execute(f"SELECT * FROM {table}")
            result[table] = ([d[0] for d in cursor.description], [tuple(row) for row in cursor])
        return stats, result
    finally:
        db.close()


def merge_normalized_batch(db, result):
    """One writer preserves canonical original-receipt IDs across copied overlays."""
    columns, rows = result["cases"]
    for values in rows:
        store_case(db, dict(zip(columns, values)), live=True)
    source_map = {}
    columns, rows = result["source_status"]
    for values in rows:
        row = dict(zip(columns, values))
        source_id, _ = add_source(db, row["case_id"], row["kind"], row["observed_at"], row["origin"],
                                 row["status"], row["source_path"], {"url": row["source_url"]},
                                 row["body_sha256"], row["row_count"], json.loads(row["quality_flags"]))
        source_map[row["source_id"]] = source_id
    for table in EVENT_TABLES:
        columns, rows = result[table]
        remapped = []
        source_pos, row_pos, event_pos = columns.index("source_id"), columns.index("row_id"), columns.index("event_key")
        for values in rows:
            values = list(values)
            values[source_pos] = source_map[values[source_pos]]
            values[row_pos] = digest(f"{values[source_pos]}|{table}|{values[event_pos]}")
            remapped.append(values)
        if remapped:
            db.executemany(f"INSERT OR IGNORE INTO {table}({','.join(columns)}) VALUES({','.join('?' for _ in columns)})", remapped)
    for table in ("quality_events", "inputs"):
        columns, rows = result[table]
        if rows:
            db.executemany(f"INSERT OR {'REPLACE' if table == 'inputs' else 'IGNORE'} INTO {table}({','.join(columns)}) VALUES({','.join('?' for _ in columns)})", rows)


def parallel_case_files(db, pool, paths, args, selected, allowed, stats, started, live=False):
    """At most workers batches in flight; each batch has at most 64 records."""
    pending, batch = set(), []
    def drain(all_done=False):
        nonlocal pending
        if not pending:
            return
        completed, pending = wait(pending, return_when=FIRST_COMPLETED if not all_done else "ALL_COMPLETED")
        for future in completed:
            counters, result = future.result()  # worker failure stops, never silently loses a batch
            merge_normalized_batch(db, result)
            for name, count in counters.items():
                stats[name] = stats.get(name, 0) + count
            db.commit()
            processed = stats["processed"] + stats["unchanged"] + stats["rejected"]
            bucket = processed // 5000
            if bucket > stats.get("_progress_bucket", 0):
                stats["_progress_bucket"] = bucket
                print(json.dumps({"processed": stats["processed"], "unchanged": stats["unchanged"],
                                  "workers": args.workers, "elapsed_seconds": round(time.monotonic()-started)}), flush=True)
    def submit():
        nonlocal batch
        if batch:
            pending.add(pool.submit(normalize_batch, (batch, args.registered_from, args.registered_to, live)))
            batch = []
            if len(pending) >= args.workers:
                drain()
    for path in paths:
        cid = path.stem
        if selected is not None and cid not in selected:
            continue
        if args.limit is not None and cid not in allowed and len(allowed) >= args.limit:
            continue
        raw = path.read_bytes()
        if args.limit is not None and cid not in allowed:
            # Validate window before consuming a limited slot if no listing journal exists.
            record = json.loads(raw.decode("utf-8-sig"))
            reg = record.get("registration_date") if live else record.get("listing", {}).get("register_date")
            if not reg or not args.registered_from <= reg < args.registered_to:
                continue
        if args.limit is not None:
            allowed.add(cid)
        if input_done(db, path, digest(raw)):
            stats["unchanged"] += 1
            continue
        batch.append((str(path), raw))
        if len(batch) >= min(args.batch_size, 64):
            submit()
    submit()
    drain(all_done=True)


def ingest_process_status(db, path):
    """Preserve augmentation failures without assigning their time to reused data."""
    raw = path.read_bytes()
    sha = digest(raw)
    if input_done(db, path, sha):
        return "unchanged"
    record = json.loads(raw.decode("utf-8-sig"))
    case_id = record["case_id"]
    if not db.execute("SELECT 1 FROM cases WHERE case_id=?", (case_id,)).fetchone():
        flag(db, case_id, path, "sidecar_case_missing", "No base/listing case record was materialized")
        return "rejected"
    mapping = {"advertised_missing": "not_collected", "advertised_unknown": "access_unknown",
               "not_advertised": "not_advertised", "visibility_unknown": "visibility_unknown"}
    main_receipt = record.get("main_source") or record.get("main_receipt") or {}
    main_observed = main_receipt.get("retrieved_utc")
    attempt_observed = (record.get("updated_utc") or record.get("finished_utc") or record.get("retrieved_utc") or record.get("started_utc"))
    for kind, tab in (record.get("tabs") or {}).items():
        if kind not in KINDS or tab.get("status") not in mapping:
            continue  # observed/reused body gets the actual original receipt timestamp
        receipt = dict(tab.get("receipt") or {})
        if tab["status"] in {"not_advertised", "advertised_missing"}:
            observed = main_observed or attempt_observed
            flags = ["main_capture_time_not_value_publication_time"]
            if not main_observed:
                flags.append("main_capture_time_missing_using_collection_attempt_time")
            # Advertisement/absence is evidence from the main page, not a tab
            # receipt or an offline copying timestamp.
            receipt.pop("retrieved_utc", None)
            if main_receipt.get("url"):
                receipt["url"] = main_receipt["url"]
        else:
            observed = attempt_observed or main_observed
            flags = ["collection_attempt_or_capture_time_not_value_publication_time"]
            # Failed/deferred fresh attempts must not inherit a retained older
            # body receipt's timestamp. A positive body's own receipt is handled
            # by ingest_case_record and never reaches this branch.
            receipt.pop("retrieved_utc", None)
        if tab.get("error"):
            flags.append(str(tab["error"]))
        add_source(db, case_id, kind, observed, "augmentation_status", mapping[tab["status"]], path,
                   receipt=receipt, flags=flags)
    mark_input(db, path, sha)
    return "processed"


def stream_listing_journal(db, journal, selected, allowed, limit, lower, upper):
    """Latest listing sightings include filings whose detail was never collected."""
    # A journal is appendable; process line by line instead of trusting a prior whole-file hash.
    stats = {"listing_rows": 0, "listing_rejected": 0}
    with journal.open(encoding="utf-8-sig") as handle:
        for line in handle:
            if not line.strip():
                continue
            page = json.loads(line)
            receipt = page.get("receipt") or {}
            observed = instant(receipt.get("retrieved_utc"))
            for row in page.get("rows") or []:
                cid, reg = row.get("case_id"), row.get("register_date")
                if not cid or not reg or not lower <= reg < upper or (selected is not None and cid not in selected):
                    continue
                if limit is not None and cid not in allowed and len(allowed) >= limit:
                    continue
                allowed.add(cid)
                try:
                    store_case(db, {"listing": row})
                    insert(db, "listing_observations", {"listing_observation_id": digest(f"{cid}|{observed}|{row.get('listing_status')}"),
                           "case_id": cid, "observed_at": observed, "listing_status": row.get("listing_status"),
                           "source_path": str(journal)})
                    stats["listing_rows"] += 1
                except (ValueError, sqlite3.Error) as exc:
                    flag(db, cid, journal, "listing_rejected", str(exc))
                    stats["listing_rejected"] += 1
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--overlay-archive", type=Path, action="append", default=[])
    parser.add_argument("--audit-live", type=Path)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--csv-dir", type=Path)
    parser.add_argument("--case-list", type=Path)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--workers", type=int, default=1, help="Independent CPU normalizers; main SQLite remains one writer")
    parser.add_argument("--registered-from", default="2026-01-01")
    parser.add_argument("--registered-to", default="2027-01-01", help="exclusive upper date")
    parser.add_argument("--cutoff")
    parser.add_argument("--landmark-days", type=int)
    parser.add_argument("--retrospective-unverified", action="store_true")
    parser.add_argument("--no-csv", action="store_true")
    parser.add_argument("--skip-snapshots", action="store_true")
    parser.add_argument("--export-only", action="store_true", help="Export existing database without rereading source archives")
    parser.add_argument("--snapshots-prebuilt", action="store_true", help="Export current snapshots already built by the native stage; requires --export-only")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    if args.landmark_days is not None and args.landmark_days < 1:
        parser.error("--landmark-days must be positive")
    if not 1 <= args.workers <= 16:
        parser.error("--workers must be between 1 and 16")
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    if args.snapshots_prebuilt and (not args.export_only or args.skip_snapshots or args.cutoff or args.landmark_days or args.retrospective_unverified):
        parser.error("--snapshots-prebuilt requires --export-only and cannot change snapshot options")
    if args.cutoff and not instant(args.cutoff):
        parser.error("Invalid --cutoff")
    if not args.no_csv and not args.csv_dir:
        parser.error("--csv-dir is required unless --no-csv")
    archives = [a.resolve() for a in [args.archive, *args.overlay_archive]]
    for archive in ([] if args.export_only else archives):
        if (archive / "writer.lock").exists():
            parser.error(f"Archive has writer.lock; stop collection before offline export: {archive}")
        if not (archive / "courts").exists():
            parser.error(f"Missing courts directory: {archive}")
    args.database.parent.mkdir(parents=True, exist_ok=True)
    db = initialize_database(args.database)
    selected = selected_cases(args.case_list)
    allowed = set(selected or []) if args.limit is None else set()
    stats = {"format": VERSION, "started_utc": datetime.now(timezone.utc).isoformat(), "database": str(args.database.resolve()),
             "registration_from": args.registered_from, "registration_to_exclusive": args.registered_to,
             "selected_case_list": str(args.case_list.resolve()) if args.case_list else None, "limit": args.limit,
             "workers": args.workers,
             "processed": 0, "unchanged": 0, "rejected": 0, "listing_rows": 0, "listing_rejected": 0}
    started, pending = time.monotonic(), 0
    pool = ProcessPoolExecutor(max_workers=args.workers) if args.workers > 1 and not args.export_only else None
    for archive in ([] if args.export_only else archives):
        for court in sorted((archive / "courts").iterdir()):
            if not court.is_dir():
                continue
            journal = court / "listing_pages.jsonl"
            if journal.exists():
                listing_stats = stream_listing_journal(db, journal, selected, allowed, args.limit,
                                                      args.registered_from, args.registered_to)
                for name, count in listing_stats.items():
                    stats[name] += count
                db.commit()
            case_paths = sorted((court / "cases").glob("*.json"))
            if pool:
                parallel_case_files(db, pool, case_paths, args, selected, allowed, stats, started)
                case_paths = []
            for path in case_paths:
                cid = path.stem
                if selected is not None and cid not in selected:
                    continue
                if args.limit is not None and cid not in allowed and len(allowed) >= args.limit:
                    continue
                # Registry export includes only the selected 2026 window.
                raw_bytes = path.read_bytes()
                record = json.loads(raw_bytes.decode("utf-8-sig"))
                reg = record.get("listing", {}).get("register_date")
                if not reg or not args.registered_from <= reg < args.registered_to:
                    continue
                allowed.add(cid)
                outcome = process_case_file(db, path, raw=raw_bytes, record=record)
                stats[outcome] += 1
                pending += 1
                if pending >= args.batch_size:
                    db.commit()
                    pending = 0
                    if (stats["processed"] + stats["unchanged"] + stats["rejected"]) % (args.batch_size * 20) == 0:
                        print(json.dumps({"processed": stats["processed"], "unchanged": stats["unchanged"], "elapsed_seconds": round(time.monotonic()-started)}), flush=True)
            for path in sorted((court / "process_status").glob("*.json")):
                if (selected is None or path.stem in selected) and (args.limit is None or path.stem in allowed):
                    outcome = ingest_process_status(db, path)
                    stats[outcome] += 1
            db.commit()
    if args.audit_live and not args.export_only:
        live_paths = sorted(args.audit_live.resolve().glob("*.json"))
        if pool:
            parallel_case_files(db, pool, live_paths, args, selected, allowed, stats, started, live=True)
            live_paths = []
        for path in live_paths:
            if selected is not None and path.stem not in selected:
                continue
            if args.limit is not None and path.stem not in allowed:
                continue
            raw_bytes = path.read_bytes()
            record = json.loads(raw_bytes.decode("utf-8-sig"))
            reg = record.get("registration_date")
            if not reg or not args.registered_from <= reg < args.registered_to:
                continue
            outcome = process_case_file(db, path, live=True, raw=raw_bytes, record=record)
            stats[outcome] += 1
            pending += 1
            if pending >= args.batch_size:
                db.commit()
                pending = 0
    if pool:
        pool.shutdown(wait=True)
    db.commit()
    if args.snapshots_prebuilt:
        status = db.execute("SELECT value FROM metadata WHERE key='model_snapshot_status'").fetchone()
        table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='model_snapshots'").fetchone()
        staging = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_native_model_snapshots'").fetchone()
        if not status or status[0] != "current" or not table or staging:
            raise ValueError("Prebuilt model snapshots are missing, stale or incomplete")
        stats["model_snapshots"] = db.execute("SELECT COUNT(*) FROM model_snapshots").fetchone()[0]
    elif not args.skip_snapshots:
        stats["model_snapshots"] = materialize_model_snapshots(db, args.cutoff, args.landmark_days,
                                                             args.retrospective_unverified)
        db.execute("INSERT OR REPLACE INTO metadata VALUES('model_snapshot_status','current')")
    else:
        db.execute("INSERT OR REPLACE INTO metadata VALUES('model_snapshot_status','not_rebuilt_in_this_run')")
    if not args.no_csv:
        stats["exports"] = export_csv_tables(db, args.csv_dir, args.cutoff, args.landmark_days,
                                            args.retrospective_unverified, snapshots=not args.skip_snapshots, rebuild_snapshots=False)
    stats["cases"] = db.execute("SELECT COUNT(*) FROM cases").fetchone()[0]
    stats["integrity_check"] = db.execute("PRAGMA integrity_check").fetchone()[0]
    stats["finished_utc"] = datetime.now(timezone.utc).isoformat()
    stats["elapsed_seconds"] = round(time.monotonic()-started, 2)
    stats.pop("_progress_bucket", None)
    db.commit()
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    db.close()
    manifest = args.database.parent / ("export_manifest" + ("_limited" if args.limit else "") + ".json")
    manifest.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(stats, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
