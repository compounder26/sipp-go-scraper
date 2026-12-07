"""Read-only completion check against the observed 2026 base-archive frame.

Run summaries are execution evidence, never the population denominator. This
checks collected source routes, not populated features, national coverage,
historical publication, completed hearings or censoring. No network requests.
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import zlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from sipp_process_tables import KINDS, digest, instant, key, parse_html, verify_body

FORMAT = "sipp-process-completion-v1"
LOWER, UPPER = "2026-01-01", "2027-01-01"
CHALLENGE = re.compile(r'challenges\.cloudflare\.com|cf-chl-|verify you are human|verifikasi pengunjung|verifikasi keamanan|captcha|just a moment|type\s*=\s*["\']?password', re.I)
SOURCE_ERROR = re.compile(r'\b(?:404|403|500|502|503|504)\s+(?:not found|forbidden|internal server error|bad gateway|service unavailable|gateway timeout)|<title[^>]*>\s*(?:error|not found|forbidden)|invalid (?:request|token)|sesi (?:anda )?(?:telah )?berakhir', re.I)
KNOWN_INLINE = {"data umum", "informasi umum", "informasi perkara"}
LABEL_KINDS = {"putusan": "show_putusan", "riwayat perkara": "show_riwayat_perkara",
               "jadwal sidang": "show_jadwal_sidang", "jadwal persidangan": "show_jadwal_sidang",
               "penetapan": "show_penetapan", "biaya perkara": "show_biaya_perkara"}


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def url_kind(url):
    match = re.search(r"(?:^|/)(show_[a-z0-9_]+)(?:/|$)", urlsplit(str(url or "")).path, re.I)
    return match[1].casefold() if match else None


class MainAnchors(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.anchors, self.active = {}, None

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            href = dict(attrs).get("href", "")
            if href.startswith("#tabs"):
                self.active = href
                self.anchors.setdefault(href, [])

    def handle_data(self, value):
        if self.active:
            self.anchors[self.active].append(value)

    def handle_endtag(self, tag):
        if tag == "a":
            self.active = None


def main_routes(raw, source_url):
    html = raw.decode("utf-8", "replace")
    parser = MainAnchors()
    parser.feed(html)
    loads = {}
    for target, url in re.findall(r"\$\(\s*['\"](#[^'\"]+)['\"]\s*\)\s*\.load\(\s*['\"]([^'\"]+)['\"]", html):
        loads[target] = urljoin(source_url or "", url)
    advertised, routes, unresolved = set(), {}, []
    for target, pieces in parser.anchors.items():
        label = key(" ".join(pieces))
        route = loads.get(target)
        kind = url_kind(route) or LABEL_KINDS.get(label)
        if kind:
            advertised.add(kind)
            if route:
                routes[route] = kind
        elif label not in KNOWN_INLINE:
            unresolved.append({"tab_id": target, "label": label})
    return advertised, routes, unresolved


def identity(row):
    name = row.get("court_key") or row.get("court_name")
    cid, number, reg = row.get("case_id"), row.get("case_number"), row.get("register_date") or row.get("registration_date")
    if not name or not number or not cid or cid != digest(name + "\0" + number):
        raise ValueError("stable_case_identity_mismatch")
    return cid, (name, number, reg, row.get("detail_url") or row.get("source_url"))


def build_frame(bases):
    frame, stores = {}, []
    for base in bases:
        courts = base / "courts"
        if not courts.is_dir():
            raise ValueError("base_missing_courts:" + str(base))
        for directory in sorted(courts.iterdir()):
            if not directory.is_dir():
                continue
            record_ids = {p.stem for p in (directory / "cases").glob("*.json")}
            side_ids = {p.stem for p in (directory / "process_status").glob("*.json")}
            store = {"directory": directory, "record_ids": record_ids, "side_ids": side_ids}
            stores.append(store)
            journal = directory / "listing_pages.jsonl"
            if journal.exists():
                with journal.open(encoding="utf-8-sig") as stream:
                    for line in stream:
                        if not line.strip():
                            continue
                        page = json.loads(line)
                        for row in page.get("rows") or []:
                            reg = row.get("register_date") or ""
                            if LOWER <= reg < UPPER:
                                cid, facts = identity(row)
                                if cid in frame and frame[cid][:3] != facts[:3]:
                                    raise ValueError("base_identity_or_registration_conflict:" + cid)
                                frame[cid] = facts
            # Cases orphaned from the journal still enter the observed frame.
            # Stable examples and error order across worker counts and hosts.
            # Set iteration otherwise depends on Python's randomized hash seed.
            for cid in sorted(record_ids):
                if cid in frame:
                    continue
                record = read(directory / "cases" / (cid + ".json"))
                row = record.get("listing") or {}
                if LOWER <= (row.get("register_date") or "") < UPPER:
                    actual, facts = identity(row)
                    if actual != cid:
                        raise ValueError("base_case_filename_identity_mismatch:" + cid)
                    frame[cid] = facts
    return frame, stores


def overlay_stores(overlays):
    stores = []
    for overlay in overlays:
        if not (overlay / "courts").is_dir():
            raise ValueError("overlay_missing_courts:" + str(overlay))
        for directory in sorted((overlay / "courts").iterdir()):
            if directory.is_dir():
                stores.append({"directory": directory,
                    "record_ids": {p.stem for p in (directory / "cases").glob("*.json")},
                    "side_ids": {p.stem for p in (directory / "process_status").glob("*.json")}})
    return stores


def checked_body(receipt, directory, main=False):
    if not receipt or not isinstance(receipt.get("decoded_bytes"), int) or receipt["decoded_bytes"] < 0:
        raise ValueError("receipt_decoded_length_missing")
    status = receipt.get("status")
    browser_dom = status == 0 and (receipt.get("method") == "BROWSER" or "rendered_browser_dom" in receipt.get("purpose", ""))
    if status != 200 and not (main and browser_dom):
        raise ValueError("unsuccessful_source_status:" + str(status))
    stamp = instant(receipt.get("retrieved_utc"))
    if not stamp:
        raise ValueError("source_capture_timestamp_missing")
    try:
        raw, sha = verify_body(receipt, directory)
    except zlib.error as exc:
        raise ValueError("body_gzip_invalid:"+str(exc)) from exc
    if CHALLENGE.search(raw.decode("utf-8", "replace")):
        raise ValueError("challenge_or_authentication_response")
    if SOURCE_ERROR.search(raw.decode("utf-8", "replace")):
        raise ValueError("source_error_response")
    return raw, sha, stamp


def checked_main(receipt, directory, facts):
    raw, sha, stamp = checked_body(receipt, directory, main=True)
    tables, _ = parse_html(raw)
    # A multi-column header beginning "Nomor Perkara | Penggugat | ..." is
    # not a key/value row. The canonical Data Umum row has one value, sometimes
    # separated from its label by an otherwise empty colon cell.
    numbers = {cells[-1].strip() for table in tables for cells in table
               if len(cells) >= 2 and key(cells[0]) == "nomor perkara"
               and all(key(cell) == "" for cell in cells[1:-1])}
    if numbers != {facts[1]}:
        raise ValueError("main_explicit_case_number_identity_mismatch")
    advertised, routes, unresolved = main_routes(raw, receipt.get("url"))
    return dict(observed_at=stamp,body_sha256=sha,advertised=advertised,routes=routes,
                unresolved=unresolved,directory=str(directory))


def evaluate_case(cid, facts, stores, verify_objects):
    required, explicit_required, mains, positives, problems, states = set(KINDS), set(), [], {}, [], []
    records = []
    for store in stores:
        directory = store["directory"]
        if cid in store["record_ids"]:
            path = directory / "cases" / (cid + ".json")
            record = read(path)
            actual, other = identity(record.get("listing") or {})
            if actual != cid or other[:3] != facts[:3]:
                raise ValueError("source_case_identity_or_registration_conflict:" + str(path))
            detail = dict(record.get("detail") or {})
            if record.get("required_fragment_urls"):
                detail["required_fragment_urls"] = list(detail.get("required_fragment_urls") or []) + record["required_fragment_urls"]
            if detail and (detail.get("case_id") != cid or detail.get("case_number") != facts[1]):
                raise ValueError("source_detail_identity_mismatch:" + str(path))
            records.append((directory, detail, None))
        if cid in store["side_ids"]:
            path = directory / "process_status" / (cid + ".json")
            side = read(path)
            if side.get("case_id") != cid or side.get("case_number") != facts[1]:
                raise ValueError("sidecar_case_identity_mismatch:" + str(path))
            records.append((directory, None, side))
    # Verify each source's main proof before accepting its tab responses. Cached
    # fragments retain their own timestamps and URL namespace, not the new main's.
    for directory, detail, side in records:
        receipt = (detail or {}).get("detail_receipt") if detail is not None else side.get("main_source") or side.get("main_receipt")
        fragments = list((detail or {}).get("fragments") or [])
        urls = list((detail or {}).get("required_fragment_urls") or [])
        fragments_by_url = {f.get("url"): f.get("kind") for f in fragments}
        for url in urls:
            kind = url_kind(url) or fragments_by_url.get(url)
            if kind:
                required.add(kind)
                explicit_required.add(kind)
            else:
                problems.append("unresolved_explicit_required_route:" + str(url))
        if not verify_objects:
            continue
        proof = None
        if receipt:
            try:
                proof = checked_main(receipt, directory, facts)
                proof["advertised"].update(k for k in (detail or {}).get("skipped_tab_kinds", []) if k in KINDS)
                mains.append(proof)
            except (OSError, ValueError, EOFError) as exc:
                problems.append("main:" + str(exc))
        if detail is not None:
            source_fragments = fragments
        else:
            source_fragments = []
            for kind, tab in (side.get("tabs") or {}).items():
                states.append({"kind":kind,"status":tab.get("status"),"updated_utc":side.get("updated_utc")})
                if tab.get("status") in {"observed_data", "observed_empty"}:
                    source_fragments.append({"kind":kind,"receipt":tab.get("receipt"),"content_state":tab.get("status")})
        if not proof:
            # Sidecar-only browser evidence needs a paired verified main; an
            # augmentation_complete Boolean alone is not proof of any response.
            continue
        for fragment in source_fragments:
            kind = fragment.get("kind")
            if kind not in required:
                continue
            try:
                raw, sha, stamp = checked_body(fragment.get("receipt"), directory)
                if not raw.strip() and fragment.get("content_state") != "observed_empty":
                    raise ValueError("empty_response_not_explicitly_validated")
                if kind not in positives or stamp > positives[kind]["observed_at"]:
                    positives[kind] = dict(status="verified_response",observed_at=stamp,body_sha256=sha,
                                           explicit_empty=fragment.get("content_state") == "observed_empty")
            except (OSError, ValueError, EOFError) as exc:
                problems.append(kind + ":" + str(exc))
    latest_stamp = max((m["observed_at"] for m in mains), default=None)
    latest_mains = [m for m in mains if m["observed_at"] == latest_stamp]
    coverage, missing = {}, []
    for kind in sorted(required):
        if kind in positives:
            coverage[kind] = positives[kind]
        elif verify_objects and latest_mains and all(not m["unresolved"] and kind not in m["advertised"] for m in latest_mains):
            coverage[kind] = dict(status="verified_not_advertised",observed_at=latest_stamp)
        else:
            missing.append(kind)
            coverage[kind] = dict(status="missing_or_unknown" if verify_objects else "object_verification_not_requested")
        if coverage[kind]["status"] == "verified_not_advertised":
            coverage[kind]["body_sha256_candidates"] = sorted({m["body_sha256"] for m in latest_mains})
    # Explicit requirements cannot be discharged merely by a parser finding no
    # route in a main page: they demand a response of that declared kind.
    for kind in explicit_required:
        if kind not in positives and kind not in missing:
            missing.append(kind)
            coverage[kind] = dict(status="explicit_required_response_missing")
    return dict(covered=bool(verify_objects and not missing and not any(p.startswith("unresolved_explicit_required_route:") for p in problems)),
                missing=sorted(set(missing)),coverage=coverage,problems=problems[:20],sidecar_states=states)


def execution_summaries(archives):
    summaries = []
    for archive in archives:
        for filename in ("process_backfill_progress.json", "browser_process_summary.json", "process_job_status.json"):
            path = archive / filename
            if path.exists():
                data = read(path)
                summaries.append({"archive":str(archive),"file":filename,"run_finished":data.get("run_finished"),
                    "finished_utc":data.get("finished_utc"),"interrupted":data.get("interrupted"),
                    "selected_cases":data.get("selected_cases"),"reported_complete_base_cohort":data.get("complete_base_cohort")})
    return summaries


class DatabaseCheck:
    """Indexed read-only checks; no all-case SQLite sets are loaded in memory."""
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.db = sqlite3.connect(self.path.as_uri()+"?mode=ro", uri=True)
        self.tables = {r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.metadata = dict(self.db.execute("SELECT key,value FROM metadata")) if "metadata" in self.tables else {}
        self.model_columns = {r[1] for r in self.db.execute("PRAGMA table_info(model_snapshots)")}
        self.counts, self.examples = Counter(), []

    def check_case(self, cid, facts, result):
        self.counts["evaluated_base_cases"] += 1
        issues = []
        if "cases_clean" not in self.tables or not self.db.execute("SELECT 1 FROM cases_clean WHERE case_id=? LIMIT 1", (cid,)).fetchone():
            self.counts["missing_base_casewide_rows"] += 1
            issues.append("casewide_row_missing")
        source_rows = list(self.db.execute("SELECT kind,body_sha256,observed_at,status FROM source_status WHERE case_id=?", (cid,))) if "source_status" in self.tables else []
        accepted = {"available", "no_data", "no_parsed_rows", "empty_response"}
        matching = {(kind, sha, stamp) for kind, sha, stamp, status in source_rows if status in accepted}
        absent = {(kind, sha, stamp) for kind, sha, stamp, status in source_rows if status == "not_advertised"}
        for kind, source in result["coverage"].items():
            if kind in KINDS and source["status"] == "verified_response" and (kind, source["body_sha256"], source["observed_at"]) not in matching:
                self.counts["missing_verified_source_observations"] += 1
                issues.append("source_observation_missing:"+kind)
            elif kind in KINDS and source["status"] == "verified_not_advertised" and not any((kind,sha,source["observed_at"]) in absent for sha in source["body_sha256_candidates"]):
                self.counts["missing_verified_source_observations"] += 1
                issues.append("verified_absence_observation_missing:"+kind)
        snapshots = []
        if {"case_id", "snapshot_label", "temporal_mode", "prediction_cutoff_utc"} <= self.model_columns:
            snapshots = list(self.db.execute("SELECT snapshot_label,prediction_cutoff_utc FROM model_snapshots WHERE case_id=? AND temporal_mode='known_time'", (cid,)))
        if ("registration", instant(facts[2])) not in snapshots:
            self.counts["missing_registration_snapshots"] += 1
            issues.append("registration_snapshot_missing")
        expected_latest = max((stamp for _, _, stamp, _ in source_rows if stamp), default=None)
        raw_latest = max((s["observed_at"] for k,s in result["coverage"].items() if k in KINDS and s["status"] in {"verified_response","verified_not_advertised"}), default=None)
        expected_latest = max(filter(None, (expected_latest,raw_latest)), default=None)
        latest = max((stamp for label,stamp in snapshots if label == "latest_observation" and stamp), default=None)
        if expected_latest and (not latest or latest < expected_latest):
            self.counts["missing_or_stale_latest_snapshots"] += 1
            issues.append("latest_snapshot_missing_or_stale")
        if issues:
            self.counts["cases_with_database_gaps"] += 1
            if len(self.examples) < 30:
                self.examples.append(dict(case_id=cid,case_number=facts[1],issues=issues))

    def finish(self):
        stale = []
        if self.metadata.get("model_snapshot_status") != "current":
            stale.append("model_snapshot_status_not_current")
        if self.metadata.get("casewide_export_status") not in {"complete", "selection_complete"}:
            stale.append("casewide_export_status_not_complete")
        for field in ("missing_base_casewide_rows", "missing_verified_source_observations", "missing_registration_snapshots", "missing_or_stale_latest_snapshots", "cases_with_database_gaps"):
            self.counts.setdefault(field,0)
        casewide_rows = self.db.execute("SELECT COUNT(*) FROM cases_clean").fetchone()[0] if "cases_clean" in self.tables else 0
        result = dict(path=str(self.path),casewide_rows=casewide_rows,**self.counts,metadata_issues=stale,gap_examples=self.examples,
            casewide_export_status=self.metadata.get("casewide_export_status"),
            model_snapshot_status=self.metadata.get("model_snapshot_status"),
            process_augmentation_status=self.metadata.get("process_augmentation_status"),
            export_complete=not self.counts["cases_with_database_gaps"] and not stale,
            source_verification_scope="Core five normalized source kinds; conditional ending routes are checked in raw archives.")
        self.db.close()
        return result


def verify_completion(bases, overlays=(), verify_objects=False, database=None):
    bases, overlays = [Path(p).resolve() for p in bases], [Path(p).resolve() for p in overlays]
    for archive in bases + overlays:
        if (archive / "writer.lock").exists():
            raise ValueError("active_or_unresolved_archive_writer_lock:" + str(archive))
    frame, base_stores = build_frame(bases)
    stores = base_stores + overlay_stores(overlays)
    # Index one metadata object per court store, rather than retaining case JSONs.
    by_id = defaultdict(list)
    for store in stores:
        for cid in store["record_ids"] | store["side_ids"]:
            if cid in frame:
                by_id[cid].append(store)
    covered, gaps, by_tab, by_court = 0, [], Counter(), defaultdict(Counter)
    database_check = DatabaseCheck(database) if database else None
    for cid, facts in frame.items():
        result = evaluate_case(cid,facts,by_id.get(cid,[]),verify_objects)
        if database_check:
            database_check.check_case(cid,facts,result)
        by_court[facts[0]]["expected_cases"] += 1
        if result["covered"]:
            covered += 1
            by_court[facts[0]]["covered_cases"] += 1
        else:
            by_court[facts[0]]["gap_cases"] += 1
            if len(gaps) < 30:
                gaps.append({"case_id":cid,"court_name":facts[0],"case_number":facts[1],"missing_kinds":result["missing"],"problems":result["problems"]})
        for kind, value in result["coverage"].items():
            by_tab[(kind,value["status"])] += 1
    report = dict(format=FORMAT,verified_utc=datetime.now(timezone.utc).isoformat(),
        scope="Observed base registrations in 2026; required process routes, not national population or feature-value coverage.",
        registration_from=LOWER,registration_to_exclusive=UPPER,base_archives=list(map(str,bases)),overlay_archives=list(map(str,overlays)),
        verify_objects=verify_objects,expected_base_cases=len(frame),verified_covered_cases=covered,
        missing_or_unknown_cases=len(frame)-covered,gap_examples=gaps,
        tab_coverage=[dict(kind=k,status=s,cases=n) for (k,s),n in sorted(by_tab.items())],
        court_coverage=[dict(court_name=name,**counts) for name,counts in sorted(by_court.items())],
        execution=execution_summaries(bases+overlays),
        raw_route_coverage_complete=bool(verify_objects and frame and covered == len(frame)),
        limitations=["Collected responses and confirmed absent advertised routes differ from populated predictor values.",
                     "Original receipt timestamps are retained. This does not establish historical publication, atomic observations, completed hearings or censoring.",
                     "Failed/deferred run metadata cannot erase an independently verified positive response."])
    report["database_export_complete"] = None
    if database_check:
        report["database"] = database_check.finish()
        report["database_export_complete"] = bool(frame and report["database"]["export_complete"])
    report["coverage_complete"] = report["raw_route_coverage_complete"] and (database_check is None or report["database_export_complete"])
    report["exit_code"] = 0 if report["coverage_complete"] else 2
    return report


def case_worker():
    """Private JSON-lines protocol: evaluate only the supplied exceptional case.

    No frame scans, database writes, output files, or child processes. The Go
    coordinator retains ordering, SQLite checks, and report publication.
    """
    for line in sys.stdin:
        try:
            request = json.loads(line)
            cid = request["case_id"]
            stores = [dict(directory=Path(s["directory"]),
                           record_ids={cid} if s["record"] else set(),
                           side_ids={cid} if s["side"] else set())
                      for s in request["stores"]]
            result = evaluate_case(cid, tuple(request["facts"]), stores, request["verify_objects"])
            response = dict(result=result)
        except Exception as exc:
            response = dict(error_class=type(exc).__name__, error=str(exc))
        # ASCII escaping also preserves exceptional strings for the native
        # decoder's preflight; those retain the whole-report reference path.
        print(json.dumps(response, ensure_ascii=True), flush=True)
    return 0


def main():
    if sys.argv[1:] == ["--case-worker"]:
        return case_worker()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base",type=Path,action="append",required=True)
    parser.add_argument("--overlay",type=Path,action="append",default=[])
    parser.add_argument("--verify-objects",action="store_true")
    parser.add_argument("--database",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args = parser.parse_args()
    writable_output = True
    try:
        output = args.output.resolve()
        if any(output.is_relative_to(p.resolve()) for p in args.base+args.overlay):
            writable_output = False
            raise ValueError("completion_output_must_stay_outside_immutable_archives")
        if args.database and output == args.database.resolve():
            writable_output = False
            raise ValueError("completion_output_must_not_replace_sqlite_database")
        report = verify_completion(args.base,args.overlay,args.verify_objects,args.database)
    except Exception as exc:
        report = dict(format=FORMAT,coverage_complete=False,exit_code=1,operational_error=type(exc).__name__+":"+str(exc))
    if writable_output:
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps({k:report[k] for k in ("exit_code","coverage_complete","expected_base_cases","verified_covered_cases","missing_or_unknown_cases","operational_error") if k in report},ensure_ascii=False))
    return report["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
