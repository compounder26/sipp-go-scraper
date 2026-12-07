"""Offline, versioned SIPP process tables and conservative prediction snapshots.

Only standard-library dependencies. Source HTML is verified and parsed in memory,
never written into this database. Dates describe events; observed_at describes
when this collector actually saw a source version. These are not interchangeable.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
import re
import sqlite3
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from pathlib import Path

VERSION = "sipp-process-v2"
JAKARTA = timezone(timedelta(hours=7))
KINDS = ("show_biaya_perkara", "show_riwayat_perkara", "show_jadwal_sidang", "show_penetapan", "show_putusan")
MONTHS = {"jan": 1, "januari": 1, "feb": 2, "februari": 2, "mar": 3, "maret": 3,
          "apr": 4, "april": 4, "mei": 5, "may": 5, "jun": 6, "juni": 6,
          "jul": 7, "juli": 7, "agu": 8, "agustus": 8, "aug": 8, "sep": 9,
          "september": 9, "okt": 10, "oktober": 10, "oct": 10, "nov": 11,
          "november": 11, "des": 12, "desember": 12, "dec": 12}


def text(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()


def key(value):
    return text(value).casefold().rstrip(":").strip()


def digest(value):
    if not isinstance(value, bytes):
        value = str(value).encode("utf-8")
    return hashlib.sha256(value).hexdigest()


def dates(value):
    found = set()
    for match in re.finditer(r"\b(\d{4})-(\d{2})-(\d{2})\b", str(value or "")):
        try:
            found.add(date(*map(int, match.groups())).isoformat())
        except ValueError:
            pass
    for match in re.finditer(r"\b(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})\b", str(value or "")):
        if match[2].casefold() in MONTHS:
            try:
                found.add(date(int(match[3]), MONTHS[match[2].casefold()], int(match[1])).isoformat())
            except ValueError:
                pass
    return sorted(found)


def one_date(value):
    ds = dates(value)
    return ds[0] if len(ds) == 1 else None


def instant(value):
    """ISO date cutoffs start that Jakarta day; naive timestamps are Jakarta."""
    if not value:
        return None
    raw = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(raw)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=JAKARTA)
        return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except ValueError:
        return None


def local_day(value):
    parsed = instant(value)
    return datetime.fromisoformat(parsed).astimezone(JAKARTA).date().isoformat() if parsed else None


def rupiah(value):
    """Blank/placeholder is null, explicit Rp0 is zero, amounts are integer IDR."""
    raw = text(value)
    if key(raw) in {"", "-", "--", "null", "none", "disamarkan", "belum dapat ditampilkan"}:
        return None
    match = re.fullmatch(r"(?:rp\.?\s*)?(-?\d[\d.,\s]*)", raw, re.I)
    if not match:
        return None
    number = match[1].replace(" ", "")
    # Indonesian thousands dots and decimal comma. Zero decimal cents are common.
    if "," in number:
        number = number.replace(".", "").replace(",", ".")
    else:
        number = number.replace(".", "")
    try:
        result = Decimal(number)
        return int(result) if result == result.to_integral_value() else None
    except InvalidOperation:
        return None


def ledger_stage(heading):
    value = key(heading)
    value = value.replace("biaya perkara tingkat ", "biaya tingkat ")
    return {"biaya tingkat pertama": "first_instance", "biaya tingkat banding": "appeal",
            "biaya tingkat kasasi": "cassation", "biaya tingkat peninjauan kembali": "review",
            "biaya tingkat pk": "review"}.get(value, "unknown")


class ParsedTables(list):
    """Cell rows retain a matching heading context without changing list callers."""
    def __init__(self):
        super().__init__()
        self.contexts = []


class _Tables(HTMLParser):
    """Keep leaf rows once: outer cells containing a nested table are discarded."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack, self.tables, self.words = [], ParsedTables(), []
        self.pending_ledger_heading = None

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            if self.stack and self.stack[-1].get("cell") is not None:
                self.stack[-1]["nested"] = True
            heading = self.pending_ledger_heading
            if not heading and self.stack:
                heading = self.stack[-1].get("ledger_heading")
            self.pending_ledger_heading = None
            self.stack.append({"rows": [], "row": None, "cell": None, "nested": False,
                               "ledger_heading": heading, "is_ledger": False})
        elif self.stack and tag == "tr":
            self.stack[-1].update(row=[], cell=None, nested=False)
        elif self.stack and tag in {"td", "th"}:
            self.stack[-1]["cell"] = []
        elif self.stack and tag == "br" and self.stack[-1].get("cell") is not None:
            self.stack[-1]["cell"].append(" ")

    def handle_data(self, data):
        self.words.append(data)
        # A transaction's description must never become the following ledger's
        # stage. Only a publisher heading outside a preceding ledger qualifies.
        if not any(frame["is_ledger"] for frame in self.stack):
            heading = text(data)
            if re.fullmatch(r"biaya(?: perkara)? tingkat (?:pertama|banding|kasasi|peninjauan kembali|pk)\s*:?", heading, re.I):
                self.pending_ledger_heading = heading
        if self.stack and self.stack[-1].get("cell") is not None:
            self.stack[-1]["cell"].append(data)

    def handle_endtag(self, tag):
        if not self.stack:
            return
        frame = self.stack[-1]
        if tag in {"td", "th"} and frame.get("cell") is not None:
            if frame.get("row") is not None:
                frame["row"].append(text(" ".join(frame["cell"])))
            frame["cell"] = None
        elif tag == "tr":
            if frame.get("row") and not frame["nested"]:
                frame["rows"].append(frame["row"])
                if any(key(cell) == "tanggal transaksi" for cell in frame["row"]):
                    frame["is_ledger"] = True
            frame.update(row=None, cell=None, nested=False)
        elif tag == "table":
            finished = self.stack.pop()
            self.tables.append(finished["rows"])
            self.tables.contexts.append({"ledger_heading": finished["ledger_heading"]})


def parse_html(raw):
    parser = _Tables()
    parser.feed(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw))
    return parser.tables, text(" ".join(parser.words))


def cell_tables(tables):
    return [[[(str(v) if v is not None else "") for v in (r.get("cells", []) if isinstance(r, dict) else r)]
             for r in t] for t in (tables or [])]


def numbered_rows(tables, min_cells):
    """Select the richest numbered table rather than dedup individual seats/events."""
    candidates = [[r for r in t if len(r) >= min_cells and re.fullmatch(r"\d+", text(r[0]))]
                  for t in cell_tables(tables)]
    return max(candidates, key=len, default=[])


def history_type(phase, process):
    value = key(process)
    if "pendaftaran perkara" in value:
        return "case_registered"
    if "penetapan" in value and ("majelis" in value or "hakim" in value):
        return "judge_reappointed" if "kembali" in value else "judge_appointed"
    if "penetapan" in value and "sidang" in value:
        return "hearing_reset" if "kembali" in value else "first_hearing_set"
    if "sidang pertama" in value:
        return "first_hearing_scheduled"
    if "pemberitahuan putusan" in value:
        return "judgment_notified"
    if "minutasi" in value:
        return "case_minuted"
    if value == "putusan":
        return "judgment_recorded"
    if "panitera" in value:
        return "clerk_appointed"
    if "jurusita" in value:
        return "bailiff_appointed"
    if any(w in value for w in ("sidang", "persidangan", "pemeriksaan", "tuntutan", "replik", "duplik", "jawaban", "pembuktian", "kesimpulan")):
        return "hearing_stage_recorded"
    return "other_procedural_event"


def transaction_type(description, income, expense):
    value = key(description)
    if "pengembalian" in value and "panjar" in value:
        return "refund"
    if "panjar" in value and income is not None:
        return "deposit_topup" if any(x in value for x in ("tambahan", "tambah", "kedua")) else "deposit"
    if "putusan" in value:
        return "judgment_related_expense"
    if income is not None and expense is not None:
        return "mixed_transaction"
    if income is not None:
        return "other_income"
    if expense is not None:
        return "procedural_expense"
    return "unparsed_amount"


def judge_role(value):
    value = key(value)
    if "hakim tunggal" in value:
        return "single_judge"
    if "ketua" in value:
        return "chair"
    if "anggota" in value:
        return "member"
    return "other_judge_role"


def panel_status(rows):
    roles = Counter(r["role"] for r in rows)
    if roles == Counter(single_judge=1):
        return len(rows), "single_judge"
    if roles.get("chair") == 1 and roles.get("member", 0) >= 2 and sum(roles.values()) == roles["member"] + 1:
        return len(rows), "panel_consistent_roles"  # do not hardcode a maximum of three
    return None, "missing_roster" if not rows else "inconsistent_or_partial_roster"


SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS cases(case_id TEXT PRIMARY KEY,case_number TEXT NOT NULL,court_name TEXT,
 court_type TEXT,classification TEXT,registration_date TEXT,source_url TEXT);
CREATE TABLE IF NOT EXISTS inputs(path TEXT PRIMARY KEY,sha256 TEXT NOT NULL,version TEXT NOT NULL,processed_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS listing_observations(listing_observation_id TEXT PRIMARY KEY,case_id TEXT NOT NULL,
 observed_at TEXT,listing_status TEXT,source_path TEXT);
CREATE INDEX IF NOT EXISTS listings_case_time ON listing_observations(case_id,observed_at);
CREATE TABLE IF NOT EXISTS source_status(source_id TEXT PRIMARY KEY,case_id TEXT NOT NULL,kind TEXT NOT NULL,
 observed_at TEXT,origin TEXT NOT NULL,status TEXT NOT NULL,source_url TEXT,body_sha256 TEXT,source_path TEXT,
 row_count INTEGER NOT NULL,quality_flags TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS sources_case_time ON source_status(case_id,kind,observed_at);
CREATE TABLE IF NOT EXISTS cost_transactions(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,table_index INTEGER,ledger_stage TEXT,ledger_heading TEXT,row_number INTEGER,transaction_date TEXT,description TEXT,income_idr INTEGER,
 expense_idr INTEGER,balance_idr INTEGER,transaction_type TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS history_events(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,event_date TEXT,phase TEXT,process TEXT,event_type TEXT,
 occurrence_status TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS hearing_schedule(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,scheduled_date TEXT,time_text TEXT,start_time TEXT,end_time TEXT,
 agenda TEXT,room_parties TEXT,postponement_reason TEXT,occurrence_status TEXT,actual_date TEXT,
 observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS judge_appointments(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,seat_ordinal INTEGER,appointment_date TEXT,role TEXT,active_at_observation INTEGER,
 observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS first_hearing_settings(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,setting_date TEXT,scheduled_date TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS decision_dates(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,decision_date TEXT,label TEXT,eligible_date INTEGER,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS quality_events(quality_id TEXT PRIMARY KEY,case_id TEXT,source_path TEXT,code TEXT,message TEXT);
"""
EVENT_TABLES = ("cost_transactions", "history_events", "hearing_schedule", "judge_appointments", "first_hearing_settings", "decision_dates")


def initialize_database(path):
    db = sqlite3.connect(str(path))
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.executescript(SCHEMA)
    for table in EVENT_TABLES:
        db.execute(f"CREATE INDEX IF NOT EXISTS {table}_source ON {table}(source_id)")
        db.execute(f"CREATE INDEX IF NOT EXISTS {table}_case ON {table}(case_id)")
    old = db.execute("SELECT value FROM metadata WHERE key='version'").fetchone()
    if old and old[0] != VERSION:
        raise ValueError("Unsupported database version; use a new output database")
    db.execute("INSERT OR REPLACE INTO metadata VALUES('version',?)", (VERSION,))
    db.execute("INSERT OR REPLACE INTO metadata VALUES('temporal_rule',?)", ("Event date is not publication date. Date-only cutoffs start Jakarta day; prior events use dates strictly before cutoff day. No censoring certification.",))
    return db


def insert(db, table, row):
    columns = list(row)
    db.execute(f"INSERT OR IGNORE INTO {table}({','.join(columns)}) VALUES({','.join('?' for _ in columns)})", tuple(row.values()))


def flag(db, case_id, path, code, message):
    insert(db, "quality_events", {"quality_id": digest(f"{case_id}|{path}|{code}|{message}"), "case_id": case_id,
                                  "source_path": str(path), "code": code, "message": message})


def verify_body(receipt, root):
    if not receipt or not receipt.get("body_gzip"):
        raise ValueError("body_receipt_missing")
    root = Path(root).resolve()
    path = (root / receipt["body_gzip"]).resolve()
    if not path.is_relative_to(root):
        raise ValueError("body_path_outside_source_root")
    raw = gzip.decompress(path.read_bytes())
    sha = receipt.get("decoded_body_sha256") or receipt.get("sha256")
    if not sha or digest(raw) != sha:
        raise ValueError("body_hash_mismatch")
    if receipt.get("decoded_bytes") is not None and len(raw) != receipt["decoded_bytes"]:
        raise ValueError("body_length_mismatch")
    return raw, sha


def add_source(db, case_id, kind, observed_at, origin, status, path, receipt=None, sha=None, row_count=0, flags=None):
    receipt = receipt or {}
    observed_at = instant(receipt.get("retrieved_utc") or observed_at)
    flags = list(flags or [])
    if not observed_at and "observation_time_missing" not in flags:
        flags.append("observation_time_missing")
    # An overlay may copy an original verified receipt. It is the same source
    # observation, not another transaction/hearing version dated to the copy.
    old = db.execute("""SELECT source_id FROM source_status WHERE case_id=? AND kind=?
      AND observed_at IS ? AND origin=? AND status=? AND body_sha256 IS ? LIMIT 1""",
      (case_id, kind, observed_at, origin, status, sha)).fetchone()
    if old:
        return old[0], observed_at
    source_id = digest(json.dumps([case_id, kind, observed_at, origin, status, sha or "", str(path)]))
    insert(db, "source_status", {"source_id": source_id, "case_id": case_id, "kind": kind,
                               "observed_at": observed_at, "origin": origin, "status": status,
                               "source_url": receipt.get("url"), "body_sha256": sha,
                               "source_path": str(path), "row_count": row_count,
                               "quality_flags": json.dumps(flags)})
    return source_id, observed_at


def store_fragment(db, case_id, kind, tables, raw_text, receipt, path, origin, sha, observation):
    rows = parse_fragment(kind, tables, raw_text, observation)
    status = "available" if rows else "empty_response" if not raw_text.strip() else "no_data" if "data tidak ditemukan" in key(raw_text) else "no_parsed_rows"
    flags = []
    if kind == "show_penetapan" and not any(table == "first_hearing_settings" for table, _ in rows):
        flags.append("first_hearing_setting_section_missing_or_no_rows")
    source_id, observed_at = add_source(db, case_id, kind, observation, origin, status, path, receipt, sha, len(rows), flags)
    occurrences = Counter()
    for table, row in rows:
        flags = row.pop("quality_flags", [])
        payload = json.dumps(row, ensure_ascii=False, sort_keys=True)
        occurrences[(table, payload)] += 1
        occurrence = occurrences[(table, payload)]
        event_key = digest(f"{case_id}|{kind}|{table}|{payload}|{occurrence}")
        row.update(row_id=digest(f"{source_id}|{table}|{event_key}"), event_key=event_key, source_id=source_id,
                   case_id=case_id, observed_at=observed_at, quality_flags=json.dumps(flags))
        if table == "decision_dates":
            reg = db.execute("SELECT registration_date FROM cases WHERE case_id=?", (case_id,)).fetchone()[0]
            eligible = bool(observed_at and row["decision_date"] and (not reg or row["decision_date"] >= reg)
                            and row["decision_date"] <= local_day(observed_at))
            row["eligible_date"] = int(eligible)
            if not eligible:
                row["quality_flags"] = json.dumps(flags + ["decision_date_outside_registration_observation_guard"])
        insert(db, table, row)


def parse_fragment(kind, tables, raw_text="", observation=None):
    """Returns (table, typed row) pairs. No actual hearing is inferred from age."""
    result, today = [], local_day(observation)
    if kind == "show_biaya_perkara":
        contexts = getattr(tables, "contexts", [])
        # Distinct first-instance, appeal and cassation ledgers share the SAME
        # table id and often repeat row numbers. Preserve each leaf table.
        for table_index, source_table in enumerate(cell_tables(tables), 1):
            heading = contexts[table_index-1].get("ledger_heading") if table_index <= len(contexts) else None
            stage = ledger_stage(heading)
            for cells in source_table:
                if len(cells) < 6 or not re.fullmatch(r"\d+", text(cells[0])):
                    continue
                day = one_date(cells[1])
                income, expense, balance = (rupiah(v) for v in cells[3:6])
                flags = [] if stage != "unknown" else ["ledger_stage_heading_missing_or_unrecognized"]
                if not day:
                    flags.append("transaction_date_missing_or_multiple")
                for name, raw, parsed in zip(("income", "expense", "balance"), cells[3:6], (income, expense, balance)):
                    if text(raw) and parsed is None and key(raw) not in {"-", "--"}:
                        flags.append(name + "_amount_unparsed")
                result.append(("cost_transactions", dict(table_index=table_index, ledger_stage=stage, ledger_heading=heading,
                               row_number=int(cells[0]), transaction_date=day, description=text(cells[2]),
                               income_idr=income, expense_idr=expense, balance_idr=balance,
                               transaction_type=transaction_type(cells[2], income, expense), quality_flags=flags)))
    elif kind == "show_riwayat_perkara":
        for cells in numbered_rows(tables, 4):
            day, typ = one_date(cells[1]), history_type(cells[2], " ".join(cells[3:]))
            future = bool(day and today and day > today)
            status = "scheduled" if typ == "first_hearing_scheduled" or future else "recorded_event_occurrence_unverified"
            result.append(("history_events", dict(row_number=int(cells[0]), event_date=day, phase=text(cells[2]),
                           process=text(" ".join(cells[3:])), event_type=typ, occurrence_status=status,
                           quality_flags=(["future_at_observation"] if future else []) + ([] if day else ["event_date_missing_or_multiple"]))))
    elif kind == "show_jadwal_sidang":
        for cells in numbered_rows(tables, 4):
            day, times = one_date(cells[1]), re.findall(r"\b\d{1,2}:\d{2}(?::\d{2})?\b", cells[2])
            flags = [] if day else ["schedule_date_missing_or_multiple"]
            if day and today and day > today:
                flags.append("future_at_observation")
            if len(dates(cells[1])) > 1:
                flags.append("date_range_requires_review")
            result.append(("hearing_schedule", dict(row_number=int(cells[0]), scheduled_date=day, time_text=text(cells[2]),
                           start_time=times[0] if times else None, end_time=times[1] if len(times) > 1 else None,
                           agenda=text(cells[3]), room_parties=text(cells[4]) if len(cells) > 4 else None,
                           postponement_reason=text(cells[5]) if len(cells) > 5 else None,
                           occurrence_status="scheduled_occurrence_unverified", actual_date=None, quality_flags=flags)))
    elif kind == "show_penetapan":
        judge_candidates, setting_candidates = [], []
        for t in cell_tables(tables):
            for i, cells in enumerate(t):
                if len(cells) >= 4 and key(cells[0]) == "tanggal penetapan" and "nama hakim" in key(cells[1]) and key(cells[2]) == "posisi":
                    judge_candidates.append([r for r in t[i+1:] if len(r) == len(cells) and re.search(r"hakim|ketua|anggota", r[2], re.I)])
                elif len(cells) == 2 and key(cells[0]) == "tanggal penetapan" and key(cells[1]) == "tanggal sidang pertama":
                    setting_candidates.append([r for r in t[i+1:] if len(r) == 2 and dates(r[0])])
        judges = max(judge_candidates, key=len, default=[])
        for index, cells in enumerate(judges, 1):
            active = 1 if key(cells[-1]) in {"ya", "aktif", "true", "1"} else 0 if key(cells[-1]) in {"tidak", "nonaktif", "false", "0"} else None
            day = one_date(cells[0])
            result.append(("judge_appointments", dict(seat_ordinal=index, appointment_date=day, role=judge_role(cells[2]),
                           active_at_observation=active, quality_flags=[] if day else ["appointment_date_missing_or_multiple"])))
        for index, cells in enumerate(max(setting_candidates, key=len, default=[]), 1):
            setting, scheduled = one_date(cells[0]), one_date(cells[1])
            flags = []
            if not setting or not scheduled:
                flags.append("setting_or_schedule_date_missing_or_multiple")
            if setting and scheduled and scheduled < setting:
                flags.append("schedule_before_setting")
            result.append(("first_hearing_settings", dict(row_number=index, setting_date=setting,
                           scheduled_date=scheduled, quality_flags=flags)))
    elif kind == "show_putusan":
        # Exact canonical source label only, never generic putusan text/history.
        candidates = set()
        for t in cell_tables(tables):
            for cells in t:
                if len(cells) == 2 and key(cells[0]) == "tanggal putusan":
                    candidates.update(dates(cells[1]))
        for day in sorted(candidates):
            result.append(("decision_dates", dict(decision_date=day, label="Tanggal Putusan", eligible_date=0,
                           quality_flags=[] if len(candidates) == 1 else ["multiple_explicit_decision_dates"])))
    return result


def infer_court_type(name):
    value = key(name)
    if "militer tinggi" in value:
        return "DILMILTI"
    if "militer" in value:
        return "DILMIL"
    if "tinggi tata usaha" in value:
        return "PTTUN"
    if "tata usaha" in value:
        return "PTUN"
    if "syar" in value:
        return "MS"
    if "agama" in value:
        return "PA"
    if "negeri" in value:
        return "PN"
    return None


def store_case(db, record, live=False):
    listing = record if live else record.get("listing", {})
    case_id, number = listing.get("case_id"), listing.get("case_number")
    court = listing.get("court_name") or listing.get("court_key")
    if not case_id or not number:
        raise ValueError("case_identity_missing")
    if court and case_id != digest(court + "\0" + number):
        raise ValueError("stable_case_identity_mismatch")
    old = db.execute("SELECT case_number,court_name,registration_date FROM cases WHERE case_id=?", (case_id,)).fetchone()
    reg = listing.get("registration_date") or listing.get("register_date")
    if old and (old[0] != number or (old[1] and court and old[1] != court) or (old[2] and reg and old[2] != reg)):
        raise ValueError("case_identity_or_registration_conflict")
    db.execute("""INSERT INTO cases VALUES(?,?,?,?,?,?,?) ON CONFLICT(case_id) DO UPDATE SET
      court_type=COALESCE(excluded.court_type,cases.court_type),classification=COALESCE(excluded.classification,cases.classification),
      registration_date=COALESCE(cases.registration_date,excluded.registration_date)""",
      (case_id, number, court, listing.get("court_type") or infer_court_type(court), listing.get("classification"),
       reg, listing.get("source_url") or listing.get("detail_url")))
    return case_id


def ingest_case_record(db, record, path):
    path = Path(path).resolve()
    case_id = store_case(db, record)
    detail = record.get("detail") or {}
    if detail and (detail.get("case_id") != case_id or detail.get("case_number") != record["listing"]["case_number"]):
        raise ValueError("detail_identity_mismatch")
    court_root = path.parent.parent
    observed = detail.get("retrieved_utc")
    advertised = set(detail.get("skipped_tab_kinds") or [])
    fragments = {f["kind"]: f for f in detail.get("fragments", [])}
    advertised.update(fragments)
    main_verified = False
    try:
        raw, main_sha = verify_body(detail.get("detail_receipt"), court_root)
        _, content = parse_html(raw)
        if record["listing"]["case_number"] not in content:
            raise ValueError("main_detail_identity_not_found")
        main_verified = True
        html = raw.decode("utf-8", "replace")
        visible = set(re.findall(r'href\s*=\s*[\"\'](#[^\"\']*tabs[^\"\']*)[\"\']', html, re.I))
        for target, url in re.findall(r"\$\(\s*['\"](#[^'\"]+)['\"]\s*\)\s*\.load\(\s*['\"]([^'\"]+)['\"]", html):
            if target in visible:
                match = re.search(r"/(show_[a-z0-9_]+)(?:/|$)", url, re.I)
                if match:
                    advertised.add(match[1].casefold())
    except (OSError, ValueError, EOFError) as exc:
        main_sha = None
        if detail:
            flag(db, case_id, path, "main_detail_validation_failed", str(exc))
    for kind in KINDS:
        fragment = fragments.get(kind)
        if not fragment:
            status = "not_collected" if kind in advertised else "not_advertised" if main_verified else "main_detail_unavailable"
            add_source(db, case_id, kind, observed, "archive", status, path, sha=main_sha)
            continue
        receipt = fragment.get("receipt") or {}
        if receipt.get("status") != 200:
            add_source(db, case_id, kind, observed, "archive", "access_error", path, receipt,
                       flags=["http_status_" + str(receipt.get("status"))])
            continue
        try:
            if not main_verified:
                raise ValueError("main_detail_not_verified")
            raw, sha = verify_body(receipt, court_root)
            tables, content = parse_html(raw)
            store_fragment(db, case_id, kind, tables, content, receipt, path, "archive", sha, observed)
        except (OSError, ValueError, EOFError) as exc:
            add_source(db, case_id, kind, observed, "archive", "integrity_error", path, receipt, flags=[str(exc)])
            flag(db, case_id, path, "fragment_validation_failed", kind + ":" + str(exc))
    return case_id


def ingest_live_record(db, record, path):
    path = Path(path).resolve()
    if not record.get("identity_verified"):
        # Never ingest unverified live rows. Do not overwrite a verified archive case.
        flag(db, record.get("case_id"), path, "live_identity_unverified", "Audit live observation skipped")
        return None
    root = path.parent.parent
    main = next((f for f in record.get("fragments", []) if f.get("kind") == "detail"), None)
    if not main:
        raise ValueError("live_verified_main_receipt_missing")
    raw, _ = verify_body(main.get("receipt"), root)
    _, content = parse_html(raw)
    if record.get("case_number") not in content:
        raise ValueError("live_main_identity_not_found")
    case_id = store_case(db, record, live=True)
    observed = record.get("finished_utc") or record.get("started_utc")
    # Audit `archived` means the tab kind already existed in the reduced scrape,
    # not that this fresh receipt was reused. All verified live receipts qualify.
    fragments = {f["kind"]: f for f in record.get("fragments", [])}
    advertised = {t["kind"] for t in record.get("tabs", [])}
    for kind in KINDS:
        fragment = fragments.get(kind)
        if not fragment:
            add_source(db, case_id, kind, observed, "audit_live", "not_collected" if kind in advertised else "not_advertised", path)
            continue
        receipt = fragment.get("receipt") or {}
        if receipt.get("status") != 200:
            add_source(db, case_id, kind, observed, "audit_live", "access_error", path, receipt)
            continue
        try:
            raw, sha = verify_body(receipt, root)
            tables, content = parse_html(raw)
            store_fragment(db, case_id, kind, tables, content, receipt, path, "audit_live", sha, observed)
        except (OSError, ValueError, EOFError) as exc:
            add_source(db, case_id, kind, observed, "audit_live", "integrity_error", path, receipt, flags=[str(exc)])
            flag(db, case_id, path, "live_fragment_validation_failed", kind + ":" + str(exc))
    return case_id


def _rows(db, table, source):
    return [dict(r) for r in db.execute(f"SELECT * FROM {table} WHERE source_id=?", (source["source_id"],))] if source else []


def build_model_snapshot(db, case_id, cutoff, label="custom", mode="known_time"):
    """Strict mode uses source observations <= cutoff. Hindsight mode is explicit."""
    cutoff = instant(cutoff)
    if not cutoff:
        raise ValueError("Invalid prediction cutoff")
    if mode not in {"known_time", "retrospective_date_filtered_unverified"}:
        raise ValueError("Unknown temporal mode")
    case = dict(db.execute("SELECT * FROM cases WHERE case_id=?", (case_id,)).fetchone())
    day = local_day(cutoff)
    strict = mode == "known_time"
    sources = {}
    for kind in KINDS:
        query = "SELECT * FROM source_status WHERE case_id=? AND kind=? AND observed_at IS NOT NULL"
        params = [case_id, kind]
        if strict:
            query += " AND observed_at<=?"
            params.append(cutoff)
        row = db.execute(query + " ORDER BY observed_at DESC,source_id DESC LIMIT 1", params).fetchone()
        sources[kind] = dict(row) if row else None
    output = {"case_id": case_id, "case_number": case["case_number"], "court_type": case["court_type"],
              "registration_date": case["registration_date"], "prediction_cutoff_utc": cutoff,
              "prediction_day_jakarta": day, "snapshot_label": label, "temporal_mode": mode,
              "temporal_certification": "collector_observation_known_by_cutoff" if strict else "historical_publication_unverified",
              "same_day_event_policy": "exclude_date_only_events_on_prediction_day",
              "risk_state": "unknown_not_censor_certified", "recorded_decision_date": None,
              "model_eligible": None, "model_eligibility_reason": "pending_status_and_censoring_not_certified"}
    for kind, source in sources.items():
        output[kind.removeprefix("show_") + "_source_status"] = source["status"] if source else "not_observed_by_cutoff"
        output[kind.removeprefix("show_") + "_observed_at"] = source["observed_at"] if source else None
    # A later blank/hidden tab cannot erase an endpoint we previously observed.
    query = "SELECT * FROM decision_dates WHERE case_id=? AND eligible_date=1 AND decision_date<=?"
    params = [case_id, day]
    if strict:
        query += " AND observed_at<=?"
        params.append(cutoff)
    decision = [dict(r) for r in db.execute(query, params)]
    distinct_decisions = {r["decision_date"] for r in decision}
    if len(distinct_decisions) == 1:
        output["recorded_decision_date"] = next(iter(distinct_decisions))
        output["risk_state"] = "recorded_decision_on_or_before_cutoff"
        output["model_eligible"] = 0
        output["model_eligibility_reason"] = "endpoint_on_or_before_cutoff_features_are_diagnostics_only"
    elif len(distinct_decisions) > 1:
        output["risk_state"] = "conflicting_explicit_decision_dates_needs_review"
        output["model_eligibility_reason"] = "conflicting_explicit_decision_dates"
    def available(kind):
        return bool(sources[kind] and sources[kind]["status"] == "available")
    def prior(rows, field):
        return [r for r in rows if r[field] and (not case["registration_date"] or r[field] >= case["registration_date"]) and r[field] < day]
    all_costs = _rows(db, "cost_transactions", sources["show_biaya_perkara"])
    costs = prior(all_costs, "transaction_date")
    cost_dates_known = not any(not r["transaction_date"] for r in all_costs)
    first_instance_stage_known = bool(any(r["ledger_stage"] == "first_instance" for r in all_costs)
                                      and not any(r["ledger_stage"] == "unknown" for r in all_costs))
    for name, direction, predicate in [("income_idr_to_date", "income_idr", lambda r: True),
                                        ("ledger_outflow_idr_to_date", "expense_idr", lambda r: True),
                                        ("procedural_expense_idr_to_date", "expense_idr", lambda r: r["ledger_stage"] == "first_instance" and r["transaction_type"] not in {"refund", "judgment_related_expense"}),
                                        ("refund_idr_to_date", "expense_idr", lambda r: r["transaction_type"] == "refund")]:
        relevant = [r for r in costs if predicate(r)]
        # A null opposite direction is normal. A nonempty unparsable amount is not zero.
        bad = any(direction.split("_")[0] + "_amount_unparsed" in r["quality_flags"] for r in relevant)
        output[name] = sum(r[direction] or 0 for r in relevant) if available("show_biaya_perkara") and cost_dates_known and not bad else None
    if not first_instance_stage_known:
        output["procedural_expense_idr_to_date"] = None
    output["cost_transaction_count_to_date"] = len(costs) if available("show_biaya_perkara") and cost_dates_known else None
    output["all_ledger_income_idr_to_date"] = output["income_idr_to_date"]
    output["all_ledger_outflow_idr_to_date"] = output["ledger_outflow_idr_to_date"]
    output["all_ledger_refund_idr_to_date"] = output["refund_idr_to_date"]
    output["all_ledger_transaction_count_to_date"] = output["cost_transaction_count_to_date"]
    output["first_instance_procedural_expense_idr_to_date"] = output["procedural_expense_idr_to_date"]
    output["cost_scope_interpretation"] = "all_ledger totals include all accounting stages; first_instance procedural total excludes appeal/cassation/review/unknown stages and refunds/judgment-related expenses"
    all_history = _rows(db, "history_events", sources["show_riwayat_perkara"])
    history = prior(all_history, "event_date")
    history_dates_known = not any(not r["event_date"] for r in all_history)
    output["history_event_count_to_date"] = len(history) if available("show_riwayat_perkara") and history_dates_known else None
    schedule = prior(_rows(db, "hearing_schedule", sources["show_jadwal_sidang"]), "scheduled_date")
    all_schedule = _rows(db, "hearing_schedule", sources["show_jadwal_sidang"])
    schedule_dates_known = not any(not r["scheduled_date"] for r in all_schedule)
    days = {r["scheduled_date"] for r in schedule}
    output["observed_scheduled_hearing_row_count"] = len(all_schedule) if available("show_jadwal_sidang") else None
    output["observed_scheduled_hearing_day_count"] = len({r["scheduled_date"] for r in all_schedule if r["scheduled_date"]}) if available("show_jadwal_sidang") and schedule_dates_known else None
    output["past_scheduled_hearing_row_count"] = len(schedule) if available("show_jadwal_sidang") and schedule_dates_known else None
    output["past_scheduled_hearing_day_count"] = len(days) if available("show_jadwal_sidang") and schedule_dates_known else None
    output["last_past_scheduled_hearing_date"] = max(days) if days else None
    # Source agreement supports a recorded hearing milestone, not completed-session certainty.
    milestones = {r["event_date"] for r in history if r["event_type"] in {"first_hearing_scheduled", "hearing_stage_recorded"}}
    supported = days & milestones
    output["schedule_history_matching_prior_hearing_day_count"] = len(supported) if available("show_jadwal_sidang") and available("show_riwayat_perkara") else None
    output["supported_hearing_day_interpretation"] = "matching_prior_dated_records_not_certified_completed_hearings"
    output["completed_hearing_session_count"] = None
    output["completed_hearing_day_count"] = None
    future = [r["scheduled_date"] for r in _rows(db, "hearing_schedule", sources["show_jadwal_sidang"]) if r["scheduled_date"] and r["scheduled_date"] >= day]
    output["next_recorded_scheduled_hearing_date"] = min(future) if future else None
    settings = prior(_rows(db, "first_hearing_settings", sources["show_penetapan"]), "setting_date")
    setting = min(settings, key=lambda r: r["setting_date"]) if settings else None
    output["first_hearing_setting_date"] = setting["setting_date"] if setting else None
    output["first_hearing_scheduled_date"] = setting["scheduled_date"] if setting else None
    setting_section_known = bool(available("show_penetapan") and "first_hearing_setting_section_missing_or_no_rows" not in sources["show_penetapan"]["quality_flags"])
    output["first_hearing_set_by_date"] = int(bool(setting)) if setting_section_known else None
    judges = prior(_rows(db, "judge_appointments", sources["show_penetapan"]), "appointment_date")
    earliest = min((r["appointment_date"] for r in judges), default=None)
    initial = [r for r in judges if r["appointment_date"] == earliest] if earliest else []
    output["earliest_recorded_judge_appointment_date"] = earliest
    output["earliest_day_recorded_judge_count"], output["earliest_roster_status"] = panel_status(initial)
    output["earliest_roster_interpretation"] = "observed_earliest_dated_roster_not_certified_original_panel"
    all_judges = _rows(db, "judge_appointments", sources["show_penetapan"])
    active = [r for r in all_judges if r["active_at_observation"] == 1]
    # Current status is meaningful at its observation only; do not project backward.
    source_day = local_day(sources["show_penetapan"]["observed_at"]) if sources["show_penetapan"] else None
    active_future = any(not r["appointment_date"] or r["appointment_date"] > day for r in active)
    if source_day and source_day <= day and not active_future:
        output["observed_active_judge_count"], output["observed_active_roster_status"] = panel_status(active)
    else:
        output["observed_active_judge_count"], output["observed_active_roster_status"] = None, "historical_active_status_unavailable"
    output["active_roster_observed_at"] = sources["show_penetapan"]["observed_at"] if sources["show_penetapan"] else None
    output["judge_appointment_row_count_to_date"] = len(judges) if available("show_penetapan") else None
    output["scheduled_same_day_duplicate_row_count"] = len(schedule) - len(days) if available("show_jadwal_sidang") and schedule_dates_known else None
    return output


def model_cutoffs(db, case_id, custom=None, landmark_days=None):
    case = db.execute("SELECT registration_date FROM cases WHERE case_id=?", (case_id,)).fetchone()
    latest = db.execute("SELECT MAX(observed_at) FROM (SELECT observed_at FROM source_status WHERE case_id=? UNION ALL SELECT observed_at FROM listing_observations WHERE case_id=?)", (case_id, case_id)).fetchone()[0]
    if case[0]:
        yield "registration", instant(case[0])
    if latest:
        yield "latest_observation", latest
    if custom:
        yield "custom", instant(custom)
    if landmark_days and case[0] and latest:
        day, last = date.fromisoformat(case[0]), date.fromisoformat(local_day(latest))
        day += timedelta(days=landmark_days)
        while day <= last:
            yield "landmark", instant(day.isoformat())
            day += timedelta(days=landmark_days)


MODEL_INTEGER_FIELDS = {"model_eligible", "income_idr_to_date", "ledger_outflow_idr_to_date", "procedural_expense_idr_to_date",
    "refund_idr_to_date", "cost_transaction_count_to_date", "history_event_count_to_date",
    "all_ledger_income_idr_to_date", "all_ledger_outflow_idr_to_date", "all_ledger_refund_idr_to_date",
    "all_ledger_transaction_count_to_date", "first_instance_procedural_expense_idr_to_date",
    "observed_scheduled_hearing_row_count", "observed_scheduled_hearing_day_count", "past_scheduled_hearing_row_count",
    "past_scheduled_hearing_day_count", "schedule_history_matching_prior_hearing_day_count", "completed_hearing_session_count",
    "completed_hearing_day_count", "first_hearing_set_by_date", "earliest_day_recorded_judge_count",
    "observed_active_judge_count", "judge_appointment_row_count_to_date", "scheduled_same_day_duplicate_row_count"}


def materialize_model_snapshots(db, cutoff=None, landmark_days=None, retrospective=False):
    """Rebuild a typed derived table; raw source versions and event tables persist."""
    db.execute("DROP TABLE IF EXISTS model_snapshots")
    count, initialized = 0, False
    for (case_id,) in db.execute("SELECT case_id FROM cases ORDER BY case_id"):
        for label, prediction in model_cutoffs(db, case_id, cutoff, landmark_days):
            if not prediction:
                continue
            modes = ["known_time"] + (["retrospective_date_filtered_unverified"] if retrospective else [])
            for mode in modes:
                row = build_model_snapshot(db, case_id, prediction, label, mode)
                if not initialized:
                    column_defs = ",".join(f"{name} {'INTEGER' if name in MODEL_INTEGER_FIELDS else 'TEXT'}" for name in row)
                    db.execute(f"CREATE TABLE model_snapshots({column_defs},PRIMARY KEY(case_id,prediction_cutoff_utc,snapshot_label,temporal_mode))")
                    initialized = True
                insert(db, "model_snapshots", row)
                count += 1
                if count % 2000 == 0:
                    db.commit()
    if not initialized:
        db.execute("CREATE TABLE model_snapshots(case_id TEXT,prediction_cutoff_utc TEXT,temporal_mode TEXT)")
    db.commit()
    return count


def export_csv_tables(db, directory, cutoff=None, landmark_days=None, retrospective=False, snapshots=True, rebuild_snapshots=True):
    """Streaming machine interchange CSVs; no spreadsheet styling/formulas."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    counts = {}
    if snapshots and rebuild_snapshots:
        materialize_model_snapshots(db, cutoff, landmark_days, retrospective)
    tables = ("cases", "source_status", *EVENT_TABLES, "quality_events", "listing_observations") + (("model_snapshots",) if snapshots else ())
    for table in tables:
        if table in (*EVENT_TABLES, "source_status", "listing_observations"):
            cursor = db.execute(f"SELECT e.*,c.case_number,c.court_name FROM {table} e LEFT JOIN cases c USING(case_id)")
        else:
            cursor = db.execute(f"SELECT * FROM {table}")
        columns = [d[0] for d in cursor.description]
        count = 0
        with (directory / (table + ".csv")).open("w", encoding="utf-8-sig", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(columns)
            for row in cursor:
                writer.writerow(tuple(row))
                count += 1
        counts[table] = count
    return counts
