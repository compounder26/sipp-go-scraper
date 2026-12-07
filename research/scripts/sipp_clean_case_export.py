"""Add the notebook's case-wide research schema to the process SQLite database.

Base archives stay immutable. Existing public field names are retained, including
geographic provenance and explicit outcome/quality fields. A dictionary separates
candidate predictors, outcome fields and audit identifiers. This is an offline
materializer, not a new censoring or model eligibility rule.
"""
from __future__ import annotations
import argparse
import csv
import copy
import gzip
import hashlib
import json
import re
import sqlite3
import sys
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parents[2]
import build_sipp_survival_dataset as builder
import sipp_survival_fields as profile_fields

builder.dates_in = lru_cache(maxsize=100000)(builder.dates_in)
builder.field_column = lru_cache(maxsize=20000)(builder.field_column)
profile_fields.source_dates = lru_cache(maxsize=100000)(profile_fields.source_dates)
VERSION = 'sipp-clean-case-v5'
LATEST_SIMPLE_VIEW_SQL = '''CREATE VIEW research_features_latest_simple AS
SELECT court_name,branch,court_type,court_level,court_class,province,
       case_classification,case_number_category,
       registration_month,prediction_day_jakarta,listing_status,judgment_date,
       terminal_event_type,event_observed,duration_days,
       all_ledger_income_idr_to_date,all_ledger_outflow_idr_to_date,
       all_ledger_refund_idr_to_date,all_ledger_transaction_count_to_date,
       history_event_count_to_date,
       observed_scheduled_hearing_row_count,observed_scheduled_hearing_day_count,
       past_scheduled_hearing_row_count,past_scheduled_hearing_day_count,
       last_past_scheduled_hearing_date,next_recorded_scheduled_hearing_date,
       first_hearing_setting_date,first_hearing_scheduled_date,
       earliest_recorded_judge_appointment_date,earliest_day_recorded_judge_count,
       observed_active_judge_count
FROM research_features_latest'''
DEFAULT_METADATA = ROOT / 'research/reference/court_metadata_enriched.json'
DEFAULT_DICTIONARY = ROOT / 'research/reference/public_field_dictionary.csv'
INTS = {'registration_year','registration_month','event_observed','duration_days','detail_complete',
        'survival_fields_complete','history_terminal_marker','pending_status_observed','event_status_conflict',
        'court_listing_complete','court_case_tabs_complete','attachments_count','atomic_scope_complete',
        'court_requested_scope_complete','court_expected_listings','listing_detail_run_match',
        'listing_detail_registration_match','listing_detail_status_match','detail_available','frozen_listing_present',
        'pending_snapshot_duration_days_assumption','process_fields_complete'}
REALS = {'latitude','longitude'}
PROCESS_MEANINGS = {
 'transaction_date':'Date written on the ledger transaction; not its publication date.',
 'description':'Original ledger description, such as Panjar Biaya Perkara or Pengembalian Sisa Panjar.',
 'income_idr':'Pemasukan on this transaction in rupiah. An empty opposite-direction cell remains NULL.',
 'expense_idr':'Pengeluaran on this transaction in rupiah, including refunds where the ledger records them.',
 'balance_idr':'Reported balance after this ledger entry. Do not sum balances.',
 'transaction_type':'Derived deposit, top-up, refund, procedural expense, judgment-related expense or unknown category.',
 'table_index':'Source ledger table ordinal, distinguishing several ledgers on one page.',
 'ledger_stage':'Stage from an explicit BIAYA TINGKAT heading: first instance, appeal, cassation, review or unknown.',
 'ledger_heading':'Original BIAYA TINGKAT text supporting the ledger stage.',
 'event_date':'Date written on a history entry; the entry may describe a plan.',
 'phase':'Original Tahapan text from case history.', 'process':'Original Proses text from case history.',
 'event_type':'Normalized event category derived from the original phase/process.',
 'scheduled_date':'Date planned for a hearing, separate from its setting date and evidence of occurrence.',
 'actual_date':'Supported actual hearing date. NULL when a schedule alone cannot establish occurrence.',
 'start_time':'Recorded hearing start time; not proof of attendance or completion.',
 'end_time':'Recorded hearing end time; open-ended Selesai remains unknown.',
 'time_text':'Original schedule time text retained for checking parsed times.',
 'agenda':'Original hearing agenda or activity name. It is not a unique session identifier.',
 'room_parties':'Original room/parties information in the schedule.',
 'postponement_reason':'Original Alasan Ditunda text. It can describe the next activity and does not alone prove cancellation.',
 'occurrence_status':'Interpretation distinguishing plans and dated records from certified occurrences.',
 'appointment_date':'Date written on a judge appointment row.',
 'role':'Judge seat role: chair, member, single judge or another judge role. Excludes clerks and bailiffs.',
 'active_at_observation':'Aktif flag at the page observation; does not give a historical removal date.',
 'seat_ordinal':'Judge seat row ordinal. Identically redacted names can represent different seats.',
 'setting_date':'Date the first-hearing setting was recorded, separate from the planned hearing date.',
 'observed_at':'UTC timestamp when this collector captured this source version; not first publication.',
 'source_id':'Stable identifier linking an event row to its source_status record.',
 'source_url':'Public source-page URL recorded in the receipt.',
 'source_path':'Local evidence/checkpoint path for provenance.',
 'body_sha256':'SHA-256 of the decoded saved source response.',
 'row_id':'Stable source-version row identifier; not a predictor.',
 'event_key':'Normalized row identity preserving repeated legitimate occurrences; not a certified hearing ID.',
 'row_number':'Original numbered row, retaining same-date transaction/schedule ordering.',
 'quality_flags':'Machine-readable parsing, date or roster issues; missing values are not replaced with zero.',
 'kind':'SIPP source tab type.', 'status':'Source retrieval/parsing state; available, empty, unknown and not advertised differ.',
 'origin':'Archive, audit-live or augmentation provenance of the source observation.',
 'row_count':'Number of parsed relevant rows in this source version; not an independent event count.',
 'prediction_cutoff_utc':'Timestamp at which this model feature snapshot is evaluated.',
 'prediction_day_jakarta':'Jakarta calendar date corresponding to the prediction cutoff.',
 'snapshot_label':'Registration, latest observation, custom cutoff or a requested landmark.',
 'temporal_mode':'Strict collector-known time, or explicitly unverified retrospective date filtering.',
 'temporal_certification':'Availability basis of the snapshot. Event dates alone do not certify past publication.',
 'same_day_event_policy':'Convention for date-only events on the prediction day.',
 'risk_state':'Recorded decision or unresolved risk state; does not certify pending follow-up or censoring.',
 'model_eligible':'0 when the known decision endpoint has already occurred; NULL when risk-set eligibility remains uncertified.',
 'recorded_decision_date':'Unambiguous, guarded explicit Tanggal Putusan known in eligible source observations.',
 'income_idr_to_date':'Cumulative eligible ledger pemasukan before the cutoff day.',
 'ledger_outflow_idr_to_date':'Cumulative eligible ledger pengeluaran before cutoff, including refunds.',
 'procedural_expense_idr_to_date':'Eligible first-instance ledger expenditure excluding refunds, recognized judgment-related expenditure and other legal stages.',
 'refund_idr_to_date':'Eligible Pengembalian Sisa Panjar ledger outflow, retained separately from procedural costs.',
 'cost_transaction_count_to_date':'Number of eligible dated ledger transactions, not sum of balances or total rows.',
 'all_ledger_income_idr_to_date':'Eligible dated pemasukan across every ledger stage; stage-specific modelling must use the stage labels.',
 'all_ledger_outflow_idr_to_date':'Eligible dated pengeluaran across every ledger stage, including refunds.',
 'all_ledger_refund_idr_to_date':'Eligible refunds across every ledger stage.',
 'all_ledger_transaction_count_to_date':'Eligible dated transaction rows across every ledger stage, preserving each ledger identity.',
 'first_instance_procedural_expense_idr_to_date':'Eligible first-instance expenses, excluding appeal/cassation/review/unknown stages, refunds and recognized judgment expenses.',
 'cost_scope_interpretation':'Explains which totals include all ledgers and which restrict to original-instance expenses.',
 'history_event_count_to_date':'Count of dated prior history entries, including procedural steps. Not a completed-hearing count.',
 'past_scheduled_hearing_row_count':'Number of schedule entries with dates before cutoff. Occurrence remains unverified.',
 'past_scheduled_hearing_day_count':'Number of distinct scheduled dates before cutoff. Multiple same-day entries count one day.',
 'last_past_scheduled_hearing_date':'Latest recorded scheduled date before cutoff; not certified last completed hearing.',
 'schedule_history_matching_prior_hearing_day_count':'Prior dates appearing in both schedule and hearing-related history; source agreement alone does not prove completion.',
 'completed_hearing_session_count':'Completed-session count. Currently NULL because the retained sources do not certify sessions.',
 'completed_hearing_day_count':'Completed-hearing day count. Currently NULL rather than fabricated from past plans.',
 'next_recorded_scheduled_hearing_date':'Earliest recorded plan on or after the cutoff day, from eligible source observations.',
 'first_hearing_setting_date':'Earliest eligible recorded setting date for the first hearing.',
 'first_hearing_scheduled_date':'Planned date associated with the first-hearing setting; does not certify occurrence.',
 'first_hearing_set_by_date':'Whether an eligible setting is recorded; missing setting-section information stays unknown.',
 'earliest_recorded_judge_appointment_date':'Earliest eligible date among recorded judge rows; not certified original appointment.',
 'earliest_day_recorded_judge_count':'Count of seats in a coherent earliest-day recorded roster, with partial/inconsistent rosters unknown.',
 'observed_active_judge_count':'Coherent active-roster count at its eligible observation; not all judges ever appointed.',
 'active_roster_observed_at':'Capture timestamp supporting the observed active roster.',
 'judge_appointment_row_count_to_date':'Prior dated judge assignment rows, including replacements; not panel size.',
 'scheduled_same_day_duplicate_row_count':'Prior schedule rows minus distinct scheduled dates; flags possible same-day duplication.',
}


def read(path, default=None):
    return json.loads(Path(path).read_text(encoding='utf-8-sig')) if Path(path).exists() else default


def sha(data):
    return hashlib.sha256(data).hexdigest()


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def clean_value(name, value):
    if value is None or value == '' or value == 'null' or value == '[]':
        return None
    if name in INTS:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
    if name in REALS:
        try:
            number = float(value)
            if name == 'latitude' and not -90 <= number <= 90:
                return None
            if name == 'longitude' and not -180 <= number <= 180:
                return None
            return number
        except (TypeError, ValueError):
            return None
    return str(value)


def listing_checkpoint_run_match(listing_run, record):
    checkpoint_run = record.get('last_seen_run') or (record.get('detail') or {}).get('run_id') or record.get('run_id')
    return int(listing_run == checkpoint_run) if listing_run and checkpoint_run else None


def verify_case_identity(identity, listing, court_name):
    """An archive overlap must not change the meaning of a shared case ID."""
    candidate = (listing.get('case_number'), court_name, listing.get('register_date'))
    if identity and any(a and b and a != b for a,b in zip(identity,candidate)):
        raise ValueError('Case identity or registration conflict across sources')
    return candidate


def reconcile_dates(row, listing, detail, complete, fields):
    """Reconcile whitespace/case labels without changing source-field identities."""
    canonical = {}
    for (kind, label), values in fields.items():
        k = (kind, ' '.join(label.split()).casefold().rstrip(':').strip())
        canonical.setdefault(k, [])
        canonical[k].extend(v for v in values if v not in canonical[k])
    reg = listing.get('register_date') or ''
    reg_detail = builder.labelled_dates(canonical, {'detail'}, {'tanggal pendaftaran','tanggal register','tanggal registrasi'})
    judgments = builder.labelled_dates(canonical, {'show_putusan'}, {'tanggal putusan'})
    status, event, end = builder.classify_endpoint(reg, reg_detail, judgments,
        detail if complete or profile_fields.reduced_fields_complete(detail) else None,
        canonical, listing.get('listing_status'), row['observation_date_guard'],
        row['history_last_dated_row_candidate'], bool(row['history_terminal_marker']))
    row.update(registration_dates_detail_json=builder.json_text(reg_detail),
        judgment_dates_candidates_json=builder.json_text(judgments),
        judgment_date=judgments[0] if len(judgments) == 1 else '', analysis_status=status,
        event_observed=event if event is not None else '', analysis_end_date=end,
        censor_date=end if event == 0 else '',
        duration_days=(datetime.fromisoformat(end)-datetime.fromisoformat(reg)).days if end else '',
        endpoint_definition='recorded_putusan_whitespace_reconciled_v2',
        event_status_conflict=int(event == 1 and (listing.get('listing_status') or '').strip().casefold() in builder.PENDING))
    if status != 'pending_censor_cutoff_unverified':
        row['pending_snapshot_censor_date_assumption'] = ''
        row['pending_snapshot_duration_days_assumption'] = ''
    for column, labels in [('minutasi_dates_json',{'tanggal minutasi'}),
                            ('finality_dates_json',{'tanggal bht','tanggal inkracht','tanggal berkekuatan hukum tetap'}),
                            ('execution_dates_json',{'tanggal eksekusi','tanggal pelaksanaan eksekusi'})]:
        row[column] = builder.json_text(builder.labelled_dates(canonical,
            {'show_putusan'} if column == 'minutasi_dates_json' else {k for k, _ in canonical}, labels))
    row['disposition_text'] = builder.json_text(list(dict.fromkeys(v for (k,l), values in canonical.items()
        if k == 'show_putusan' and l == 'status putusan' for v in values if v.strip())))
    canonical_detail = copy.deepcopy(detail)
    if canonical_detail:
        for _,tables,_ in builder.table_sources(canonical_detail):
            for table in tables:
                for source_row in table:
                    cells = source_row.get('cells',[])
                    if len(cells) == 2:
                        cells[0] = ' '.join(cells[0].split()).casefold().rstrip(':').strip()
    row.update(profile_fields.termination_evidence(canonical_detail,reg,row['observation_date_guard']))


def selection(path):
    if not path:
        return None
    path = Path(path)
    if path.suffix.casefold() == '.csv':
        with path.open(encoding='utf-8-sig', newline='') as f:
            return {r['case_id'] for r in csv.DictReader(f)}
    data = path.read_text(encoding='utf-8-sig')
    return set(json.loads(data)) if data.lstrip().startswith('[') else {x.strip() for x in data.splitlines() if x.strip()}


def source_listings(directory):
    """Latest observed journal row per case, retaining its own page receipt."""
    result = {}
    journal = directory / 'listing_pages.jsonl'
    if journal.exists():
        with journal.open(encoding='utf-8') as stream:
            for line in stream:
                if not line.strip():
                    continue
                page = json.loads(line)
                for row in page.get('rows') or []:
                    if '2026-01-01' <= (row.get('register_date') or '') < '2027-01-01':
                        result[row['case_id']] = (row, page.get('run_id',''), page.get('receipt') or {})
    return result


def listing_evidence(directory, receipt, cache):
    token = receipt.get('decoded_body_sha256')
    if not token:
        return {}
    if token not in cache:
        path = (directory / receipt.get('body_gzip','')).resolve()
        if not path.is_relative_to(directory.resolve()):
            raise ValueError('Listing body path outside archive')
        body = gzip.decompress(path.read_bytes())
        if sha(body) != token:
            raise ValueError('Listing object hash mismatch')
        value, stamp, tz = '', '', ''
        at = body.find(b'Pembaharuan Data')
        if at >= 0:
            from bs4 import BeautifulSoup
            tx = BeautifulSoup(body[max(0,at-100):at+1200], 'html.parser').get_text(' ',strip=True)
            match = re.search(r'Pembaharuan Data\s*:\s*(.{0,100}?)\s*,?\s*Total\s*:', tx)
            value = match[1].strip() if match else ''
            ds = builder.dates_in(value)
            stamp = ds[0] if len(ds) == 1 else ''
            m = re.search(r'\b(WIB|WITA|WIT)\b', value)
            tz = m[1] if m else ''
        cache[token] = dict(portal_sync_text=value,portal_sync_date=stamp,
            portal_sync_timezone_label=tz,portal_sync_object_path=str(path))
    return dict(cache[token], retrieved_utc=receipt.get('retrieved_utc',''))


def normalized_case_values(columns, listing, record, run, court, meta, summary, directory, evidence, raw_sha):
    """Pure existing preparation rules; no ranking, evidence reads or DB writes."""
    detail = record.get('detail')
    row,fields = builder.case_row(listing,detail,bool(record.get('detail_complete')),run,court,meta,summary,directory,evidence,include_raw=False)
    reconcile_dates(row,listing,detail,bool(record.get('detail_complete')),fields)
    row.update(atomic_scope_complete=int(bool(record.get('scope_complete'))),
        process_fields_complete=int(bool(detail and detail.get('collection_profile')=='process-v1' and detail.get('process_fields_complete'))),
        court_requested_scope_complete=int(bool(summary.get('requested_scope_complete'))),
        court_expected_listings=summary.get('start_total'),
        listing_detail_run_match=listing_checkpoint_run_match(run,record),
        listing_detail_registration_match=int(listing['register_date']==record.get('listing',{}).get('register_date'))
            if record.get('listing',{}).get('register_date') else None,
        listing_detail_status_match=int(listing.get('listing_status')==record.get('listing',{}).get('listing_status'))
            if listing.get('listing_status') and record.get('listing',{}).get('listing_status') else None,
        detail_available=int(bool(detail)),frozen_listing_present=int(bool(evidence.get('retrieved_utc'))),
        atomic_record_sha256=raw_sha)
    # frozen_listing_present records the receipt's presence, which can differ
    # from an evidence timestamp. Parent passes the exact original flag below.
    row['frozen_listing_present'] = evidence.get('_frozen_listing_present', row['frozen_listing_present'])
    for (kind,label),values in fields.items():
        column = builder.field_column(kind,label)
        if column in columns:
            row[column] = builder.json_text(values)
    return [clean_value(c,row.get(c)) for c in columns]


def set_casewide_export_status(db, seen, wanted=None, limit=0, errors=None, ended=None, stored_case_ids=None):
    """Export completion concerns supplied/selected cases, never augmentation.

    A selected or limited export is explicitly labelled as such. A finished run
    with missing requested cases cannot clear an interrupted/partial state into
    a claim that the complete cohort was materialized.
    """
    seen = set(seen)
    errors = errors or []
    if stored_case_ids is None:
        stored_case_ids = {row[0] for row in db.execute('SELECT case_id FROM cases_clean')}
    expected = set(wanted) if wanted is not None and (not limit or len(seen) < limit) else seen
    missing = expected.difference(stored_case_ids)
    selected = wanted is not None or bool(limit)
    if errors:
        status = 'partial_with_errors'
    elif missing:
        status = 'partial_missing_cases'
    elif not expected:
        status = 'empty_scope'
    else:
        status = 'selection_complete' if selected else 'complete'
    total = db.execute('SELECT COUNT(*) FROM cases_clean').fetchone()[0]
    detail = dict(status=status,scope='selected_supplied_archive_cases_2026' if selected else 'all_supplied_archive_cases_2026',
        expected_cases=len(expected),visited_cases=len(seen),matched_expected_cases=len(expected)-len(missing),
        missing_cases=len(missing),missing_case_examples=sorted(missing)[:20],error_count=len(errors),
        stored_case_rows=total,limit=limit or None,
        meaning='Case-wide export only; source augmentation and national population coverage are separate.',
        updated_utc=ended or datetime.now(timezone.utc).isoformat())
    db.execute('CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
    values = {'casewide_export_status':status,'casewide_export_rows':str(total),
        'casewide_export_scope':detail['scope'],'casewide_export_expected_cases':str(len(expected)),
        'casewide_export_missing_cases':str(len(missing)),'casewide_export_error_count':str(len(errors)),
        'casewide_export_updated_utc':detail['updated_utc'],
        'casewide_export_detail':json.dumps(detail,ensure_ascii=False)}
    db.executemany('INSERT OR REPLACE INTO metadata(key,value) VALUES(?,?)',values.items())
    return detail


def materialize(archives, database, metadata_path=DEFAULT_METADATA, dictionary_path=DEFAULT_DICTIONARY,
                case_list=None, limit=0, csv_dir=None, workers=1):
    if not 1 <= workers <= 16:
        raise ValueError('workers must be between 1 and 16')
    with Path(dictionary_path).open(encoding='utf-8-sig',newline='') as f:
        dictionary = list(csv.DictReader(f))
    if not any(d['column']=='process_fields_complete' for d in dictionary):
        dictionary.append(dict(column='process_fields_complete',description='Advertised required process-v1 routes were collected and validated. Separate from full-tab and survival-v1 completeness; not follow-up or censoring certification.',role='source_or_audit_not_automatic_predictor',source_kind='',source_label=''))
    columns = [r['column'] for r in dictionary]
    metadata = read(metadata_path, [])
    if isinstance(metadata,dict):
        metadata = metadata.get('courts',metadata.get('rows',[]))
    metadata = {r['court_name']:r for r in metadata}
    context_hash = sha(Path(metadata_path).read_bytes()+Path(dictionary_path).read_bytes()+VERSION.encode())
    wanted = selection(case_list)
    database = Path(database)
    database.parent.mkdir(parents=True,exist_ok=True)
    db = sqlite3.connect(database)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=NORMAL')
    definitions = [quote(c)+' '+('INTEGER' if c in INTS else 'REAL' if c in REALS else 'TEXT')+
                   (' PRIMARY KEY' if c == 'case_id' else '') for c in columns]
    db.execute('CREATE TABLE IF NOT EXISTS cases_clean('+','.join(definitions)+')')
    actual = [r[1] for r in db.execute('PRAGMA table_info(cases_clean)')]
    if actual == columns[:len(actual)] and len(actual)<len(columns):
        for c in columns[len(actual):]:
            db.execute('ALTER TABLE cases_clean ADD COLUMN '+quote(c)+' '+('INTEGER' if c in INTS else 'REAL' if c in REALS else 'TEXT'))
        actual = [r[1] for r in db.execute('PRAGMA table_info(cases_clean)')]
    if actual != columns:
        raise ValueError('Clean case schema changed; use a fresh output database')
    db.execute('CREATE TABLE IF NOT EXISTS clean_case_inputs(case_id TEXT PRIMARY KEY,input_sha256 TEXT,source_path TEXT,updated_utc TEXT)')
    if 'source_rank' not in {r[1] for r in db.execute('PRAGMA table_info(clean_case_inputs)')}:
        db.execute('ALTER TABLE clean_case_inputs ADD COLUMN source_rank TEXT')
    db.execute('CREATE TABLE IF NOT EXISTS feature_dictionary(table_name TEXT,column_name TEXT,description TEXT,role TEXT,sqlite_type TEXT,source_kind TEXT,source_label TEXT,PRIMARY KEY(table_name,column_name))')
    db.execute('CREATE TABLE IF NOT EXISTS clean_export_runs(run_id TEXT PRIMARY KEY,version TEXT,archives_json TEXT,metadata_sha256 TEXT,dictionary_sha256 TEXT,started_utc TEXT,ended_utc TEXT,cases INTEGER,changed INTEGER,errors_json TEXT)')
    db.execute('CREATE TABLE IF NOT EXISTS court_metadata(court_name TEXT PRIMARY KEY,court_key TEXT,court_type TEXT,court_level TEXT,court_class TEXT,province TEXT,province_code TEXT,province_basis TEXT,province_as_of TEXT,province_source_url TEXT,province_caveat TEXT,latitude REAL,longitude REAL,seat_city TEXT,office_address TEXT)')
    court_columns = [r[1] for r in db.execute('PRAGMA table_info(court_metadata)')]
    for name, meta in metadata.items():
        db.execute('INSERT OR REPLACE INTO court_metadata VALUES('+','.join('?' for _ in court_columns)+')',
            [clean_value(c,meta.get(c)) for c in court_columns])
    for d in dictionary:
        c = d['column']
        description = d['description']
        if c == 'endpoint_definition':
            description += ' Current clean export reconciles source-label whitespace/case; frozen study inputs retain their original endpoint version.'
        if c == 'listing_detail_run_match':
            description = 'Latest listing run matches the checkpoint last_seen_run (or explicit legacy run ID). Unknown when either is absent. This does not prove reused detail receipts are fresh.'
        db.execute('INSERT OR REPLACE INTO feature_dictionary VALUES(?,?,?,?,?,?,?)',
            ('cases_clean',c,description,d.get('role',''), 'INTEGER' if c in INTS else 'REAL' if c in REALS else 'TEXT',d.get('source_kind',''),d.get('source_label','')))
    known = dict(db.execute('SELECT case_id,input_sha256 FROM clean_case_inputs'))
    identities = {r[0]:tuple(r[1:]) for r in db.execute('SELECT case_id,case_number,court_name,registration_date FROM cases_clean')}
    process_identities = {}
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cases'").fetchone():
        process_identities = {r[0]:tuple(r[1:]) for r in db.execute('SELECT case_id,case_number,court_name,registration_date FROM cases')}
    ranks = {cid:json.loads(rank) for cid,rank in db.execute('SELECT case_id,source_rank FROM clean_case_inputs WHERE source_rank IS NOT NULL')}
    insert_sql = 'INSERT INTO cases_clean('+','.join(map(quote,columns))+') VALUES('+','.join('?' for _ in columns)+') ON CONFLICT(case_id) DO UPDATE SET '+','.join(quote(c)+'=excluded.'+quote(c) for c in columns if c != 'case_id')
    started = datetime.now(timezone.utc).isoformat()
    run_id = started.replace(':','').replace('.','')
    count = changed = 0
    seen, errors = set(), []
    scan_seconds = compute_seconds = 0.0
    progress_bucket = 0
    def persist_prepared(metadata, values, error):
        nonlocal changed, progress_bucket
        cid, source_path = metadata['case_id'], metadata['source_path']
        if error:
            errors.append({'case_id':cid,'source_path':source_path,'error':error})
            return
        db.execute(insert_sql,values)
        db.execute('INSERT OR REPLACE INTO clean_case_inputs(case_id,input_sha256,source_path,updated_utc,source_rank) VALUES(?,?,?,?,?)',
            (cid,metadata['input_hash'],metadata['input_path'],started,json.dumps(metadata['rank'])))
        known[cid] = metadata['input_hash']
        ranks[cid] = metadata['rank']
        identities[cid] = metadata['identity']
        changed += 1
        if changed // 2000 > progress_bucket:
            progress_bucket = changed // 2000
            db.commit()
            print(json.dumps({'phase':'clean_cases','visited_cases':count,'changed_cases':changed,'errors':len(errors),'court':metadata['court_name'],'workers':workers}),flush=True)
    pool = None
    if workers > 1:
        from sipp_clean_case_workers import NormalizationPool
        pool = NormalizationPool(workers,persist_prepared)
    db.commit()
    try:
        for archive in map(Path,archives):
            archive = archive.resolve()
            if (archive/'writer.lock').exists():
                raise RuntimeError('Archive writer is active; export a stopped base collection')
            inventory_data = read(archive/'full_inventory.json') or read(archive/'coverage_manifest.json',{}).get('selected_courts',[])
            inventory = {r['court_name']:r for r in inventory_data}
            for directory in sorted((archive/'courts').iterdir()):
                if not directory.is_dir():
                    continue
                summary = read(directory/'latest_summary.json',{})
                name = summary.get('court_name')
                if not name:
                    continue
                court = inventory.get(name,dict(court_name=name,branch=summary.get('branch',''),court_type=summary.get('court_type','')))
                meta = metadata.get(name,{})
                court_context_hash = sha(json.dumps([summary,court],ensure_ascii=False,sort_keys=True).encode()+context_hash.encode())
                scan_started = perf_counter()
                listings = source_listings(directory)
                paths = {p.stem:p for p in (directory/'cases').glob('*.json')}
                for cid,path in paths.items():
                    if cid not in listings:
                        record = read(path,{})
                        row = record.get('listing',{})
                        if '2026-01-01' <= (row.get('register_date') or '') < '2027-01-01':
                            listings[cid] = (row,record.get('last_seen_run',''),{})
                scan_seconds += perf_counter()-scan_started
                sync_cache = {}
                for cid,(listing,run,receipt) in listings.items():
                    if wanted is not None and cid not in wanted:
                        continue
                    if limit and count >= limit and cid not in seen:
                        break
                    if cid not in seen:
                        seen.add(cid)
                        count += 1
                    path = paths.get(cid)
                    raw = path.read_bytes() if path else b''
                    record = json.loads(raw) if raw else {}
                    detail = record.get('detail')
                    try:
                        identity = verify_case_identity(identities.get(cid),listing,name)
                        verify_case_identity(process_identities.get(cid),listing,name)
                    except ValueError as e:
                        errors.append({'case_id':cid,'source_path':str(path),'error':str(e)})
                        continue
                    rank = [int(bool(detail) and bool(record.get('scope_complete') or record.get('detail_complete'))),
                        (detail or {}).get('retrieved_utc',''),receipt.get('retrieved_utc',''),str(path) if path else str(directory)]
                    if cid in ranks and rank < ranks[cid]:
                        continue
                    input_hash = sha(raw+json.dumps([listing,run,receipt],ensure_ascii=False,sort_keys=True).encode()+court_context_hash.encode())
                    if known.get(cid) == input_hash:
                        continue
                    pending_job = None
                    try:
                        if cid != sha((name+'\0'+listing['case_number']).encode()):
                            raise ValueError('Case identifier mismatch')
                        evidence = listing_evidence(directory,receipt,sync_cache)
                        evidence['_frozen_listing_present'] = int(bool(receipt))
                        arguments = (columns,listing,record,run,court,meta,summary,directory,evidence,sha(raw) if raw else '')
                        pending_metadata = dict(case_id=cid,input_hash=input_hash,source_path=str(path),
                            input_path=str(path) if path else str(directory/'listing_pages.jsonl'),rank=rank,
                            identity=identity,court_name=name)
                        if pool:
                            pending_job = (pending_metadata,arguments)
                        else:
                            compute_started = perf_counter()
                            values = normalized_case_values(*arguments)
                            compute_seconds += perf_counter()-compute_started
                            persist_prepared(pending_metadata,values,None)
                    except Exception as e:
                        errors.append({'case_id':cid,'source_path':str(path),'error':str(e)})
                    if pending_job:
                        # Pool/IPC/SQLite-writer failures abort the run. They must
                        # never be attributed to one current case and lose a batch.
                        pool.add(*pending_job)
                if pool:
                    pool.flush()
                db.commit()
                if limit and count >= limit:
                    break
            if limit and count >= limit:
                break
    finally:
        if pool:
            pool.close()
            compute_seconds = pool.compute_seconds
    db.execute('CREATE INDEX IF NOT EXISTS cases_clean_court ON cases_clean(court_name)')
    db.execute('CREATE INDEX IF NOT EXISTS cases_clean_registration ON cases_clean(registration_date)')
    db.execute('CREATE INDEX IF NOT EXISTS cases_clean_type ON cases_clean(court_type,case_classification)')
    db.execute('CREATE INDEX IF NOT EXISTS cases_clean_province ON cases_clean(province)')
    db.execute('CREATE INDEX IF NOT EXISTS cases_clean_number ON cases_clean(case_number)')
    db.execute('DROP VIEW IF EXISTS cases_eda')
    db.execute('CREATE VIEW cases_eda AS SELECT case_id,case_number,court_name,branch,court_type,court_level,court_class,case_classification,case_number_category,registration_date,registration_year,registration_month,province,province_code,province_basis,province_as_of,province_source_url,province_caveat,latitude,longitude,judgment_date,analysis_status,event_observed,duration_days,detail_available FROM cases_clean')
    db.execute('DROP VIEW IF EXISTS baseline_predictor_candidates')
    db.execute('CREATE VIEW baseline_predictor_candidates AS SELECT case_id,court_key,branch,court_type,court_level,case_classification,case_number_category,registration_year,registration_month FROM cases_clean')
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='source_status'").fetchone():
        db.execute('DROP VIEW IF EXISTS latest_source_status')
        db.execute('CREATE VIEW latest_source_status AS SELECT * FROM (SELECT s.*, ROW_NUMBER() OVER (PARTITION BY case_id,kind ORDER BY observed_at DESC,source_id DESC) AS source_version_rank FROM source_status s) WHERE source_version_rank=1')
        kinds = {'cost_transactions':'show_biaya_perkara','history_events':'show_riwayat_perkara',
                 'hearing_schedule':'show_jadwal_sidang','judge_appointments':'show_penetapan',
                 'first_hearing_settings':'show_penetapan','decision_dates':'show_putusan'}
        for table,kind in kinds.items():
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone():
                db.execute('DROP VIEW IF EXISTS current_'+table)
                db.execute('CREATE VIEW current_'+table+' AS SELECT e.*,c.case_number,c.court_name FROM '+table+
                    ' e JOIN latest_source_status s ON s.source_id=e.source_id AND s.kind='+repr(kind)+
                    ' LEFT JOIN cases c ON c.case_id=e.case_id')
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='model_snapshots'").fetchone():
        process_columns = [r[1] for r in db.execute('PRAGMA table_info(model_snapshots)')]
        combined = 'c.*'+''.join(',m.'+quote(c)+' AS '+quote(c if c not in columns else 'process_'+c)
            for c in process_columns if c not in {'case_id','case_number','court_name','court_type','registration_date'})
        for name,label in [('research_features_registration','registration'),('research_features_latest','latest_observation')]:
            db.execute('DROP VIEW IF EXISTS '+name)
            db.execute('CREATE VIEW '+name+' AS SELECT '+combined+' FROM cases_clean c LEFT JOIN model_snapshots m ON m.case_id=c.case_id AND m.snapshot_label='+repr(label)+" AND m.temporal_mode='known_time'")
        db.execute('DROP VIEW IF EXISTS research_features_latest_simple')
        db.execute(LATEST_SIMPLE_VIEW_SQL)
    for table in ['cases','source_status','listing_observations','cost_transactions','history_events','hearing_schedule',
                  'judge_appointments','first_hearing_settings','decision_dates','quality_events','model_snapshots']:
        for _,column,sql_type,*_ in db.execute('PRAGMA table_info('+table+')'):
            if column in {'case_id','case_number','court_name','court_type','registration_date'}:
                description = next((d['description'] for d in dictionary if d['column']==column),'Case identity or classification.')
            else:
                description = PROCESS_MEANINGS.get(column)
                if not description and column.endswith('_source_status'):
                    description = 'Source availability/parsing state at the snapshot cutoff; unknown is not zero.'
                if not description and column.endswith('_observed_at'):
                    description = 'Capture timestamp supporting this source value; not first publication.'
                if not description:
                    description = 'Recorded '+column.replace('_',' ')+' supporting source interpretation or quality checks; see the storage definitions.'
            role = 'conditional_at_prediction_cutoff' if table=='model_snapshots' and column in PROCESS_MEANINGS and column not in {
                'model_eligible','risk_state','recorded_decision_date','prediction_cutoff_utc','prediction_day_jakarta',
                'snapshot_label','temporal_mode','temporal_certification','same_day_event_policy','active_roster_observed_at'} else 'source_or_audit_not_automatic_predictor'
            db.execute('INSERT OR REPLACE INTO feature_dictionary VALUES(?,?,?,?,?,?,?)',
                (table,column,description,role,sql_type,'',''))
    ended = datetime.now(timezone.utc).isoformat()
    db.execute('INSERT INTO clean_export_runs VALUES(?,?,?,?,?,?,?,?,?,?)',(run_id,VERSION,json.dumps([str(Path(a).resolve()) for a in archives]),sha(Path(metadata_path).read_bytes()),sha(Path(dictionary_path).read_bytes()),started,ended,count,changed,json.dumps(errors)))
    completion = set_casewide_export_status(db,seen,wanted,limit,errors,ended,identities)
    db.commit()
    total = db.execute('SELECT COUNT(*) FROM cases_clean').fetchone()[0]
    receipt = dict(version=VERSION,database=str(database.resolve()),visited_cases=count,cases_clean=total,changed_cases=changed,columns=len(columns),errors=errors,started_utc=started,ended_utc=ended,base_modified=False,workers=workers,
        archive_scan_seconds=round(scan_seconds,3),normalization_seconds_sum=round(compute_seconds,3),
        elapsed_seconds=round((datetime.fromisoformat(ended)-datetime.fromisoformat(started)).total_seconds(),3),
        casewide_export_status=completion['status'],completion=completion)
    if csv_dir:
        csv_dir = Path(csv_dir);csv_dir.mkdir(parents=True,exist_ok=True)
        for table in ['feature_dictionary','court_metadata']:
            cur = db.execute('SELECT * FROM '+table)
            with (csv_dir/(table+'.csv')).open('w',encoding='utf-8-sig',newline='') as f:
                writer = csv.writer(f);writer.writerow([d[0] for d in cur.description]);writer.writerows(cur)
    (database.parent/'clean_cases_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2),encoding='utf-8')
    db.close()
    return receipt


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--archive',type=Path,action='append',required=True)
    p.add_argument('--database',type=Path,required=True)
    p.add_argument('--metadata',type=Path,default=DEFAULT_METADATA)
    p.add_argument('--dictionary',type=Path,default=DEFAULT_DICTIONARY)
    p.add_argument('--case-list',type=Path)
    p.add_argument('--limit',type=int,default=0)
    p.add_argument('--csv-dir',type=Path)
    p.add_argument('--workers',type=int,default=1,help='Bounded independent CPU normalizers; SQLite uses one writer')
    args = p.parse_args()
    result = materialize(args.archive,args.database,args.metadata,args.dictionary,args.case_list,args.limit,args.csv_dir,args.workers)
    print(json.dumps(result,ensure_ascii=False))
    return int(result['casewide_export_status'] not in {'complete','selection_complete'})


if __name__ == '__main__':
    raise SystemExit(main())
