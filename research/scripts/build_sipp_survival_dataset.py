"""Export frozen SIPP SQLite observations with auditable judgment endpoints.

Every observed table row is retained in tables_long.csv. Two-cell labelled
fields additionally become dynamically named wide columns. Re-run during a
crawl: each export has its own directory and SQLite backups, never overwrites
an earlier research snapshot. Missing event dates are never automatically
classified as censoring.
"""
from __future__ import annotations

import argparse
from contextlib import nullcontext
import csv
import gzip
import hashlib
import json
import re
import sqlite3
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from bs4 import BeautifulSoup

from sipp_archive_utils import parse_date

ROOT = Path(__file__).resolve().parents[2]
PENDING = {'pendaftaran', 'pendaftaran perkara', 'penetapan', 'sidang pertama', 'persidangan',
           'mediasi', 'penetapan hari sidang pertama', 'penetapan majelis hakim'}
TERMINAL = re.compile(r'putusan|putus|dicabut|gugur|minutasi|akta cerai|eksekusi', re.I)
from sipp_survival_fields import POLICY, termination_evidence, reduced_fields_complete

BASE = {
    'collection_profile': 'full or versioned reduced collection policy; never a predictor.',
    'survival_fields_complete': 'Required survival-profile routes were collected; does not mean all visible tabs or all outcomes are resolved.',
    'terminal_event_type': 'Conservative normalized termination category; unresolved when dates/categories conflict.',
    'terminal_event_date': 'Supported terminal date; history-only dates never automatically qualify.',
    'terminal_event_date_basis': 'Explicit label or reported judgment date with its disposition; preserves interpretation.',
    'terminal_event_source': 'Observed page URL supporting the normalized terminal date.',
    'terminal_evidence_json': 'All explicit termination date evidence and candidate-only history rows.',
    'terminal_quality_flags': 'Conflicting, future or before-registration terminal evidence.',
    'endpoint_definition': 'Versioned definition for derived event/duration; raw termination evidence allows later reclassification.',
    'censor_basis': 'No verified cutoff unless explicitly established; unresolved is not censored.',
    'case_id': 'SHA-256 of canonical court name plus exact case number; filing unit identifier.',
    'case_number': 'Exact public source case number, not assumed globally unique.',
    'court_name': 'Canonical institution name in frozen national inventory.',
    'branch': 'umum, agama, militer, or tun; institutional jurisdiction.',
    'court_type': 'PN/PT, PA/PTA/MS/MS_ACEH, PTUN/PTTUN, DILMIL/DILMILTI/DILMILTAMA.',
    'court_level': 'first_instance, appellate, or other inventory value.',
    'court_key': 'Stable branch plus canonical institution name, from metadata crosswalk.',
    'court_location_label': 'Label derived from institution name; NOT verified seat city.',
    'seat_city': 'Evidence-backed physical seat city if available; empty means unknown.',
    'province': 'Evidence-backed geographic province, with provenance/caveat; empty means unknown.',
    'province_basis': 'Source or inference rule used for geographic province.',
    'province_code': 'Official BIG KDPPUM province code if assigned.',
    'province_as_of': 'Geographic source snapshot date; not historical registration-time province.',
    'province_at_case_registration': 'Historical registration-time province; unresolved remains empty.',
    'province_source_url': 'Primary-source URL supporting province assignment.',
    'province_caveat': 'Limitations of source geographic assignment.',
    'court_class': 'Official court class when source supplies it.',
    'parent_appellate_court': 'Official parent institution; not a province proxy.',
    'historical_source_parent_appellate_court': 'Older published parent label, kept separate from current parent.',
    'office_address': 'Published office address, which may be historical.',
    'latitude': 'Published office latitude; no geocoding assumptions.',
    'longitude': 'Published office longitude; no geocoding assumptions.',
    'court_registry_source_url': 'Primary institution registry source.',
    'court_metadata_json': 'Complete enriched institution record, source IDs, geographic claims and audit provenance.',
    'sipp_url': 'Selected public portal URL from frozen inventory.',
    'case_classification': 'Public listing classification if adapter identifies it.',
    'case_number_category': 'Second slash-delimited component; unharmonized source code.',
    'listing_status': 'Status at listing observation; NOT a filing-time predictor.',
    'listing_source_cells_json': 'All original public listing cell values.',
    'displayed_process_days_text': 'Source displayed days, not the calculated survival duration.',
    'registration_date': 'Listing registration calendar date.',
    'registration_year': 'Year of registration, available at filing.',
    'registration_month': 'Month number of registration, available at filing.',
    'registration_dates_detail_json': 'All explicit registration dates in detail-labelled fields.',
    'judgment_date': 'Unambiguous explicit Tanggal Putusan in judgment tab; calendar day.',
    'judgment_dates_candidates_json': 'All judgment date candidates, including conflicting/future values.',
    'minutasi_dates_json': 'Explicit Tanggal Minutasi observations; separate from judgment.',
    'finality_dates_json': 'Explicit labelled finality dates if present; not inferred from appeals.',
    'execution_dates_json': 'Explicit labelled execution dates if present; not inferred from completion.',
    'disposition_text': 'Exact observed Status Putusan values; not a harmonized merits classification.',
    'detail_complete': 'Downloader saved detail and all supported visible tabs for this observation.',
    'observed_tab_kinds_json': 'All downloaded fragment types.',
    'detail_observed_utc': 'Detail retrieval timestamp; does not establish source currentness.',
    'listing_observed_utc': 'Timestamp of source listing-page receipt that contained this case.',
    'portal_sync_text': 'Literal Pembaharuan Data value in that listing-page snapshot.',
    'portal_sync_date': 'Parsed portal synchronization calendar date; NOT case-specific follow-up proof.',
    'portal_sync_timezone_label': 'Source WIB/WITA/WIT label if explicitly present.',
    'portal_sync_object_path': 'Frozen raw listing response supporting portal sync stamp.',
    'pending_snapshot_censor_date_assumption': 'Sensitivity candidate: portal sync date for explicit pending complete detail; requires currentness/completeness assumption.',
    'pending_snapshot_duration_days_assumption': 'Sensitivity-only duration from registration to candidate portal sync date; not primary duration.',
    'observation_last_receipt_utc': 'Latest receipt timestamp among downloaded detail and tabs.',
    'observation_date_guard': 'UTC receipt plus 9h date, latest Indonesian local day; future-date guard only.',
    'source_last_update_date': 'Verified site currentness date, if established; unknown remains empty.',
    'history_last_dated_row_candidate': 'Latest nonfuture dated history row; can be scheduled rather than completed, NOT a verified censor cutoff.',
    'history_terminal_marker': 'History mentions a judgment/terminal stage; blocks pending classification.',
    'pending_status_observed': 'Listing explicitly identifies a pre-judgment stage.',
    'analysis_status': 'event, pending_censor_cutoff_unverified, or explicit unresolved/excluded reason.',
    'event_observed': '1=recorded judgment endpoint; 0=conservative right-censor; empty=unresolved.',
    'analysis_end_date': 'Observed judgment date; pending remains empty until a valid censor cutoff is established.',
    'censor_date': 'Verified event-free cutoff; not inferred from retrieval or scheduled history.',
    'duration_days': 'analysis_end_date minus registration_date; same-day events are zero days.',
    'date_precision': 'Calendar-day only; no event time inferred from hearing schedule.',
    'event_status_conflict': 'Recorded judgment exists while listing still shows a pre-judgment stage; requires review.',
    'court_listing_complete': 'This court run passed full public-listing checks, not national coverage.',
    'court_case_tabs_complete': 'All listed cases and supported tabs passed court-run checks.',
    'court_archive_status': 'Latest court downloader summary state at export snapshot.',
    'last_seen_run': 'Downloader run that last saw this listing.',
    'archive_directory': 'Raw local source archive location.',
    'case_detail_url': 'Public observed detail URL; source tokens can expire.',
    'attachments_count': 'Number of downloaded public attachment receipts for case.',
    'raw_detail_json': 'Complete structured detail, tab, and attachment receipts for audit.',
}


def json_text(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def read_json(path, default=None):
    return json.loads(path.read_text(encoding='utf-8-sig')) if path.exists() else default


def dates_in(text):
    found = set()
    for token in re.findall(r'\b\d{1,2}\s+[A-Za-z]+\.?\s+\d{4}\b', text or ''):
        if value := parse_date(token):
            found.add(value)
    for token in re.findall(r'\b\d{4}-\d{2}-\d{2}\b', text or ''):
        try:
            found.add(date.fromisoformat(token).isoformat())
        except ValueError:
            pass
    for day, month, year in re.findall(r'\b(\d{1,2})/(\d{1,2})/(\d{4})\b', text or ''):
        try:
            found.add(date(int(year), int(month), int(day)).isoformat())
        except ValueError:
            pass
    return sorted(found)


def table_sources(detail):
    if not detail:
        return
    yield 'detail', detail.get('detail_tables', []), detail.get('detail_receipt', {})
    for fragment in detail.get('fragments', []):
        yield fragment['kind'], fragment.get('tables', []), fragment.get('receipt', {})


def field_column(kind, label):
    slug = re.sub(r'[^a-z0-9]+', '_', label.lower()).strip('_')[:65] or 'field'
    token = hashlib.sha256((kind + '\0' + label).encode()).hexdigest()[:8]
    return f'field__{kind}__{slug}__{token}'


def observed_fields(detail):
    fields = {}
    for kind, tables, _ in table_sources(detail):
        for table in tables:
            for row in table:
                cells = row.get('cells', [])
                # Preserve even ambiguous two-cell rows as SOURCE fields, without
                # assuming that every first cell is a semantic variable label.
                if len(cells) == 2 and cells[0].strip():
                    label = cells[0].strip().rstrip(':').strip()
                    # Matrix data rows such as [1, person] or [appointment_date,
                    # judge] must not create a new wide column for every case.
                    # Their complete cells remain in tables_long.csv and raw HTML.
                    if (re.fullmatch(r'[\d\s.,/()\-]+', label) or dates_in(label)
                            or len(label) > 160 or label.casefold() in {'no', 'nama', 'kembali'}
                            or label.casefold().startswith('hak cipta')):
                        continue
                    key = (kind, label)
                    values = fields.setdefault(key, [])
                    if cells[1] not in values:
                        values.append(cells[1])
    return fields


def labelled_dates(fields, kinds, labels):
    return sorted({d for (kind, label), values in fields.items()
                   if kind in kinds and label.casefold() in labels
                   for value in values for d in dates_in(value)})


def history_evidence(detail, guard):
    actual, terminal = [], False
    for kind, tables, _ in table_sources(detail):
        if kind != 'show_riwayat_perkara':
            continue
        for table in tables:
            for row in table:
                cells = row.get('cells', [])
                if len(cells) < 4 or not re.fullmatch(r'\d+', cells[0].strip()):
                    continue
                ds = dates_in(cells[1])
                if len(ds) != 1 or ds[0] > guard:
                    continue
                text = ' '.join(cells[2:])
                # Even case-history rows can be scheduled; these are candidates only.
                actual.append(ds[0])
                terminal |= bool(TERMINAL.search(text))
    return max(actual, default=''), terminal


def classify_endpoint(registration, registration_detail, judgment, detail, fields,
                      listing_status, guard, history_date, history_terminal):
    if not registration:
        return 'missing_registration', None, ''
    if registration_detail and (len(registration_detail) != 1 or registration_detail[0] != registration):
        return 'registration_date_conflict', None, ''
    if not detail:
        return 'details_not_downloaded', None, ''
    if registration > guard:
        return 'future_registration', None, ''
    if len(judgment) > 1:
        return 'conflicting_judgment_dates', None, ''
    if judgment:
        endpoint = judgment[0]
        if endpoint > guard:
            return 'future_judgment_date', None, ''
        if endpoint < registration:
            return 'judgment_before_registration', None, ''
        return 'event', 1, endpoint
    # Zero event requires affirmative pending evidence, not merely blank date.
    status = (listing_status or '').strip().casefold()
    disposition = ' '.join(v for (k, label), values in fields.items()
                           if k == 'show_putusan' and label.casefold() == 'status putusan'
                           for v in values)
    placeholder = re.sub(r'\s+', ' ', disposition.strip().casefold())
    placeholder = placeholder.strip('-')
    if TERMINAL.search(status) or history_terminal:
        return 'terminal_evidence_without_judgment_date', None, ''
    if placeholder and placeholder not in {'belum putus', 'belum diputus', 'belum ada', 'tidak ada data', 'data tidak ditemukan'}:
        return 'disposition_without_judgment_date_unresolved', None, ''
    if status not in PENDING:
        return 'missing_judgment_pending_unverified', None, ''
    # Pending cases can legitimately omit the judgment tab. No case-specific
    # event-free-through timestamp has been verified in these adapters; history
    # includes scheduled future and past hearings and cannot supply one safely.
    return 'pending_censor_cutoff_unverified', None, ''


def case_row(listing, detail, complete, seen_run, court, meta, summary, directory, listing_evidence=None, include_raw=True):
    listing_evidence = listing_evidence or {}
    fields = observed_fields(detail)
    receipts = [receipt.get('retrieved_utc', '') for _, _, receipt in table_sources(detail)]
    last_receipt = max(receipts, default='')
    guard = (datetime.fromisoformat(last_receipt) + timedelta(hours=9)).date().isoformat() if last_receipt else ''
    reg = listing.get('register_date') or ''
    reg_detail = labelled_dates(fields, {'detail'}, {'tanggal pendaftaran', 'tanggal register', 'tanggal registrasi'})
    judgments = labelled_dates(fields, {'show_putusan'}, {'tanggal putusan'})
    minutasi = labelled_dates(fields, {'show_putusan'}, {'tanggal minutasi'})
    finality = labelled_dates(fields, {k for k, _ in fields},
                              {'tanggal bht', 'tanggal inkracht', 'tanggal berkekuatan hukum tetap'})
    execution = labelled_dates(fields, {k for k, _ in fields},
                               {'tanggal eksekusi', 'tanggal pelaksanaan eksekusi'})
    history_date, terminal = history_evidence(detail, guard)
    survival_complete = bool(detail and detail.get('collection_profile') == POLICY and detail.get('survival_fields_complete'))
    status, event, end = classify_endpoint(reg, reg_detail, judgments, detail if complete or reduced_fields_complete(detail) else None,
                                           fields, listing.get('listing_status'), guard, history_date, terminal)
    proxy_date = listing_evidence.get('portal_sync_date', '')
    proxy = proxy_date if status == 'pending_censor_cutoff_unverified' and proxy_date and reg <= proxy_date <= guard else ''
    disposition = list(dict.fromkeys(v for (k, label), values in fields.items()
                                    if k == 'show_putusan' and label.casefold() == 'status putusan'
                                    for v in values if v.strip()))
    row = {
        'case_id': listing['case_id'], 'case_number': listing['case_number'],
        'court_name': court['court_name'], 'branch': court.get('branch', ''),
        'court_type': court.get('court_type', ''), 'court_level': meta.get('court_level') or court.get('level', ''),
        'court_key': meta.get('court_key') or court.get('branch', '') + '|' + court['court_name'],
        'court_location_label': court.get('court_location_name', ''),
        'seat_city': meta.get('seat_city', ''), 'province': meta.get('province', ''),
        'province_basis': meta.get('province_basis', ''), 'province_source_url': meta.get('province_source_url', ''),
        'province_code': meta.get('province_code', ''), 'province_as_of': meta.get('province_as_of', ''),
        'province_at_case_registration': meta.get('province_at_case_registration', ''),
        'province_caveat': meta.get('province_caveat', ''),
        'court_class': meta.get('court_class', ''),
        'parent_appellate_court': meta.get('parent_appellate_court', ''),
        'historical_source_parent_appellate_court': meta.get('historical_source_parent_appellate_court', '') or court.get('parent_appellate_court_source_name', ''),
        'office_address': meta.get('office_address', '') or court.get('office_address_source_text', ''),
        'latitude': meta.get('latitude') if meta.get('latitude') is not None else court.get('latitude', ''),
        'longitude': meta.get('longitude') if meta.get('longitude') is not None else court.get('longitude', ''),
        'court_registry_source_url': court.get('court_registry_source_url', ''),
        'court_metadata_json': json_text(meta) if include_raw else '',
        'sipp_url': court.get('preferred_sipp_url', ''),
        'case_classification': listing.get('classification') or '',
        'case_number_category': listing['case_number'].split('/')[1] if '/' in listing['case_number'] else '',
        'listing_status': listing.get('listing_status') or '',
        'listing_source_cells_json': json_text(listing.get('source_cells', [])),
        'displayed_process_days_text': listing.get('displayed_process_days_text') or '',
        'registration_date': reg, 'registration_dates_detail_json': json_text(reg_detail),
        'registration_year': int(reg[:4]) if reg else '', 'registration_month': int(reg[5:7]) if reg else '',
        'judgment_date': judgments[0] if len(judgments) == 1 else '',
        'judgment_dates_candidates_json': json_text(judgments),
        'minutasi_dates_json': json_text(minutasi), 'finality_dates_json': json_text(finality),
        'execution_dates_json': json_text(execution), 'disposition_text': json_text(disposition),
        'detail_complete': int(complete), 'observed_tab_kinds_json': json_text([f['kind'] for f in (detail or {}).get('fragments', [])]),
        'detail_observed_utc': (detail or {}).get('retrieved_utc', ''),
        'listing_observed_utc': listing_evidence.get('retrieved_utc', ''),
        'portal_sync_text': listing_evidence.get('portal_sync_text', ''),
        'portal_sync_date': proxy_date,
        'portal_sync_timezone_label': listing_evidence.get('portal_sync_timezone_label', ''),
        'portal_sync_object_path': listing_evidence.get('portal_sync_object_path', ''),
        'pending_snapshot_censor_date_assumption': proxy,
        'pending_snapshot_duration_days_assumption': (date.fromisoformat(proxy)-date.fromisoformat(reg)).days if proxy else '',
        'observation_last_receipt_utc': last_receipt, 'observation_date_guard': guard,
        'source_last_update_date': '', 'history_last_dated_row_candidate': history_date,
        'history_terminal_marker': int(terminal),
        'pending_status_observed': int((listing.get('listing_status') or '').strip().casefold() in PENDING),
        'analysis_status': status, 'event_observed': event if event is not None else '',
        'analysis_end_date': end, 'censor_date': end if event == 0 else '',
        'duration_days': (date.fromisoformat(end) - date.fromisoformat(reg)).days if end else '',
        'date_precision': 'day', 'court_listing_complete': int(summary.get('listing_complete', False) and
            summary.get('end_total') is not None and summary.get('end_total') == summary.get('start_total')),
        'event_status_conflict': int(event == 1 and (listing.get('listing_status') or '').strip().casefold() in PENDING),
        'court_case_tabs_complete': int(summary.get('case_tabs_complete', False) and summary.get('listing_complete', False) and
            summary.get('end_total') is not None and summary.get('end_total') == summary.get('start_total')),
        'court_archive_status': summary.get('status', 'running'), 'last_seen_run': seen_run,
        'archive_directory': str(directory), 'case_detail_url': listing.get('detail_url', ''),
        'attachments_count': len((detail or {}).get('attachments', [])), 'raw_detail_json': json_text(detail) if include_raw else '',
        'collection_profile': (detail or {}).get('collection_profile', 'full'),
        'survival_fields_complete': int(survival_complete),
        'endpoint_definition': 'recorded_putusan_v1',
        'censor_basis': 'unverified_no_automatic_censoring',
    }
    row.update(termination_evidence(detail, reg, guard))
    if include_raw:
        for (kind, label), values in fields.items():
            row[field_column(kind, label)] = json_text(values)
    return row, fields


def listing_metadata(snapshot):
    """Match case to its actual frozen listing page, not another court snapshot."""
    result, cache = {}, {}
    directory = Path(snapshot['archive_directory'])
    with sqlite3.connect(snapshot['sqlite_snapshot']) as db:
        pages = db.execute('SELECT run_id,receipt_json,case_ids_json FROM pages ORDER BY run_id,page')
        for run, receipt_text, ids in pages:
            receipt = json.loads(receipt_text)
            body_path = directory / receipt.get('body_gzip', '')
            cache_key = receipt.get('decoded_body_sha256', '')
            if cache_key not in cache:
                value, stamp_date, tz = '', '', ''
                if body_path.is_file():
                    body = gzip.decompress(body_path.read_bytes())
                    assert hashlib.sha256(body).hexdigest() == cache_key, 'listing object hash mismatch'
                    # Avoid repeatedly parsing entire large case tables. The
                    # sync stamp is in a small header region around this label.
                    at = body.find(b'Pembaharuan Data')
                    if at >= 0:
                        text = BeautifulSoup(body[max(0, at-100):at+1200], 'html.parser').get_text(' ', strip=True)
                        match = re.search(r'Pembaharuan Data\s*:\s*(.{0,100}?)\s*,?\s*Total\s*:', text)
                        value = match[1].strip() if match else ''
                        stamp_date = parse_date(value) or ''
                        tz_match = re.search(r'\b(WIB|WITA|WIT)\b', value)
                        tz = tz_match[1] if tz_match else ''
                cache[cache_key] = {'retrieved_utc': receipt.get('retrieved_utc', ''), 'portal_sync_text': value,
                                    'portal_sync_date': stamp_date, 'portal_sync_timezone_label': tz,
                                    'portal_sync_object_path': str(body_path.resolve())}
            for case_id in json.loads(ids):
                result[(case_id, run)] = cache[cache_key]
    return result


def iter_records(snapshots):
    for snapshot in snapshots:
        with sqlite3.connect(snapshot['sqlite_snapshot']) as db:
            for listing, detail, complete, run in db.execute(
                    'SELECT listing_json,detail_json,detail_complete,seen_run FROM cases ORDER BY case_id'):
                yield snapshot, json.loads(listing), json.loads(detail) if detail else None, bool(complete), run


COMPACT_COLUMNS = '''case_id case_number court_key court_name branch court_type court_level court_class
province province_code province_basis province_as_of case_classification case_number_category
registration_date registration_year registration_month judgment_date disposition_text listing_status
terminal_event_type terminal_event_date terminal_event_date_basis terminal_event_source terminal_quality_flags
event_observed analysis_end_date duration_days endpoint_definition analysis_status censor_date censor_basis
collection_profile survival_fields_complete detail_complete detail_observed_utc listing_observed_utc
portal_sync_date history_terminal_marker pending_status_observed event_status_conflict court_listing_complete
court_archive_status last_seen_run archive_directory case_detail_url'''.split()
PREDICTOR_CANDIDATES = '''court_key branch court_type court_level case_classification case_number_category
registration_year registration_month'''.split()


def observation_rank(detail, complete, run, snapshot):
    ready = complete or reduced_fields_complete(detail)
    return (int(ready), (detail or {}).get('retrieved_utc', ''), run, snapshot['sqlite_snapshot'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, default=ROOT / 'data/exports/current')
    parser.add_argument('--metadata', type=Path, default=ROOT / 'research/reference/court_metadata_enriched.json')
    parser.add_argument('--compact', action='store_true', help='Export survival columns and outcome evidence, omitting dynamic fields and table CSVs')
    args = parser.parse_args()
    snapshot_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    output = args.output / snapshot_id
    (output / 'sqlite_snapshots').mkdir(parents=True)
    metadata_raw = read_json(args.metadata, [])
    if isinstance(metadata_raw, dict):
        metadata_raw = metadata_raw.get('courts', metadata_raw.get('rows', []))
    metadata = {r['court_name']: r for r in metadata_raw}
    snapshots = []
    manifests = []
    for archive in args.archive:
        if (archive / 'writer.lock').exists():
            raise RuntimeError('Stop the collector and resolve its writer lock before exporting.')
        manifest = read_json(archive / 'coverage_manifest.json', {})
        manifests.append(manifest)
        inventory_path = Path(manifest.get('inventory_snapshot', ROOT / 'data/raw/current/full_inventory.json'))
        if manifest.get('format') == 'sipp-go-v1':
            inventory_path = archive / ('inventory_' + manifest['inventory_sha256'][:16] + '.json')
        inventory = {r['court_name']: r for r in read_json(inventory_path, [])}
        for db_path in sorted((archive / 'courts').glob('*/cases.sqlite')):
            summary = read_json(db_path.parent / 'latest_summary.json', {})
            name = summary.get('court_name')
            if not name or name not in inventory:
                continue
            target = output / 'sqlite_snapshots' / (hashlib.sha256(str(db_path.resolve()).encode()).hexdigest()[:16] + '.sqlite')
            with sqlite3.connect(db_path.resolve().as_uri() + '?mode=ro', uri=True, timeout=30) as source:
                with sqlite3.connect(target) as dest:
                    source.backup(dest, pages=200, sleep=0.05)
            snapshots.append({'source_sqlite': str(db_path.resolve()), 'sqlite_snapshot': str(target.resolve()),
                              'snapshot_utc': datetime.now(timezone.utc).isoformat(),
                              'sqlite_sha256': hashlib.sha256(target.read_bytes()).hexdigest(),
                              'court': inventory[name], 'summary': summary, 'archive_directory': str(db_path.parent.resolve())})
    dynamic, choice = {}, {}
    for snapshot, listing, detail, complete, run in iter_records(snapshots):
        rank = observation_rank(detail, complete, run, snapshot)
        if rank > choice.get(listing['case_id'], (-1, '', '', '')):
            choice[listing['case_id']] = rank
        for kind, label in (observed_fields(detail) if not args.compact else {}):
            dynamic[field_column(kind, label)] = {'source_kind': kind, 'source_label': label,
                'description': 'JSON array of distinct observed labelled two-cell source values; repeated matrix rows stay in tables_long.csv. Verify field semantics before modeling.'}
    columns = COMPACT_COLUMNS if args.compact else list(BASE) + sorted(dynamic)
    listing_sources = {s['sqlite_snapshot']: listing_metadata(s) for s in snapshots}
    counts, branch_counts, field_counts, proxy_counts, seen, duplicate_count = Counter(), Counter(), Counter(), Counter(), set(), 0
    court_counts = {}
    with (output / ('cases_survival.csv' if args.compact else 'cases_wide.csv')).open('w', encoding='utf-8-sig', newline='') as wide, \
         ((output / 'tables_long.csv').open('w', encoding='utf-8-sig', newline='') if not args.compact else nullcontext(None)) as tables, \
         ((output / 'fields_long.csv').open('w', encoding='utf-8-sig', newline='') if not args.compact else nullcontext(None)) as fields_stream, \
         (output / 'outcome_evidence.jsonl').open('w', encoding='utf-8') as evidence_stream:
        writer = csv.DictWriter(wide, columns, extrasaction='ignore')
        writer.writeheader()
        tw = csv.DictWriter(tables, ['case_id', 'court_name', 'source_kind', 'table_index', 'row_index',
                                    'cells_json', 'parsed_dates_json', 'receipt_utc', 'body_gzip']) if tables else None
        if tables: tw.writeheader()
        fw = csv.DictWriter(fields_stream, ['case_id', 'source_kind', 'source_label', 'wide_column', 'values_json']) if fields_stream else None
        if fields_stream: fw.writeheader()
        for snapshot, listing, detail, complete, run in iter_records(snapshots):
            rank = observation_rank(detail, complete, run, snapshot)
            if rank != choice[listing['case_id']] or listing['case_id'] in seen:
                duplicate_count += 1
                continue
            seen.add(listing['case_id'])
            court = snapshot['court']
            row, observed = case_row(listing, detail, complete, run, court,
                                     metadata.get(court['court_name'], {}), snapshot['summary'],
                                     Path(snapshot['archive_directory']), listing_sources[snapshot['sqlite_snapshot']].get((listing['case_id'], run)), include_raw=not args.compact)
            writer.writerow(row)
            evidence_stream.write(json_text({'case_id': listing['case_id'], 'terminal_evidence': json.loads(row['terminal_evidence_json']),
                'judgment_dates_candidates': json.loads(row['judgment_dates_candidates_json']),
                'registration_dates_detail': json.loads(row['registration_dates_detail_json']),
                'archive_directory': snapshot['archive_directory']}) + '\n')
            counts[row['analysis_status']] += 1
            branch_counts[court['branch']] += 1
            cc = court_counts.setdefault(court['court_name'], Counter())
            cc[row['analysis_status']] += 1
            if row['pending_snapshot_censor_date_assumption']:
                proxy_counts[court['court_name']] += 1
            for key, value in row.items():
                if value not in (None, '', '[]', 'null'):
                    field_counts[key] += 1
            for (kind, label), values in (observed.items() if fields_stream else []):
                fw.writerow({'case_id': listing['case_id'], 'source_kind': kind, 'source_label': label,
                             'wide_column': field_column(kind, label), 'values_json': json_text(values)})
            for kind, source_tables, receipt in (table_sources(detail) if tables else []):
                for ti, table in enumerate(source_tables):
                    for ri, table_row in enumerate(table):
                        tw.writerow({'case_id': listing['case_id'], 'court_name': court['court_name'],
                                     'source_kind': kind, 'table_index': ti, 'row_index': ri,
                                     'cells_json': json_text(table_row['cells']),
                                     'parsed_dates_json': json_text(table_row.get('dates', [])),
                                     'receipt_utc': receipt.get('retrieved_utc', ''), 'body_gzip': receipt.get('body_gzip', '')})
    events = counts['event']
    censored = 0
    report = {'snapshot_id': snapshot_id, 'created_utc': datetime.now(timezone.utc).isoformat(),
              'rows': len(seen), 'court_count': len(court_counts), 'branch_rows': dict(branch_counts),
              'observed_judgment_events': events, 'verified_right_censored': censored,
              'pending_candidates_censor_cutoff_unverified': counts['pending_censor_cutoff_unverified'],
              'provisional_censored_under_portal_snapshot_assumption': sum(proxy_counts.values()),
              'provisional_censored_by_court': dict(proxy_counts),
              'provisional_censor_assumption': 'Explicit pending complete case snapshot + contemporaneous portal sync is assumed current and complete through sync date; NOT a proven case-specific cutoff.',
              'unresolved_excluded': len(seen) - events - censored,
              'censored_fraction_among_classifiable': censored / (events + censored) if events + censored else None,
              'analysis_status_counts': dict(counts), 'by_court': court_counts,
              'wide_column_count': len(columns), 'dynamic_source_column_count': len(dynamic),
              'nonempty_field_counts': dict(field_counts), 'duplicate_archive_cases_skipped': duplicate_count,
              'scope': 'Observed downloaded rows; NOT a completed national cohort',
              'endpoint': 'Explicit recorded court judgment/putusan; withdrawals and other dispositions retained as observed',
              'censor_rule': 'Requires a verified event-free-through cutoff. None established by current adapters; pending candidates remain unresolved. Neither scheduled history dates nor retrieval date supplies proof.',
              'source_last_update_verified': False, 'time_precision': 'day', 'national_coverage_certified': False,
              'complete_for_population_survival_estimation': False,
              'archive_manifests': manifests, 'sqlite_snapshots': snapshots,
              'metadata_source': str(args.metadata.resolve()), 'metadata_available': bool(metadata),
              'metadata_sha256': hashlib.sha256(args.metadata.read_bytes()).hexdigest() if args.metadata.exists() else None,
              'script_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    (output / 'quality_report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    dictionary = {key: {'description': BASE[key], 'role': 'candidate_filing_time_predictor' if key in PREDICTOR_CANDIDATES else 'outcome_or_audit_do_not_use_as_filing_time_predictor'} for key in columns if key in BASE}
    dictionary.update(dynamic)
    (output / 'predictor_candidates.json').write_text(json.dumps({'columns': PREDICTOR_CANDIDATES,
        'rule': 'Use only characteristics established at filing. All other exported columns are identifiers, outcomes or audit evidence, not baseline predictor inputs.',
        'endpoint_definition': 'recorded_putusan_v1: explicit Tanggal Putusan, including reported dispositions; retain terminal categories for alternate endpoint/competing-outcome analyses.',
        'censoring': 'No automatic censoring from missing judgment, scraping time or portal sync.'}, indent=2), encoding='utf-8')
    (output / 'data_dictionary.json').write_text(json.dumps(dictionary, ensure_ascii=False, indent=2), encoding='utf-8')
    with (output / 'data_dictionary.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        dw = csv.DictWriter(stream, ['column', 'description', 'source_kind', 'source_label', 'nonempty_rows'])
        dw.writeheader()
        for key, item in dictionary.items():
            dw.writerow({'column': key, 'description': item['description'],
                         'source_kind': item.get('source_kind', ''), 'source_label': item.get('source_label', ''),
                         'nonempty_rows': field_counts[key]})
    args.output.mkdir(exist_ok=True)
    (args.output / 'latest_export.json').write_text(json.dumps({'snapshot_id': snapshot_id, 'directory': str(output.resolve()),
        'rows': len(seen), 'events': events, 'censored': censored, 'unresolved': len(seen)-events-censored}, indent=2), encoding='utf-8')
    print(json.dumps({'directory': str(output.resolve()), 'rows': len(seen), 'events': events,
                      'censored': censored, 'unresolved': len(seen)-events-censored, 'columns': len(columns)}))


if __name__ == '__main__':
    main()
