"""Outcome evidence and deterministic reduced-tab policy; never imputes censoring."""
import re
from datetime import date
from sipp_archive_utils import parse_date

POLICY = 'survival-v1'
PROCESS_POLICY = 'process-v1'
CORE = {'show_putusan', 'show_riwayat_perkara'}
PROCESS_CORE = CORE | {'show_jadwal_sidang', 'show_penetapan', 'show_biaya_perkara'}
FALLBACK = {'show_penetapan', 'show_mediasi', 'show_diversi', 'show_dismissal'}
TERMINAL = re.compile(r'putusan|putus|dicabut|pencabutan|gugur|minutasi|perdamaian|damai|dismissal|diversi berhasil|akta cerai|eksekusi', re.I)
EMPTY = {'', '-', 'belum putus', 'belum diputus', 'belum ada', 'tidak ada data', 'data tidak ditemukan'}


def source_rows(detail):
    yield 'detail', detail.get('detail_tables', []), detail.get('detail_receipt', {})
    for f in detail.get('fragments', []):
        yield f['kind'], f.get('tables', []), f.get('receipt', {})


def fallback_reason(listing, detail):
    dates, disposition = set(), ''
    hint = bool(TERMINAL.search(listing.get('listing_status', '')))
    guard = detail.get('retrieved_utc', '')[:10]
    for kind, tables, _ in source_rows(detail):
        if kind not in CORE:
            continue
        for table in tables:
            for row in table:
                cells = row.get('cells', [])
                if len(cells) < 2:
                    continue
                label = cells[0].lower().rstrip(':').strip()
                if kind == 'show_putusan':
                    if label == 'tanggal putusan':
                        d = parse_date(cells[-1]) or ''
                        if d and listing['register_date'] <= d <= guard:
                            dates.add(d)
                    if label == 'status putusan':
                        value = cells[-1].strip().lower()
                        if value not in EMPTY:
                            disposition = value
                if kind == 'show_riwayat_perkara' and len(cells) >= 4 and re.fullmatch(r'\d+', cells[0].strip()):
                    d = parse_date(cells[1]) or ''
                    if d and d <= guard and TERMINAL.search(' '.join(cells[2:])):
                        hint = True
    if len(dates) == 1 and disposition:
        return ''
    return 'terminal_date_or_disposition_unresolved' if hint or disposition or dates else ''


def validate_survival_scope(listing, detail, available):
    policy = detail.get('collection_profile')
    assert policy in {POLICY, PROCESS_POLICY}, 'unknown reduced policy'
    core = PROCESS_CORE if policy == PROCESS_POLICY else CORE
    assert any(f['kind'] == 'show_riwayat_perkara' for f in available), 'history route not observed'
    reason = fallback_reason(listing, detail)
    expected = {(f['kind'], f['url']) for f in available if f['kind'] in core or reason and f['kind'] in FALLBACK}
    actual = {(f['kind'], f['url']) for f in detail['fragments']}
    assert actual == expected, 'survival scope missing required or contains unexpected fragments'
    assert set(detail.get('required_fragment_urls', [])) == {url for _, url in expected}, 'required route receipt mismatch'
    assert detail.get('termination_fallback_reason', '') == reason, 'fallback policy mismatch'
    assert not detail.get('attachments'), 'survival profile unexpectedly downloaded attachments'


def reduced_fields_complete(detail):
    return bool(detail and ((detail.get('collection_profile') == POLICY and detail.get('survival_fields_complete'))
                            or (detail.get('collection_profile') == PROCESS_POLICY and detail.get('process_fields_complete'))))


def source_dates(text):
    result = set()
    for token in re.findall(r'\b\d{1,2}\s+[A-Za-z]+\.?\s+\d{4}\b', text):
        d = parse_date(token)
        if d:
            result.add(d)
    for token in re.findall(r'\b\d{4}-\d{2}-\d{2}\b', text):
        try:
            result.add(date.fromisoformat(token).isoformat())
        except ValueError:
            pass
    for day, month, year in re.findall(r'\b(\d{1,2})/(\d{1,2})/(\d{4})\b', text):
        try:
            result.add(date(int(year), int(month), int(day)).isoformat())
        except ValueError:
            pass
    return sorted(result)


def disposition_category(text):
    text = text.lower().strip()
    if text in EMPTY or re.search(r'\b(belum|rencana|akan|jadwal)\b', text):
        return ''
    if re.search(r'dicabut|pencabutan', text):
        return 'withdrawal'
    if re.search(r'gugur|dismissal|tidak dapat diterima', text):
        return 'dismissal'
    if re.search(r'perdamaian|damai', text):
        return 'settlement'
    return ''


def termination_evidence(detail, registration, guard):
    """Accept explicitly labelled termination dates; history stays candidate-only.

    Tanggal Putusan with its disposition is retained as a reported decision date,
    not silently relabelled as a separately established date of withdrawal.
    """
    if not detail:
        return {'terminal_event_type': 'unresolved', 'terminal_event_date': '',
                'terminal_event_date_basis': '', 'terminal_event_source': '',
                'terminal_evidence_json': '[]', 'terminal_quality_flags': '[]'}
    import json
    evidence, flags, accepted = [], set(), []
    explicit_labels = {'tanggal pencabutan': 'withdrawal', 'tanggal dicabut': 'withdrawal',
                       'tanggal gugur': 'dismissal', 'tanggal dismissal': 'dismissal',
                       'tanggal akta perdamaian': 'settlement'}
    for kind, tables, receipt in source_rows(detail):
        labelled = [(r['cells'][0].lower().rstrip(':').strip(), r['cells'][-1])
                    for t in tables for r in t if len(r.get('cells', [])) == 2]
        dispositions = [v for label, v in labelled if label == 'status putusan' and v.strip().lower() not in EMPTY]
        cats = {disposition_category(v) for v in dispositions} - {''}
        if len(cats) > 1:
            flags.add('conflicting_disposition_categories')
        for label, value in labelled:
            is_judgment = kind == 'show_putusan' and label == 'tanggal putusan'
            if not is_judgment and label not in explicit_labels:
                continue
            category = (next(iter(cats)) if len(cats) == 1 else 'judgment') if is_judgment else explicit_labels[label]
            ds = source_dates(value)
            basis = 'reported_judgment_date_with_disposition' if is_judgment and cats else 'explicit_' + label.replace(' ', '_')
            for d in ds:
                valid = bool(registration and registration <= d <= guard)
                item = {'kind': category, 'date': d, 'basis': basis, 'source_kind': kind,
                        'source_label': label, 'raw_value': value, 'disposition_raw': dispositions,
                        'body_gzip': receipt.get('body_gzip', ''), 'source_url': receipt.get('url', ''),
                        'candidate_only': not valid}
                evidence.append(item)
                if valid:
                    accepted.append(item)
                else:
                    flags.add('terminal_date_outside_observation')
        if kind == 'show_riwayat_perkara':
            for table in tables:
                for row in table:
                    cells = row.get('cells', [])
                    if len(cells) >= 4 and re.fullmatch(r'\d+', cells[0].strip()) and TERMINAL.search(' '.join(cells[2:])):
                        evidence.append({'source_kind': kind, 'raw_cells': cells, 'dates': source_dates(cells[1]),
                                         'body_gzip': receipt.get('body_gzip', ''), 'candidate_only': True,
                                         'basis': 'history_may_describe_scheduled_activity'})
    unique = {(x['kind'], x['date']) for x in accepted}
    if len(unique) > 1:
        flags.add('conflicting_terminal_types_or_dates')
    usable = len(unique) == 1 and 'conflicting_disposition_categories' not in flags
    chosen = accepted[0] if usable else {}
    return {'terminal_event_type': chosen.get('kind', 'unresolved'), 'terminal_event_date': chosen.get('date', ''),
            'terminal_event_date_basis': chosen.get('basis', ''), 'terminal_event_source': chosen.get('source_url', ''),
            'terminal_evidence_json': json.dumps(evidence, ensure_ascii=False, separators=(',', ':')),
            'terminal_quality_flags': json.dumps(sorted(flags))}
