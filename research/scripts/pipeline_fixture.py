"""Create synthetic, fully archived SIPP data for offline installation smoke tests.

Every URL uses the reserved .invalid domain. The generator refuses an existing
destination and never reads or changes a real collection.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path


KINDS = ('show_putusan', 'show_riwayat_perkara', 'show_jadwal_sidang',
         'show_penetapan', 'show_biaya_perkara')
STAMP = '2026-10-14T01:00:00Z'
ORIGIN = 'https://sipp.fixture.invalid/'
COURT = 'PENGADILAN NEGERI FIXTURE'


def digest(value):
    if isinstance(value, str):
        value = value.encode('utf-8')
    return hashlib.sha256(value).hexdigest()


def json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + '\n').encode('utf-8')


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('xb') as handle:
        handle.write(json_bytes(value))


def create_fixture(directory, cases=3):
    """Return paths for a fresh B archive and its synthetic released ownership plan."""
    directory = Path(directory)
    if not directory.is_absolute():
        raise ValueError('Fixture directory must be absolute')
    if not 1 <= cases <= 20:
        raise ValueError('Synthetic case count must be between 1 and 20')
    directory.mkdir(parents=True, exist_ok=False)
    base = directory / 'payload_B' / 'archive'
    plan_dir = directory / 'payload_B' / 'plan'
    court_key = 'pengadilan_negeri_fixture_' + digest(COURT)[:10]
    court_root = base / 'courts' / court_key
    (court_root / 'cases').mkdir(parents=True)
    (court_root / 'objects').mkdir()
    receipts = []

    def receipt(body, route, case_id=None):
        raw = body.encode('utf-8')
        sha = digest(raw)
        object_path = court_root / 'objects' / (sha + '.gz')
        if not object_path.exists():
            with object_path.open('xb') as handle:
                handle.write(gzip.compress(raw, mtime=0))
        value = dict(url=ORIGIN + route, method='GET', status=200,
                     content_type='text/html; charset=utf-8', retrieved_utc=STAMP,
                     started_utc=STAMP, decoded_bytes=len(raw), decoded_body_sha256=sha,
                     body_gzip='objects/' + sha + '.gz', robots_unavailable_policy='strict')
        if case_id:
            value['case_id'] = case_id
        receipts.append(value)
        return value

    rows = []
    for number in range(1, cases + 1):
        case_number = f'{number}/Pdt.G/2026/PN Fixture'
        case_id = digest(COURT + '\0' + case_number)
        cells = [str(number), case_number, '1 Januari 2026', 'Synthetic fixture',
                 'Synthetic fixture', 'Persidangan', '0', 'Detail']
        row = dict(case_id=case_id, case_number=case_number, court_key=COURT,
                   register_date='2026-01-01', classification='Synthetic fixture',
                   listing_status='Persidangan', source_cells=cells,
                   displayed_process_days_text='0', source_page=1,
                   detail_url=ORIGIN + 'show_detil/' + str(number))
        rows.append(row)
        detail_rows = [{'cells': ['Nomor Perkara', case_number], 'dates': []},
                       {'cells': ['Tanggal Register', '1 Januari 2026'], 'dates': ['2026-01-01']}]
        main = '<table>' + ''.join('<tr><td>' + r['cells'][0] + '</td><td>' + r['cells'][1] + '</td></tr>' for r in detail_rows) + '</table>'
        main += '<a href="#tabs1">Data Umum</a>'
        fragments = []
        for index, kind in enumerate(KINDS, 2):
            url = ORIGIN + kind + '/' + str(number)
            main += f'<a href="#tabs{index}">{kind}</a><script>$("#tabs{index}").load("{url}");</script>'
            fragments.append(dict(kind=kind, url=url, tab_id=f'#tabs{index}', tables=[],
                                  content_state='observed_empty',
                                  receipt=receipt('<div>DATA TIDAK DITEMUKAN</div>', kind + '/' + str(number), case_id)))
        detail = dict(case_id=case_id, case_number=case_number, retrieved_utc=STAMP,
                      collection_profile='survival-v1', survival_fields_complete=True,
                      process_fields_complete=True, detail_tables=[detail_rows],
                      detail_receipt=receipt(main, 'show_detil/' + str(number), case_id),
                      fragments=fragments, attachments=[], observed_visible_tab_count=6,
                      attachments_scope='not_requested', public_observation_atomic=False,
                      required_fragment_urls=[f['url'] for f in fragments])
        write_json(court_root / 'cases' / (case_id + '.json'),
                   dict(listing=row, detail=detail, detail_complete=True,
                        scope_complete=True, last_seen_run='synthetic_fixture_run'))

    listing_html = '<h1>' + COURT + '</h1><table>'
    for row in rows:
        listing_html += '<tr>' + ''.join('<td>' + c + '</td>' for c in row['source_cells'][:-1])
        listing_html += '<td><a href="' + row['detail_url'] + '">Detail</a></td></tr>'
    listing_html += '</table>'
    listing_receipt = receipt(listing_html, 'list_perkara/page/1')
    with (court_root / 'listing_pages.jsonl').open('x', encoding='utf-8') as handle:
        handle.write(json.dumps(dict(page=1, run_id='synthetic_fixture_run', rows=rows, receipt=listing_receipt)) + '\n')
    with (court_root / 'requests.jsonl').open('x', encoding='utf-8') as handle:
        handle.writelines(json.dumps(r) + '\n' for r in receipts)
    write_json(court_root / 'latest_summary.json', dict(
        court_name=COURT, endpoint=ORIGIN, court_type='PN', branch='umum',
        registration_from='2026-01-01', registration_to='2026-10-07',
        collection_profile='survival', requested_scope_complete=True,
        listing_complete=True, case_tabs_complete=True, expected_listings=cases,
        unique_listings=cases, complete_case_details=cases, failed_case_details=0,
        synthetic_fixture=True))
    inventory = [dict(court_name=COURT, branch='umum', court_type='PN', level='first_instance',
                      preferred_sipp_url=ORIGIN, live_status='synthetic_fixture')]
    inventory_bytes = json_bytes(inventory)
    inventory_hash = digest(inventory_bytes)
    write_json(base / 'full_inventory.json', inventory)
    write_json(base / ('inventory_' + inventory_hash[:16] + '.json'), inventory)
    plan = dict(version=1, synthetic_fixture=True, source_archive=str(base),
                created_utc=STAMP, status='draft_until_released', original_count=1,
                scope=dict(from_='2026-01-01', to='2026-10-07', profile='survival'),
                workers_per_machine=8, request_interval_ms=1000, source_sha256={},
                shards={
                    'A': dict(inventory_sha256=digest(json_bytes([])), courts=0, hosts=[], court_directories=[]),
                    'B': dict(inventory_sha256=inventory_hash, courts=1, hosts=['sipp.fixture.invalid'], court_directories=[court_key])})
    plan['scope']['from'] = plan['scope'].pop('from_')
    plan_hash = digest(json_bytes(plan))
    write_json(plan_dir / 'inventory_A.json', [])
    write_json(plan_dir / 'inventory_B.json', inventory)
    write_json(plan_dir / 'plan.json', plan)
    release = dict(version=1, plan_sha256=plan_hash, released_utc=STAMP,
                   source_archive=str(base), source_machine_shard='A', remote_machine_shard='B',
                   synthetic_fixture=True)
    write_json(plan_dir / 'release.json', release)
    write_json(base / 'two_machine_assignment.json', dict(release, shard='B'))
    write_json(directory / 'payload_B' / 'verified_transfer.json',
               dict(plan_sha256=plan_hash, verified_utc=STAMP, synthetic_fixture=True))
    write_json(base / 'coverage_manifest.json', dict(
        format='sipp-go-v1', run_id='synthetic_fixture_run', synthetic_fixture=True,
        inventory_sha256=inventory_hash, two_machine_plan_sha256=plan_hash,
        selected_courts=inventory,
        settings=dict(registered_from='2026-01-01', registered_to='2026-10-07',
                      profile='survival', robots_unavailable_policy='strict')))
    result = dict(directory=str(directory), base=str(base), plan=str(plan_dir),
                  go_output=str(directory / 'augmentations' / 'process-B-go'),
                  offline_probe_output=str(directory / 'offline-go-probe'),
                  exports=str(directory / 'exports'), cases=cases,
                  court_root=str(court_root), urls_reserved_invalid=True)
    write_json(directory / 'fixture_paths.json', result)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, required=True)
    parser.add_argument('--cases', type=int, default=3)
    arguments = parser.parse_args()
    print(json.dumps(create_fixture(arguments.directory, arguments.cases), indent=2))
