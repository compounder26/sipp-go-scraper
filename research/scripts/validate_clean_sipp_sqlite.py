"""Validate clean/process SQL joins, field compatibility and temporal boundaries."""
import argparse
import csv
import gzip
import json
import sqlite3
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]


def validate(path, notebook_columns_path=None):
    db=sqlite3.connect(path)
    db.row_factory=sqlite3.Row
    assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
    columns={r[1]:r[2] for r in db.execute('PRAGMA table_info(cases_clean)')}
    schema_path=Path(notebook_columns_path) if notebook_columns_path else ROOT/'research/reference/cases_audit_columns.csv'
    opener=gzip.open if schema_path.suffix=='.gz' else open
    with opener(schema_path,'rt',encoding='utf-8-sig') as f:
        notebook_columns=next(csv.reader(f))
    assert len(notebook_columns)==90 and len(set(notebook_columns))==90,'Invalid notebook column reference'
    assert set(notebook_columns)<=set(columns),'Notebook case fields missing'
    assert columns['latitude']=='REAL' and columns['longitude']=='REAL'
    assert columns['registration_month']=='INTEGER' and columns['event_observed']=='INTEGER'
    assert db.execute("SELECT COUNT(*) FROM cases_clean WHERE latitude IS NOT NULL AND (latitude NOT BETWEEN -90 AND 90 OR typeof(latitude)!='real')").fetchone()[0]==0
    assert db.execute("SELECT COUNT(*) FROM cases_clean WHERE longitude IS NOT NULL AND (longitude NOT BETWEEN -180 AND 180 OR typeof(longitude)!='real')").fetchone()[0]==0
    assert db.execute("SELECT COUNT(*) FROM cases_clean WHERE registration_date<'2026-01-01' OR registration_date>='2027-01-01'").fetchone()[0]==0
    tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required={'cases_clean','court_metadata','feature_dictionary','cost_transactions','history_events','hearing_schedule','judge_appointments','first_hearing_settings','source_status','model_snapshots'}
    assert required<=tables,required-tables
    assert db.execute('SELECT COUNT(*) FROM cases_clean c JOIN cases p ON c.case_id=p.case_id WHERE c.case_number!=p.case_number OR c.court_name!=p.court_name OR c.registration_date!=p.registration_date').fetchone()[0]==0,'Case-wide and process identity disagreement'
    assert db.execute('SELECT COUNT(*) FROM model_snapshots WHERE past_scheduled_hearing_day_count>past_scheduled_hearing_row_count').fetchone()[0]==0
    assert db.execute('SELECT COUNT(*) FROM model_snapshots WHERE completed_hearing_session_count IS NOT NULL OR completed_hearing_day_count IS NOT NULL').fetchone()[0]==0
    snapshot_columns={r[1] for r in db.execute('PRAGMA table_info(model_snapshots)')}
    if 'model_eligible' in snapshot_columns:
        assert db.execute("SELECT COUNT(*) FROM model_snapshots WHERE risk_state='recorded_decision_on_or_before_cutoff' AND model_eligible IS NOT 0").fetchone()[0]==0
    # This particular collection has no source capture at the exact registration cutoff.
    nonnull=db.execute("SELECT COUNT(*) FROM model_snapshots WHERE snapshot_label='registration' AND temporal_mode='known_time' AND (income_idr_to_date IS NOT NULL OR observed_active_judge_count IS NOT NULL OR past_scheduled_hearing_row_count IS NOT NULL)").fetchone()[0]
    views={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='view'")}
    for view in ['cases_eda','research_features_registration','research_features_latest']:
        assert view in views
        assert db.execute('SELECT COUNT(*) FROM '+view).fetchone()[0]==db.execute('SELECT COUNT(*) FROM cases_clean').fetchone()[0]
    result={'database':str(Path(path).resolve()),'integrity_check':'ok','notebook_case_columns':len(notebook_columns),'clean_case_columns':len(columns),'notebook_columns_all_available':True,'rows':{t:db.execute('SELECT COUNT(*) FROM '+t).fetchone()[0] for t in sorted(required)},'strict_registration_dynamic_nonnull':nonnull,'checks':'case schema and SQL types; geographic bounds; 2026 cohort; joins; hearing counts; no fabricated completed hearings; endpoint eligibility'}
    db.close()
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('database',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--notebook-columns',type=Path,help='Schema-only CSV header (default bundled 90-column reference)')
    args=parser.parse_args()
    result=validate(args.database,args.notebook_columns)
    if args.output:
        args.output.write_text(json.dumps(result,indent=2),encoding='utf-8')
    print(json.dumps(result))
