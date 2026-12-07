"""Tiny offline completion fixtures; never access a live court or full cohort."""
import gzip
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sipp_process_tables import KINDS, digest, instant
from verify_sipp_process_completion import main, verify_completion

ROOT = Path(__file__).resolve().parents[2]
STAMP = "2026-10-14T01:00:00Z"


class CompletionTests(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "research" / ".tmp"
        scratch.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=scratch)
        self.root = Path(self.temp.name)
        self.base, self.go, self.browser = [self.root / p for p in ("base","go","browser")]
        for archive in (self.base,self.go,self.browser):
            (archive / "courts" / "fixture").mkdir(parents=True)
        self.court = "PENGADILAN NEGERI FIXTURE"

    def tearDown(self):
        self.temp.cleanup()

    def row(self, number=1, registration="2026-01-01"):
        case = f"{number}/Pdt.G/2026/PN Fixture"
        return dict(case_id=digest(self.court+"\0"+case),case_number=case,court_key=self.court,
                    register_date=registration,detail_url="https://sipp.fixture.test/detail/old")

    def journal(self, rows, archive=None):
        directory = (archive or self.base) / "courts" / "fixture"
        (directory / "listing_pages.jsonl").write_text(json.dumps({"rows":rows})+"\n", encoding="utf-8")

    def receipt(self, directory, body, kind="detail", stamp=STAMP, status=200):
        raw = body.encode("utf-8")
        sha = digest(raw)
        objects = directory / "objects"
        objects.mkdir(exist_ok=True)
        (objects / (sha+".gz")).write_bytes(gzip.compress(raw))
        return dict(url="https://sipp.fixture.test/"+kind+"/original-token",method="GET",status=status,
                    retrieved_utc=stamp,decoded_bytes=len(raw),decoded_body_sha256=sha,body_gzip="objects/"+sha+".gz")

    def main_body(self, row, advertised=KINDS, unknown=False):
        html = "<table><tr><td>Nomor Perkara</td><td>"+row["case_number"]+"</td></tr></table>"
        html += '<a href="#tabs1">Data Umum</a>'
        for index,kind in enumerate(advertised,2):
            html += f'<a href="#tabs{index}">{kind}</a><script>$("#tabs{index}").load("https://sipp.fixture.test/{kind}/fresh-token");</script>'
        if unknown:
            html += '<a href="#tabs77">Unresolved visible tab</a>'
        return html

    def record(self, row, archive=None, present=KINDS, advertised=KINDS, stamp=STAMP, conditional=(), browser_dom=False):
        directory = (archive or self.base) / "courts" / "fixture"
        main_receipt = self.receipt(directory,self.main_body(row,advertised),stamp=stamp)
        if browser_dom:
            main_receipt.update(status=0,method="BROWSER",purpose="browser_process_main:rendered_browser_dom")
        fragments = [dict(kind=k,url="https://sipp.fixture.test/"+k+"/original-token",
                         receipt=self.receipt(directory,"<div>DATA TIDAK DITEMUKAN</div>",k,stamp)) for k in present]
        record = dict(listing=row,detail=dict(case_id=row["case_id"],case_number=row["case_number"],
                      retrieved_utc=stamp,detail_receipt=main_receipt,fragments=fragments,
                      required_fragment_urls=["https://sipp.fixture.test/"+k+"/fresh-token" for k in conditional]))
        cases = directory / "cases"
        cases.mkdir(exist_ok=True)
        path = cases / (row["case_id"]+".json")
        path.write_text(json.dumps(record),encoding="utf-8")
        return path,record

    def check(self, overlays=(), **kwargs):
        return verify_completion([self.base],overlays,verify_objects=True,**kwargs)

    def test_truncated_finished_summary_never_defines_denominator(self):
        rows = [self.row(1),self.row(2)]
        self.journal(rows)
        self.record(rows[0])
        (self.go / "process_backfill_progress.json").write_text(json.dumps(dict(run_finished=True,selected_cases=1,complete_base_cohort=True)))
        report = self.check([self.go])
        self.assertEqual((report["expected_base_cases"],report["verified_covered_cases"],report["exit_code"]),(2,1,2))
        self.assertTrue(report["execution"][0]["run_finished"])
        self.assertFalse(report["coverage_complete"])

    def test_union_bases_and_orphan_registration(self):
        self.journal([self.row(1),self.row(3,"2025-12-31")])
        self.record(self.row(1))
        self.record(self.row(2))
        self.assertEqual(self.check()["expected_base_cases"],2)

    def test_all_responses_and_explicit_empty_are_covered(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row)
        fragment = record["detail"]["fragments"][0]
        fragment.update(receipt=self.receipt(path.parent.parent,"",fragment["kind"]),content_state="observed_empty")
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],0)

    def test_unvalidated_blank_and_corrupt_hash_are_gaps(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row)
        record["detail"]["fragments"][0]["receipt"] = self.receipt(path.parent.parent,"",KINDS[0])
        record["detail"]["fragments"][1]["receipt"]["decoded_body_sha256"] = "0"*64
        path.write_text(json.dumps(record))
        report = self.check()
        self.assertEqual(report["exit_code"],2)
        self.assertEqual(len(report["gap_examples"][0]["missing_kinds"]),2)

    def test_main_absence_requires_hash_identity_and_resolvable_tabs(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row,present=(),advertised=())
        self.assertEqual(self.check()["exit_code"],0)
        record["detail"]["detail_receipt"] = self.receipt(path.parent.parent,self.main_body(row,(),unknown=True))
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],2)
        record["detail"]["detail_receipt"] = self.receipt(path.parent.parent,self.main_body(self.row(2),()))
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],2)

    def test_main_listing_header_is_not_an_identity_value(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row)
        html = '<table><tr><td>Nomor Perkara</td><td>Penggugat</td><td>Status Perkara</td></tr><tr><td>'+row["case_number"]+'</td><td>Public fixture</td><td>Pending</td></tr></table>'
        record["detail"]["detail_receipt"] = self.receipt(path.parent.parent,html+self.main_body(row))
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],0)

    def test_no_main_failed_unknown_and_boolean_cannot_certify(self):
        row = self.row()
        self.journal([row])
        directory = self.go / "courts" / "fixture" / "process_status"
        directory.mkdir()
        (directory / (row["case_id"]+".json")).write_text(json.dumps(dict(case_id=row["case_id"],case_number=row["case_number"],augmentation_complete=True,
            tabs={k:dict(status="advertised_unknown") for k in KINDS})))
        self.assertEqual(self.check([self.go])["exit_code"],2)

    def test_go_browser_complement_original_namespace_and_failed_later(self):
        row = self.row()
        self.journal([row])
        self.record(row,present=KINDS[:2])
        self.record(row,self.browser,present=KINDS[2:],stamp="2026-10-14T02:00:00Z",browser_dom=True)
        directory = self.go / "courts" / "fixture" / "process_status"
        directory.mkdir()
        (directory / (row["case_id"]+".json")).write_text(json.dumps(dict(case_id=row["case_id"],case_number=row["case_number"],
            updated_utc="2026-10-14T03:00:00Z",tabs={k:dict(status="visibility_unknown") for k in KINDS})))
        report = self.check([self.go,self.browser])
        self.assertEqual(report["exit_code"],0)

    def test_explicit_conditional_required_and_skipped_core(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row,conditional=("show_mediasi",))
        self.assertEqual(self.check()["exit_code"],2)
        record["detail"]["fragments"].append(dict(kind="show_mediasi",receipt=self.receipt(path.parent.parent,"<div>DATA TIDAK DITEMUKAN</div>","show_mediasi")))
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],0)
        path,record = self.record(row,present=(),advertised=())
        record["detail"]["skipped_tab_kinds"] = ["show_saksi"]
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],0)
        record["detail"]["skipped_tab_kinds"].append("show_biaya_perkara")
        path.write_text(json.dumps(record))
        self.assertEqual(self.check()["exit_code"],2)

    def test_wrong_stable_id_is_operational_error(self):
        row = self.row()
        row["case_id"] = "0"*64
        self.journal([row])
        with self.assertRaisesRegex(ValueError,"stable_case_identity_mismatch"):
            self.check()

    def test_empty_scope_and_unverified_never_complete(self):
        self.assertEqual(self.check()["exit_code"],2)
        row = self.row()
        self.journal([row])
        self.record(row)
        self.assertEqual(verify_completion([self.base])["exit_code"],2)

    def sqlite(self,row,record,include_source=True,include_latest=True,status="current"):
        path = self.root / "export.sqlite"
        db = sqlite3.connect(path)
        db.executescript("CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT); CREATE TABLE cases_clean(case_id TEXT PRIMARY KEY);"
            "CREATE TABLE source_status(case_id TEXT,kind TEXT,body_sha256 TEXT,observed_at TEXT,status TEXT);"
            "CREATE TABLE model_snapshots(case_id TEXT,snapshot_label TEXT,temporal_mode TEXT,prediction_cutoff_utc TEXT);")
        db.executemany("INSERT INTO metadata VALUES(?,?)",[("casewide_export_status","complete"),("model_snapshot_status",status)])
        db.execute("INSERT INTO cases_clean VALUES(?)",(row["case_id"],))
        db.execute("INSERT INTO model_snapshots VALUES(?,?,?,?)",(row["case_id"],"registration","known_time",instant(row["register_date"])))
        if include_source:
            db.executemany("INSERT INTO source_status VALUES(?,?,?,?,?)",[(row["case_id"],f["kind"],f["receipt"]["decoded_body_sha256"],instant(f["receipt"]["retrieved_utc"]),"no_data") for f in record["detail"]["fragments"]])
        if include_latest:
            db.execute("INSERT INTO model_snapshots VALUES(?,?,?,?)",(row["case_id"],"latest_observation","known_time",instant(STAMP)))
        db.commit()
        db.close()
        return path

    def test_sqlite_full_source_and_snapshots_complete(self):
        row = self.row()
        self.journal([row])
        _,record = self.record(row)
        report = self.check(database=self.sqlite(row,record))
        self.assertTrue(report["raw_route_coverage_complete"])
        self.assertTrue(report["database_export_complete"])
        self.assertEqual(report["exit_code"],0)

    def test_sqlite_missing_sources_snapshots_and_stale_metadata_fail(self):
        row = self.row()
        self.journal([row])
        _,record = self.record(row)
        report = self.check(database=self.sqlite(row,record,include_source=False,include_latest=False,status="not_rebuilt_in_this_run"))
        self.assertTrue(report["raw_route_coverage_complete"])
        self.assertFalse(report["database_export_complete"])
        self.assertEqual(report["exit_code"],2)
        self.assertEqual(report["database"]["missing_verified_source_observations"],5)

    def test_sqlite_missing_casewide_row_and_stale_latest_fail(self):
        row = self.row()
        self.journal([row])
        _,record = self.record(row)
        path = self.sqlite(row,record)
        db = sqlite3.connect(path)
        db.execute("DELETE FROM cases_clean")
        db.execute("UPDATE model_snapshots SET prediction_cutoff_utc=? WHERE snapshot_label='latest_observation'",(instant("2026-10-13T01:00:00Z"),))
        db.commit()
        db.close()
        report = self.check(database=path)
        self.assertEqual(report["database"]["missing_base_casewide_rows"],1)
        self.assertEqual(report["database"]["missing_or_stale_latest_snapshots"],1)
        self.assertEqual(report["exit_code"],2)

    def test_sqlite_verified_absence_requires_main_hash_and_original_capture(self):
        row = self.row()
        self.journal([row])
        _,record = self.record(row,present=(),advertised=())
        path = self.sqlite(row,record)
        receipt = record["detail"]["detail_receipt"]
        db = sqlite3.connect(path)
        db.executemany("INSERT INTO source_status VALUES(?,?,?,?,?)",[(row["case_id"],kind,receipt["decoded_body_sha256"],instant(STAMP),"not_advertised") for kind in KINDS])
        db.commit()
        db.close()
        self.assertEqual(self.check(database=path)["exit_code"],0)
        db = sqlite3.connect(path)
        db.execute("UPDATE source_status SET body_sha256='bad' WHERE kind=?",(KINDS[0],))
        db.commit()
        db.close()
        self.assertEqual(self.check(database=path)["exit_code"],2)

    def test_invalid_gzip_is_source_gap(self):
        row = self.row()
        self.journal([row])
        path,record = self.record(row)
        receipt = record["detail"]["fragments"][0]["receipt"]
        (path.parent.parent / receipt["body_gzip"]).write_bytes(b"bad gzip")
        self.assertEqual(self.check()["exit_code"],2)

    def test_cli_does_not_write_output_into_archive(self):
        target = self.base / "forbidden.json"
        with patch.object(sys,"argv",["verify","--base",str(self.base),"--output",str(target)]):
            self.assertEqual(main(),1)
        self.assertFalse(target.exists())


if __name__ == "__main__":
    unittest.main()
