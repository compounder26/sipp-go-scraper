"""Temporal boundaries, source integrity, nested rows and real saved-case checks.

Run: python -m unittest discover -s research/scripts
Synthetic fixtures contain no copied names or personal information.
"""
import gzip
import json
import io
import sys
import tempfile
import unittest
from html import escape
from pathlib import Path
from contextlib import redirect_stdout
from unittest.mock import patch

from sipp_process_tables import (build_model_snapshot, digest, ingest_case_record,
    ingest_live_record, initialize_database, instant, materialize_model_snapshots,
    panel_status, parse_fragment, parse_html, rupiah, store_case, store_fragment, verify_body)

ROOT = Path(__file__).resolve().parents[2]


def html_table(rows):
    return "<table>" + "".join("<tr>" + "".join("<td>" + escape(str(c)) + "</td>" for c in row) + "</tr>" for row in rows) + "</table>"


class ProcessTablesTests(unittest.TestCase):
    def setUp(self):
        temp_root = ROOT / "research" / ".tmp"
        temp_root.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=temp_root)
        self.root = Path(self.temp.name)
        self.db = initialize_database(self.root / "process.sqlite")
        self.case_number = "1/Pdt.G/2026/PN Test"
        self.court = "PENGADILAN NEGERI TEST"
        self.case_id = digest(self.court + "\0" + self.case_number)
        self.record = {"listing": {"case_id": self.case_id, "case_number": self.case_number,
                       "court_key": self.court, "register_date": "2026-01-01", "classification": "Test"}}
        store_case(self.db, self.record)

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def source(self, kind, rows, observation="2026-01-10T01:00:00Z"):
        body = ("<b>BIAYA TINGKAT PERTAMA</b>" if kind == "show_biaya_perkara" else "") + html_table(rows)
        tables, plain = parse_html(body)
        store_fragment(self.db, self.case_id, kind, tables, plain, {"retrieved_utc": observation},
                       "fixture", "test", digest(body), observation)

    def test_currency_and_date_precision(self):
        self.assertEqual(rupiah("Rp. 350.000"), 350000)
        self.assertEqual(rupiah("Rp7.500,00"), 7500)
        self.assertEqual(rupiah("Rp. 0"), 0)
        self.assertIsNone(rupiah(""))
        self.assertIsNone(rupiah("-"))
        self.assertIsNone(rupiah("Rp 7.500,25"))
        self.assertEqual(instant("2026-01-10"), "2026-01-09T17:00:00.000000+00:00")

    def test_nested_tables_once_and_identical_redacted_seats_kept(self):
        judges = [["Tanggal Penetapan", "Nama Hakim/Majelis Hakim", "Posisi", "Aktif"],
                  ["1 Jan 2026", "Hidden", "Hakim Ketua", "Ya"],
                  ["1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"],
                  ["1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"]]
        html = "<table><tr><td>Roster</td><td>" + html_table(judges) + "</td></tr></table>"
        tables, plain = parse_html(html)
        rows = parse_fragment("show_penetapan", tables, plain, "2026-01-10")
        self.assertEqual(len(rows), 3)
        roles = [r[1] for r in rows]
        self.assertEqual(panel_status(roles), (3, "panel_consistent_roles"))
        self.source("show_penetapan", judges)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM judge_appointments").fetchone()[0], 3)

    def test_known_time_at_registration_and_boundary(self):
        self.source("show_biaya_perkara", [[1, "1 Jan 2026", "Panjar Biaya Perkara", "Rp350.000", "", "Rp350.000"],
                                           [2, "2 Jan 2026", "Biaya panggilan", "", "Rp0", "Rp350.000"]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-01")
        self.assertIsNone(row["income_idr_to_date"])
        self.assertEqual(row["biaya_perkara_source_status"], "not_observed_by_cutoff")
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10")
        self.assertIsNone(row["income_idr_to_date"])  # observed 08:00 local, cutoff 00:00 local
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["income_idr_to_date"], 350000)
        self.assertEqual(row["ledger_outflow_idr_to_date"], 0)
        row = build_model_snapshot(self.db, self.case_id, "2026-01-03", mode="retrospective_date_filtered_unverified")
        self.assertEqual(row["income_idr_to_date"], 350000)
        self.assertEqual(row["temporal_certification"], "historical_publication_unverified")

    def test_future_history_and_schedule_no_completed_count(self):
        self.source("show_riwayat_perkara", [[1, "22 Jan 2026", "Penetapan", "Sidang pertama"]])
        self.source("show_jadwal_sidang", [[1, "22 Jan 2026", "09:00 s/d Selesai", "Sidang Pertama", "Room", ""]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["past_scheduled_hearing_day_count"], 0)
        self.assertEqual(row["schedule_history_matching_prior_hearing_day_count"], 0)
        self.assertEqual(row["observed_scheduled_hearing_day_count"], 1)
        self.assertEqual(row["next_recorded_scheduled_hearing_date"], "2026-01-22")
        self.assertIsNone(row["completed_hearing_session_count"])
        self.assertIsNone(self.db.execute("SELECT actual_date FROM hearing_schedule").fetchone()[0])

    def test_row_count_and_day_count_differ_without_confirming_sessions(self):
        self.source("show_jadwal_sidang", [[1, "6 Jan 2026", "14:00 s/d Selesai", "Putusan sela", "Room", ""],
                                          [2, "6 Jan 2026", "14:00 s/d 14:20", "putusan sela", "Room", ""]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["past_scheduled_hearing_row_count"], 2)
        self.assertEqual(row["past_scheduled_hearing_day_count"], 1)
        self.assertEqual(row["scheduled_same_day_duplicate_row_count"], 1)
        self.assertIsNone(row["completed_hearing_day_count"])

    def test_judge_replacements_not_accumulated_and_bad_roles_flagged(self):
        header = ["Tanggal Penetapan", "Nama Hakim/Majelis Hakim", "Posisi", "Aktif"]
        rows = [header] + [["1 Jan 2026", "Hidden", role, "Tidak"] for role in ["Hakim Ketua", "Hakim Anggota", "Hakim Anggota"]]
        rows += [["6 Jan 2026", "Hidden", role, "Ya"] for role in ["Hakim Ketua", "Hakim Anggota", "Hakim Anggota"]]
        self.source("show_penetapan", rows)
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["judge_appointment_row_count_to_date"], 6)
        self.assertEqual(row["observed_active_judge_count"], 3)
        self.assertEqual(row["earliest_day_recorded_judge_count"], 3)
        self.assertIsNone(row["first_hearing_set_by_date"])
        count, status = panel_status([{"role": "chair"}, {"role": "chair"}, {"role": "member"}])
        self.assertIsNone(count)
        self.assertEqual(status, "inconsistent_or_partial_roster")
        self.assertEqual(panel_status([{"role": "chair"}, *[{"role": "member"}] * 4])[0], 5)

    def test_refund_is_not_procedural_cost_and_unparsed_amount_null(self):
        self.source("show_biaya_perkara", [[1, "2 Jan 2026", "Biaya Pendaftaran", "", "Rp30.000", "Rp70.000"],
                                           [2, "3 Jan 2026", "Pengembalian Sisa Panjar", "", "Rp70.000", "Rp0"]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["procedural_expense_idr_to_date"], 30000)
        self.assertEqual(row["ledger_outflow_idr_to_date"], 100000)
        self.assertEqual(row["refund_idr_to_date"], 70000)
        self.source("show_biaya_perkara", [[1, "2 Jan 2026", "Biaya", "", "Disamarkan", ""]], "2026-01-11T01:00:00Z")
        self.assertIsNone(build_model_snapshot(self.db, self.case_id, "2026-01-11T01:00:00Z")["ledger_outflow_idr_to_date"])

    def test_unparseable_event_dates_do_not_become_zero_progress_or_cost(self):
        self.source("show_biaya_perkara", [[1, "unknown", "Panjar", "Rp100.000", "", "Rp100.000"]])
        self.source("show_jadwal_sidang", [[1, "unknown", "09:00 s/d Selesai", "Pemeriksaan", "Room", ""]])
        self.source("show_riwayat_perkara", [[1, "unknown", "Persidangan", "Persidangan"]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertIsNone(row["income_idr_to_date"])
        self.assertIsNone(row["past_scheduled_hearing_row_count"])
        self.assertIsNone(row["past_scheduled_hearing_day_count"])
        self.assertIsNone(row["history_event_count_to_date"])
        self.assertEqual(row["observed_scheduled_hearing_row_count"], 1)

    def test_blank_or_history_decision_not_endpoint_and_conflicts(self):
        self.source("show_riwayat_perkara", [[1, "3 Jan 2026", "Putusan", "Putusan"]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertIsNone(row["recorded_decision_date"])
        self.assertIsNone(row["model_eligible"])
        self.source("show_putusan", [[" TANGGAL\n PUTUSAN ", "3 Jan 2026"]])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["recorded_decision_date"], "2026-01-03")
        self.assertEqual(row["model_eligible"], 0)
        self.source("show_putusan", [["Tanggal Putusan", "3 Jan 2026"], ["Tanggal Putusan", "4 Jan 2026"]], "2026-01-11T01:00:00Z")
        row = build_model_snapshot(self.db, self.case_id, "2026-01-11T01:00:00Z")
        self.assertIsNone(row["recorded_decision_date"])
        self.assertEqual(row["risk_state"], "conflicting_explicit_decision_dates_needs_review")

    def test_versioned_same_source_repeat_idempotent_and_changed_observation(self):
        rows = [[1, "2 Jan 2026", "09:00 s/d 09:30", "Pemeriksaan", "Room", ""]]
        self.source("show_jadwal_sidang", rows)
        self.source("show_jadwal_sidang", rows)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM hearing_schedule").fetchone()[0], 1)
        self.source("show_jadwal_sidang", rows, "2026-01-11T01:00:00Z")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM hearing_schedule").fetchone()[0], 2)
        self.assertEqual(self.db.execute("SELECT COUNT(DISTINCT event_key) FROM hearing_schedule").fetchone()[0], 1)
        self.assertEqual(build_model_snapshot(self.db, self.case_id, "2026-01-11T01:00:00Z")["past_scheduled_hearing_row_count"], 1)

    def test_overlay_receipt_copy_is_not_an_extra_event_version(self):
        body = html_table([[1, "2 Jan 2026", "09:00 s/d 09:30", "Pemeriksaan", "Room", ""]])
        tables, plain = parse_html(body)
        receipt = {"retrieved_utc": "2026-01-10T01:00:00Z"}
        for path in ("base_case.json", "overlay_copy_case.json"):
            store_fragment(self.db, self.case_id, "show_jadwal_sidang", tables, plain, receipt,
                           path, "archive", digest(body), receipt["retrieved_utc"])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM source_status").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM hearing_schedule").fetchone()[0], 1)

    def test_later_blank_decision_does_not_erase_known_endpoint(self):
        self.source("show_putusan", [["Tanggal Putusan", "3 Jan 2026"]])
        self.source("show_putusan", [["Tanggal Putusan", ""]], "2026-01-11T01:00:00Z")
        row = build_model_snapshot(self.db, self.case_id, "2026-01-11T01:00:00Z")
        self.assertEqual(row["model_eligible"], 0)
        self.assertEqual(row["recorded_decision_date"], "2026-01-03")

    def test_hash_and_path_integrity(self):
        (self.root / "objects").mkdir()
        raw = b"<table></table>"
        path = self.root / "objects" / "body.gz"
        path.write_bytes(gzip.compress(raw))
        receipt = {"body_gzip": "objects/body.gz", "sha256": digest(raw), "decoded_bytes": len(raw)}
        self.assertEqual(verify_body(receipt, self.root)[0], raw)
        with self.assertRaises(ValueError):
            verify_body(dict(receipt, sha256="bad"), self.root)
        with self.assertRaises(ValueError):
            verify_body(dict(receipt, body_gzip="../outside.gz"), self.root)

    def test_live_unverified_rows_not_ingested(self):
        result = ingest_live_record(self.db, {"case_id": self.case_id, "identity_verified": False}, self.root / "live.json")
        self.assertIsNone(result)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM source_status").fetchone()[0], 0)

    def test_typed_model_snapshots_saved(self):
        self.source("show_jadwal_sidang", [[1, "2 Jan 2026", "09:00 s/d 09:30", "Pemeriksaan", "Room", ""]])
        self.assertEqual(materialize_model_snapshots(self.db), 2)
        self.assertEqual(self.db.execute("SELECT typeof(past_scheduled_hearing_row_count) FROM model_snapshots WHERE snapshot_label='latest_observation'").fetchone()[0], "integer")

    def test_no_csv_cli_still_creates_typed_sqlite_model_table(self):
        from export_sipp_process_tables import main
        self.source("show_jadwal_sidang", [[1, "2 Jan 2026", "09:00 s/d 09:30", "Pemeriksaan", "Room", ""]])
        self.db.commit()
        arguments = ["export_sipp_process_tables.py", "--archive", str(self.root / "unused_archive"),
                     "--database", str(self.root / "process.sqlite"), "--export-only", "--no-csv"]
        with patch.object(sys, "argv", arguments), redirect_stdout(io.StringIO()):
            main()
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM model_snapshots").fetchone()[0], 2)
        self.assertEqual(self.db.execute("SELECT typeof(past_scheduled_hearing_row_count) FROM model_snapshots WHERE snapshot_label='latest_observation'").fetchone()[0], "integer")
        self.assertEqual(self.db.execute("SELECT value FROM metadata WHERE key='model_snapshot_status'").fetchone()[0], "current")

    def archive_fixture(self):
        court = self.root / "court"
        (court / "cases").mkdir(parents=True, exist_ok=True)
        (court / "objects").mkdir(exist_ok=True)
        observation = "2026-01-10T01:00:00Z"
        def receipt(body):
            raw = body.encode("utf-8")
            sha = digest(raw)
            relative = "objects/" + sha + ".gz"
            (court / relative).write_bytes(gzip.compress(raw))
            return {"status": 200, "retrieved_utc": observation, "decoded_body_sha256": sha,
                    "decoded_bytes": len(raw), "body_gzip": relative, "url": "https://example.invalid/test"}
        record = json.loads(json.dumps(self.record))
        main = receipt(html_table([["Nomor Perkara", self.case_number]]))
        hearing = receipt(html_table([[1, "2 Jan 2026", "09:00 s/d 09:30", "Pemeriksaan", "Room", ""]]))
        record["detail"] = {"case_id": self.case_id, "case_number": self.case_number,
                            "retrieved_utc": observation, "detail_receipt": main,
                            "fragments": [{"kind": "show_jadwal_sidang", "receipt": hearing}]}
        path = court / "cases" / (self.case_id + ".json")
        raw = json.dumps(record).encode("utf-8")
        path.write_bytes(raw)
        return path, raw, record

    def test_parallel_worker_merge_equals_serial_rows(self):
        from export_sipp_process_tables import normalize_batch, merge_normalized_batch
        path, raw, record = self.archive_fixture()
        ingest_case_record(self.db, record, path)
        before = {table: [tuple(r) for r in self.db.execute(f"SELECT * FROM {table} ORDER BY 1")]
                  for table in ("cases", "source_status", "hearing_schedule", "quality_events")}
        stats, result = normalize_batch(([(str(path), raw)], "2026-01-01", "2027-01-01", False))
        self.assertEqual(stats["processed"], 1)
        merge_normalized_batch(self.db, result)
        after = {table: [tuple(r) for r in self.db.execute(f"SELECT * FROM {table} ORDER BY 1")]
                 for table in before}
        self.assertEqual(before, after)

    def test_parallel_worker_does_not_skip_body_hash_failure(self):
        from export_sipp_process_tables import normalize_batch, merge_normalized_batch
        path, raw, record = self.archive_fixture()
        target = path.parent.parent / record["detail"]["fragments"][0]["receipt"]["body_gzip"]
        target.write_bytes(gzip.compress(b"Changed contents"))
        _, result = normalize_batch(([(str(path), raw)], "2026-01-01", "2027-01-01", False))
        merge_normalized_batch(self.db, result)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM hearing_schedule").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT status FROM source_status WHERE kind='show_jadwal_sidang'").fetchone()[0], "integrity_error")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM quality_events WHERE code='fragment_validation_failed'").fetchone()[0], 1)

    def test_go_updated_utc_dates_negative_collection_status_not_values(self):
        from export_sipp_process_tables import ingest_process_status
        self.source("show_biaya_perkara", [[1, "2 Jan 2026", "Panjar", "Rp100.000", "", "Rp100.000"]])
        self.source("show_putusan", [["Tanggal Putusan", "3 Jan 2026"]])
        sidecar = {"format": "sipp-process-backfill-v1", "case_id": self.case_id, "case_number": self.case_number,
                   "updated_utc": "2026-01-11T01:00:00Z", "main_receipt": {"retrieved_utc": "2026-01-10T01:00:00Z"},
                   "tabs": {"show_biaya_perkara": {"status": "advertised_unknown", "source": "network", "error": "fixture request failed"},
                            "show_putusan": {"status": "observed_data", "source": "base_archive", "receipt": {"retrieved_utc": "2026-01-10T01:00:00Z"}}}}
        path = self.root / "process_status.json"
        path.write_text(json.dumps(sidecar), encoding="utf-8")
        self.assertEqual(ingest_process_status(self.db, path), "processed")
        before = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        after = build_model_snapshot(self.db, self.case_id, "2026-01-11T01:00:00Z")
        self.assertEqual(before["income_idr_to_date"], 100000)
        self.assertIsNone(after["income_idr_to_date"])
        self.assertEqual(after["biaya_perkara_source_status"], "access_unknown")
        self.assertEqual(after["biaya_perkara_observed_at"], instant(sidecar["updated_utc"]))
        self.assertEqual(after["model_eligible"], 0)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM source_status WHERE kind='show_putusan'").fetchone()[0], 1)
        flags = self.db.execute("SELECT quality_flags FROM source_status WHERE origin='augmentation_status'").fetchone()[0]
        self.assertIn("collection_attempt_or_capture_time_not_value_publication_time", flags)

    def test_main_capture_time_not_offline_copy_dates_absence(self):
        from export_sipp_process_tables import ingest_process_status
        self.source("show_biaya_perkara", [[1, "2 Jan 2026", "Panjar", "Rp100.000", "", "Rp100.000"]])
        sidecar = {"format": "sipp-process-backfill-v1", "case_id": self.case_id, "case_number": self.case_number,
                   "updated_utc": "2026-01-11T01:00:00Z",
                   "main_source": {"retrieved_utc": "2026-01-09T01:00:00Z", "url": "https://example.invalid/main"},
                   "main_receipt": {"retrieved_utc": "2026-01-08T01:00:00Z"},
                   "tabs": {"show_biaya_perkara": {"status": "not_advertised"},
                            "show_penetapan": {"status": "advertised_missing"}}}
        path = self.root / "process_status.json"
        path.write_text(json.dumps(sidecar), encoding="utf-8")
        ingest_process_status(self.db, path)
        statuses = list(self.db.execute("SELECT observed_at,quality_flags FROM source_status WHERE origin='augmentation_status'"))
        self.assertEqual(len(statuses), 2)
        self.assertTrue(all(r[0] == instant(sidecar["main_source"]["retrieved_utc"]) for r in statuses))
        self.assertTrue(all("main_capture_time_not_value_publication_time" in r[1] for r in statuses))
        self.assertEqual(build_model_snapshot(self.db, self.case_id, sidecar["updated_utc"])["income_idr_to_date"], 100000)

    def test_multiple_ledger_tables_keep_stage_identity_and_first_instance_cost(self):
        header = ["No", "Tanggal Transaksi", "Uraian", "Pemasukan", "Pengeluaran", "Sisa"]
        # The same row number/content can belong to distinct source stages.
        repeated = [1, "2 Jan 2026", "Biaya Pendaftaran", "", "Rp30.000", "Rp70.000"]
        body = "<b>BIAYA TINGKAT PERTAMA</b>" + html_table([header, repeated])
        body += "<b>BIAYA TINGKAT BANDING</b>" + html_table([header, repeated])
        body += "<b>BIAYA TINGKAT KASASI</b>" + html_table([header, repeated])
        body += "<b>BIAYA TINGKAT PENINJAUAN KEMBALI</b>" + html_table([header, repeated])
        tables, plain = parse_html(body)
        store_fragment(self.db, self.case_id, "show_biaya_perkara", tables, plain,
                       {"retrieved_utc": "2026-01-10T01:00:00Z"}, "fixture", "test", digest(body), "2026-01-10T01:00:00Z")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM cost_transactions").fetchone()[0], 4)
        self.assertEqual(self.db.execute("SELECT COUNT(DISTINCT event_key) FROM cost_transactions").fetchone()[0], 4)
        self.assertEqual([r[0] for r in self.db.execute("SELECT ledger_stage FROM cost_transactions ORDER BY table_index")], ["first_instance", "appeal", "cassation", "review"])
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["all_ledger_outflow_idr_to_date"], 120000)
        self.assertEqual(row["first_instance_procedural_expense_idr_to_date"], 30000)

    def test_unknown_ledger_stage_not_silently_first_instance(self):
        body = html_table([[1, "2 Jan 2026", "Biaya Pendaftaran", "", "Rp30.000", "Rp70.000"]])
        tables, plain = parse_html(body)
        store_fragment(self.db, self.case_id, "show_biaya_perkara", tables, plain,
                       {"retrieved_utc": "2026-01-10T01:00:00Z"}, "fixture", "test", digest(body), "2026-01-10T01:00:00Z")
        row = build_model_snapshot(self.db, self.case_id, "2026-01-10T01:00:00Z")
        self.assertEqual(row["all_ledger_outflow_idr_to_date"], 30000)
        self.assertIsNone(row["first_instance_procedural_expense_idr_to_date"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
