import unittest
import sqlite3
from concurrent.futures import Future
from unittest.mock import patch

from sipp_clean_case_workers import NormalizationPool, normalize_batch


class CleanWorkerFailures(unittest.TestCase):
    def test_conversion_failure_is_a_structured_case_error(self):
        with patch('sipp_clean_case_export.normalized_case_values', side_effect=ValueError('fixture invalid date')):
            result = normalize_batch([('fixture_case', ())])
        self.assertEqual(result[0][:3], ('fixture_case', None, 'fixture invalid date'))
        self.assertGreaterEqual(result[0][3], 0)

    def test_writer_failure_propagates_instead_of_silently_losing_batch(self):
        def failing_writer(metadata, values, error):
            raise RuntimeError('fixture writer failed')
        pool = NormalizationPool(1, failing_writer)
        future = Future()
        future.set_result([('fixture_case', [1], None, 0.001)])
        pool.pending[future] = {'fixture_case': {'case_id': 'fixture_case'}}
        try:
            with self.assertRaisesRegex(RuntimeError, 'writer failed'):
                pool._drain()
        finally:
            pool.close()


class CleanExportCompletion(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.execute('CREATE TABLE cases_clean(case_id TEXT PRIMARY KEY)')
        self.db.executemany('INSERT INTO cases_clean VALUES(?)', [('case_a',),('case_b',)])
        self.db.execute('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
        self.db.executemany('INSERT INTO metadata VALUES(?,?)',
            [('casewide_export_status','interrupted_partial'),('casewide_export_rows','287000'),
             ('process_augmentation_status','interrupted_partial')])

    def tearDown(self):
        self.db.close()

    def test_full_success_overrides_stale_stop_metadata_without_certifying_collection(self):
        from sipp_clean_case_export import set_casewide_export_status
        result = set_casewide_export_status(self.db,{'case_a','case_b'})
        values = dict(self.db.execute('SELECT key,value FROM metadata'))
        self.assertEqual(result['status'],'complete')
        self.assertEqual(values['casewide_export_status'],'complete')
        self.assertEqual(values['casewide_export_rows'],'2')
        self.assertEqual(values['process_augmentation_status'],'interrupted_partial')

    def test_selection_success_remains_explicitly_selected(self):
        from sipp_clean_case_export import set_casewide_export_status
        result = set_casewide_export_status(self.db,{'case_a'},wanted={'case_a'})
        self.assertEqual(result['status'],'selection_complete')
        self.assertEqual(result['expected_cases'],1)
        self.assertEqual(result['stored_case_rows'],2)

    def test_missing_requested_cases_prevents_completed_status(self):
        from sipp_clean_case_export import set_casewide_export_status
        result = set_casewide_export_status(self.db,{'case_a'},wanted={'case_a','case_missing'})
        self.assertEqual(result['status'],'partial_missing_cases')
        self.assertEqual(result['missing_cases'],1)
        self.assertEqual(result['missing_case_examples'],['case_missing'])

    def test_errors_and_empty_scope_cannot_claim_complete(self):
        from sipp_clean_case_export import set_casewide_export_status
        result = set_casewide_export_status(self.db,{'case_a'},errors=[{'error':'fixture conflict'}])
        self.assertEqual(result['status'],'partial_with_errors')
        result = set_casewide_export_status(self.db,set())
        self.assertEqual(result['status'],'empty_scope')


if __name__ == '__main__':
    unittest.main()
