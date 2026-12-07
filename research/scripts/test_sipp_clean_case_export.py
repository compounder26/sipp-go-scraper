import unittest
from sipp_clean_case_export import clean_value,reconcile_dates,listing_checkpoint_run_match,verify_case_identity


class CleanCaseRules(unittest.TestCase):
    def test_reconciled_judgment_and_terminal_evidence_agree(self):
        detail={'fragments':[{'kind':'show_putusan','receipt':{'url':'https://example.invalid/putusan'},'tables':[[
            {'cells':['\nTanggal\n Putusan','08 Januari 2026']},
            {'cells':['Status Putusan','Dikabulkan']}]]}]}
        row={'observation_date_guard':'2026-01-09','history_last_dated_row_candidate':'','history_terminal_marker':0}
        fields={('show_putusan','\nTanggal\n Putusan'):['08 Januari 2026'],('show_putusan','Status Putusan'):['Dikabulkan']}
        reconcile_dates(row,{'register_date':'2026-01-02','listing_status':'Putusan'},detail,True,fields)
        self.assertEqual(row['judgment_date'],'2026-01-08')
        self.assertEqual(row['event_observed'],1)
        self.assertEqual(row['terminal_event_date'],'2026-01-08')
        self.assertNotEqual(row['terminal_event_type'],'unresolved')
        self.assertEqual(detail['fragments'][0]['tables'][0][0]['cells'][0],'\nTanggal\n Putusan')

    def test_sql_numeric_types_and_zero(self):
        self.assertEqual(clean_value('latitude',0),0.0)
        self.assertIsNone(clean_value('latitude',91))
        self.assertIsNone(clean_value('longitude',181))
        self.assertEqual(clean_value('duration_days',0),0)
        self.assertIsNone(clean_value('duration_days',''))
        self.assertEqual(clean_value('case_number','001/2026'),'001/2026')

    def test_checkpoint_run_uses_actual_last_seen_not_current_fallback(self):
        self.assertEqual(listing_checkpoint_run_match('new_listing',{'last_seen_run':'old_detail','detail':{}}),0)
        self.assertEqual(listing_checkpoint_run_match('new_listing',{'last_seen_run':'new_listing'}),1)
        self.assertIsNone(listing_checkpoint_run_match('new_listing',{'detail':{}}))
        self.assertIsNone(listing_checkpoint_run_match('',{'last_seen_run':'old_detail'}))

    def test_overlapping_archives_cannot_change_registration(self):
        listing={'case_number':'1/Pdt.G/2026/PN X','register_date':'2026-01-02'}
        self.assertEqual(verify_case_identity(None,listing,'PN X'),('1/Pdt.G/2026/PN X','PN X','2026-01-02'))
        with self.assertRaisesRegex(ValueError,'registration conflict'):
            verify_case_identity(('1/Pdt.G/2026/PN X','PN X','2026-01-03'),listing,'PN X')
        with self.assertRaisesRegex(ValueError,'identity'):
            verify_case_identity(('1/Pdt.G/2026/PN X','PN Y','2026-01-02'),listing,'PN X')


if __name__=='__main__':
    unittest.main()
