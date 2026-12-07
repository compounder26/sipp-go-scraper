import json
import unittest
from pathlib import Path
from build_sipp_survival_dataset import case_row, PREDICTOR_CANDIDATES
from sipp_survival_fields import termination_evidence, fallback_reason, validate_survival_scope, POLICY, PROCESS_POLICY, reduced_fields_complete


def fragment(kind, rows):
    return {'kind': kind, 'url': 'https://sipp.example.go.id/' + kind,
            'receipt': {'url': 'https://sipp.example.go.id/' + kind, 'retrieved_utc': '2026-10-07T12:00:00Z'},
            'tables': [[{'cells': row} for row in rows]]}


class SurvivalProfile(unittest.TestCase):
    def test_process_policy_requires_all_advertised_process_routes(self):
        listing={'register_date':'2026-01-01','listing_status':'Persidangan'}
        d=self.detail(fragment('show_riwayat_perkara', []))
        d['collection_profile']=PROCESS_POLICY
        d['survival_fields_complete']=False
        d['process_fields_complete']=True
        available=d['fragments']+[fragment(k, []) for k in ['show_jadwal_sidang','show_penetapan','show_biaya_perkara']]
        d['required_fragment_urls']=[f['url'] for f in available]
        with self.assertRaises(AssertionError):validate_survival_scope(listing,d,available)
        d['fragments']=available
        validate_survival_scope(listing,d,available)
        self.assertTrue(reduced_fields_complete(d))
        row,_=case_row({'case_id':'id','case_number':'1/Pdt.G/2026/PA.Test',**listing},d,False,'run',{'court_name':'TEST'}, {},{},Path('.'),include_raw=False)
        self.assertEqual(row['analysis_status'],'pending_censor_cutoff_unverified')
        d['process_fields_complete']=False
        self.assertFalse(reduced_fields_complete(d))

    def detail(self, *fragments):
        return {'collection_profile': POLICY, 'survival_fields_complete': True,
                'retrieved_utc': '2026-10-07T12:00:00Z', 'detail_receipt': {'retrieved_utc': '2026-10-07T12:00:00Z'},
                'detail_tables': [], 'fragments': list(fragments), 'attachments': []}

    def test_withdrawal_date_kept_without_inventing_judgment(self):
        d=self.detail(fragment('show_penetapan', [['Tanggal Pencabutan', '15 Feb 2026']]))
        r=termination_evidence(d,'2026-01-01','2026-10-07')
        self.assertEqual((r['terminal_event_type'],r['terminal_event_date']), ('withdrawal','2026-02-15'))
        self.assertEqual(r['terminal_event_date_basis'],'explicit_tanggal_pencabutan')

    def test_history_only_and_future_never_establish_termination(self):
        d=self.detail(fragment('show_riwayat_perkara', [['1','15 Feb 2026','Putusan','Pembacaan putusan']]),
                      fragment('show_penetapan', [['Tanggal Pencabutan','15 Des 2026']]))
        r=termination_evidence(d,'2026-01-01','2026-10-07')
        self.assertEqual(r['terminal_event_date'],'')
        self.assertEqual(r['terminal_event_type'],'unresolved')

    def test_conflicting_terminal_dates_remain_unresolved(self):
        d=self.detail(fragment('show_putusan', [['Tanggal Putusan','15 Feb 2026'],['Status Putusan','Dicabut']]),
                      fragment('show_penetapan', [['Tanggal Pencabutan','14 Feb 2026']]))
        r=termination_evidence(d,'2026-01-01','2026-10-07')
        self.assertEqual(r['terminal_event_date'],'')
        self.assertIn('conflicting_terminal_types_or_dates',r['terminal_quality_flags'])

    def test_survival_ready_is_not_full_ready_and_outputs_are_not_predictors(self):
        d=self.detail(fragment('show_putusan', [['Tanggal Putusan','15 Feb 2026'],['Status Putusan','Dicabut']]))
        listing={'case_id':'id','case_number':'1/Pdt.G/2026/PA.Test','register_date':'2026-01-01','listing_status':'Minutasi'}
        row,_=case_row(listing,d,False,'run',{'court_name':'TEST','branch':'agama'}, {},{},Path('.'),include_raw=False)
        self.assertEqual(row['event_observed'],1)
        self.assertEqual(row['detail_complete'],0)
        self.assertEqual(row['survival_fields_complete'],1)
        self.assertEqual(row['terminal_event_type'],'withdrawal')
        self.assertEqual(row['terminal_event_date_basis'],'reported_judgment_date_with_disposition')
        self.assertFalse(set(PREDICTOR_CANDIDATES)&{'listing_status','judgment_date','duration_days','terminal_event_type','disposition_text'})
        d['survival_fields_complete']=False
        row,_=case_row(listing,d,False,'run',{'court_name':'TEST','branch':'agama'}, {},{},Path('.'))
        self.assertEqual(row['analysis_status'],'details_not_downloaded')

    def test_fallback_required_routes_cannot_be_omitted(self):
        d=self.detail(fragment('show_putusan', [['Status Putusan','Dicabut']]),fragment('show_riwayat_perkara', []))
        listing={'register_date':'2026-01-01','listing_status':'Persidangan'}
        d['termination_fallback_reason']=fallback_reason(listing,d)
        self.assertTrue(d['termination_fallback_reason'])
        available=d['fragments']+[fragment('show_penetapan', [['Tanggal Pencabutan','15 Feb 2026']])]
        d['required_fragment_urls']=[f['url'] for f in available]
        with self.assertRaises(AssertionError): validate_survival_scope(listing,d,available)
        d['fragments']=available
        validate_survival_scope(listing,d,available)


if __name__=='__main__': unittest.main()
