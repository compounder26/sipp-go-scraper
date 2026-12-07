import unittest
from build_sipp_survival_dataset import classify_endpoint, dates_in, history_evidence, labelled_dates, observed_fields


class EndpointRules(unittest.TestCase):
    def call(self, judgments=None, status='Persidangan', **kw):
        args = dict(registration='2026-10-06', registration_detail=['2026-10-06'],
                    judgment=judgments or [], detail={'complete': True}, fields={},
                    listing_status=status, guard='2026-10-07', history_date='2026-10-06',
                    history_terminal=False)
        args.update(kw)
        return classify_endpoint(**args)

    def test_same_day_is_zero_time_event(self):
        self.assertEqual(self.call(['2026-10-06']), ('event', 1, '2026-10-06'))

    def test_dates_conflict_future_and_negative_not_events(self):
        self.assertEqual(self.call(['2026-10-08'])[0], 'future_judgment_date')
        self.assertEqual(self.call(['2026-10-05'])[0], 'judgment_before_registration')
        self.assertEqual(self.call(['2026-10-06', '2026-10-07'])[0], 'conflicting_judgment_dates')
        self.assertEqual(self.call(['2026-10-06'], registration_detail=['2026-10-04'])[0], 'registration_date_conflict')

    def test_missing_detail_and_terminal_never_censored(self):
        self.assertEqual(self.call(detail=None)[0], 'details_not_downloaded')
        self.assertEqual(self.call(status='Minutasi')[0], 'terminal_evidence_without_judgment_date')

    def test_legitimate_missing_judgment_tab_is_pending_not_censored(self):
        self.assertEqual(self.call(), ('pending_censor_cutoff_unverified', None, ''))

    def test_judgment_is_not_minutasi_or_notification(self):
        fields = {('show_putusan', 'Tanggal Putusan'): ['07 Januari 2026'],
                  ('show_putusan', 'Tanggal Minutasi'): ['08 Januari 2026'],
                  ('detail', 'Tanggal Putusan'): ['09 Januari 2026']}
        self.assertEqual(labelled_dates(fields, {'show_putusan'}, {'tanggal putusan'}), ['2026-01-07'])

    def test_future_history_and_schedule_not_cutoff(self):
        detail = {'fragments': [{'kind': 'show_riwayat_perkara', 'tables': [[
            {'cells': ['1', '06 Okt. 2026', 'Pendaftaran', 'Pendaftaran Perkara']},
            {'cells': ['2', '19 Okt. 2026', 'Persidangan', 'Sidang pertama']}]]}]}
        self.assertEqual(history_evidence(detail, '2026-10-07'), ('2026-10-06', False))
        self.assertIsNone(self.call(history_date='2026-10-06')[1])

    def test_numeric_and_named_dates_preserve_multiple_values(self):
        self.assertEqual(dates_in('06/10/2026; 2026-10-07; 08 Okt. 2026'),
                         ['2026-10-06', '2026-10-07', '2026-10-08'])

    def test_matrix_data_not_individual_wide_columns(self):
        detail = {'detail_tables': [[{'cells': ['1', 'person']},
                                   {'cells': ['06 Okt. 2026', 'judge']},
                                   {'cells': ['Tanggal Pendaftaran', '06 Okt. 2026']}]]}
        self.assertEqual(list(observed_fields(detail)), [('detail', 'Tanggal Pendaftaran')])


if __name__ == '__main__':
    unittest.main()
