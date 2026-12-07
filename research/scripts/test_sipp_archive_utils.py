"""Offline parser contracts needed by Go-archive ETL after collector retirement."""
import unittest

from sipp_archive_utils import ArchiveStop, digest, parse_date, parse_listing, visible_fragments


class ArchiveUtilityTests(unittest.TestCase):
    def test_indonesian_dates_and_invalid_calendar_days(self):
        self.assertEqual(parse_date('Senin, 7 Okt. 2026'), '2026-10-07')
        self.assertEqual(parse_date('29 Februari 2024'), '2024-02-29')
        self.assertIsNone(parse_date('29 Februari 2025'))
        self.assertIsNone(parse_date('unknown'))

    def test_listing_identity_preserves_scope_and_deduplicates(self):
        row = '<tr><td>1</td><td>17/Pid.B/2026/PN X</td><td>7 Oktober 2026</td><td>Pidana</td><td>hidden</td><td>Persidangan</td><td>0</td><td><a href="show_detil/17">Detail</a></td></tr>'
        parsed = parse_listing('<table>' + row + row + '</table>', 'court-key', 'https://example.invalid/sipp/')
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]['case_id'], digest('court-key\0' + '17/Pid.B/2026/PN X'))
        self.assertEqual(parsed[0]['classification'], 'Pidana')
        self.assertEqual(parsed[0]['register_date'], '2026-10-07')
        self.assertEqual(parsed[0]['detail_url'], 'https://example.invalid/sipp/show_detil/17')
        self.assertEqual(len(parsed[0]['source_cells']), 8)

    def test_missing_case_number_is_rejected(self):
        with self.assertRaises(ArchiveStop):
            parse_listing('<table><tr><td>1</td><td></td><td><a href="show_detil/17">Detail</a></td></tr></table>', 'court', 'https://example.invalid/')

    def test_fragment_inventory_requires_visible_tab_and_read_only_route(self):
        html = """<a href="#tabs-1">Decision</a>
        <script>$('#tabs-1').load('show_putusan/17');
        $('#tabs-hidden').load('show_biaya_perkara/17');
        $('#tabs-1').load('show_detil/17');</script>"""
        self.assertEqual(visible_fragments(html, 'https://example.invalid/sipp/'), [
            {'tab_id': '#tabs-1', 'kind': 'show_putusan', 'url': 'https://example.invalid/sipp/show_putusan/17'}])


if __name__ == '__main__':
    unittest.main()
