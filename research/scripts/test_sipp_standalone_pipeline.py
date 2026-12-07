"""Export a synthetic archive with only the files available in a Git clone."""
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from sipp_process_tables import KINDS
from pipeline_fixture import create_fixture


class StandalonePipelineTests(unittest.TestCase):
    def test_isolated_clone_default_references_and_repeat_export(self):
        root = Path(__file__).resolve().parents[2]
        scratch = root / 'research' / '.tmp'
        scratch.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=scratch) as temporary:
            directory = Path(temporary)
            clone = directory / 'arbitrary clone location'
            scripts = clone / 'research' / 'scripts'
            scripts.mkdir(parents=True)
            for path in (root / 'research' / 'scripts').glob('*.py'):
                shutil.copy2(path, scripts / path.name)
            shutil.copytree(root / 'research' / 'reference', clone / 'research' / 'reference')
            fixture = create_fixture(directory / 'existing worker')
            base = Path(fixture['base'])
            exports = directory / 'exports'
            exports.mkdir()
            database = exports / 'sipp_process.sqlite'

            def run(script, *arguments):
                result = subprocess.run([sys.executable, str(scripts / script), *map(str, arguments)],
                                        cwd=directory, capture_output=True, text=True, timeout=60)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

            for _ in range(2):
                run('export_sipp_process_tables.py', '--archive', base, '--database', database,
                    '--workers', '2', '--no-csv')
                run('sipp_clean_case_export.py', '--archive', base, '--database', database, '--workers', '2')
                run('validate_clean_sipp_sqlite.py', database, '--output', exports / 'schema.json')
                run('verify_sipp_process_completion.py', '--base', base, '--database', database,
                    '--verify-objects', '--output', exports / 'completion.json')
            schema = json.loads((exports / 'schema.json').read_text(encoding='utf-8'))
            self.assertEqual(schema['notebook_case_columns'], 90)
            self.assertEqual(schema['clean_case_columns'], 158)
            self.assertEqual(schema['rows']['cases_clean'], 3)
            self.assertEqual(schema['rows']['court_metadata'], 928)
            completion = json.loads((exports / 'completion.json').read_text(encoding='utf-8'))
            self.assertTrue(completion['coverage_complete'])
            self.assertEqual(completion['verified_covered_cases'], 3)
            with closing(sqlite3.connect(database)) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM cases').fetchone()[0], 3)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM source_status').fetchone()[0], 3 * len(KINDS))


if __name__ == '__main__':
    unittest.main()
