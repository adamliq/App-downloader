import csv
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, '..', 'tools'))

import mock_splunkd  # noqa: E402
import splunk_export  # noqa: E402

EXTRAS = ['verify.ps1', 'verify.sh', 'sha256.txt', 'summary.txt']

csv.field_size_limit(1 << 30)


class CliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = mock_splunkd.serve()
        cls.url = 'http://127.0.0.1:%d' % cls.srv.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def setUp(self):
        self.out = tempfile.mkdtemp()
        mock_splunkd.STATE.fail_export_once.clear()

    def tearDown(self):
        shutil.rmtree(self.out, ignore_errors=True)

    def run_cli(self, *extra):
        args = ['--url', self.url, '--token', 't', '--search', 'index=main', '--out', self.out] + list(extra)
        with redirect_stderr(io.StringIO()) as err:
            rc = splunk_export.main(args)
        return rc, err.getvalue()

    def manifest(self):
        with open(os.path.join(self.out, 'manifest.json')) as f:
            return json.load(f)

    def read_file(self, name):
        with open(os.path.join(self.out, name), 'rb') as f:
            data = f.read()
        return gzip.decompress(data) if name.endswith('.gz') else data

    def all_parts(self, m):
        return [p for s in m['slices'] for p in s['parts']]

    def test_tsv_bom_epoch_and_extra_files(self):
        rc, err = self.run_cli('--earliest', '1699992800', '--latest', '1700000000', '--slice', '1h', '--format', 'tsv', '--bom',
                               '--time-format', 'epoch', '--fields', '_time,seq,mv,_raw', '--no-gzip')
        self.assertEqual(rc, 0, err)
        m = self.manifest()
        parts = self.all_parts(m)
        self.assertTrue(all(p['file'].endswith('.tsv') for p in parts))
        data = self.read_file(parts[0]['file'])
        self.assertTrue(data.startswith(b'\xef\xbb\xbf_time\tseq\tmv\t_raw\n'))
        lines = data[3:].decode().rstrip('\n').split('\n')
        for line in lines[1:]:
            cells = line.split('\t')
            self.assertEqual(len(cells), 4, line)
            self.assertRegex(cells[0], r'^1699\d{6}\.\d{3}$')
            self.assertIn('\\n', cells[2])   # multivalue: newline written as \n
        self.assertEqual(sum(p['rows'] for p in parts), 720)
        # sha256sum -c accepts the checksum file; the sh script passes, then catches a damaged file.
        self.assertEqual(subprocess.run(['sha256sum', '-c', '--quiet', 'sha256.txt'], cwd=self.out).returncode, 0)
        r = subprocess.run(['sh', 'verify.sh'], cwd=self.out, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn('RESULT: OK', r.stdout)
        with open(os.path.join(self.out, 'summary.txt')) as f:
            summary = f.read()
        self.assertIn('Exported by:   tester', summary)
        self.assertIn('Rows:          720', summary)
        self.assertIn('Format:        tsv, UTF-8 byte order mark, _time in epoch seconds', summary)
        with open(os.path.join(self.out, parts[0]['file']), 'ab') as f:
            f.write(b'x')
        self.assertEqual(subprocess.run(['sh', 'verify.sh'], cwd=self.out, capture_output=True).returncode, 1)
        # verify --rows counts TSV rows (header and byte order mark excluded).
        with open(os.path.join(self.out, parts[0]['file']), 'rb+') as f:
            f.truncate(parts[0]['bytes'])
        with redirect_stdout(io.StringIO()):
            self.assertEqual(splunk_export.main(['verify', self.out, '--rows']), 0)

    def test_csv_gzip_split(self):
        rc, err = self.run_cli('--earliest', '-6h', '--slice', '1h', '--parallel', '3', '--split-rows', '100')
        self.assertEqual(rc, 0, err)
        m = self.manifest()
        self.assertTrue(m['complete'])
        self.assertEqual(len(m['slices']), 6)
        self.assertEqual(m['rows'], 6 * 360)
        parts = self.all_parts(m)
        self.assertEqual(len(parts), 6 * 4)  # 360 rows per slice / 100 per file
        self.assertEqual(sorted(os.listdir(self.out)), sorted([p['file'] for p in parts] + ['manifest.json'] + EXTRAS))
        # The PowerShell verify script lists every file with its size and hash as they are on disk.
        with open(os.path.join(self.out, 'verify.ps1'), newline='') as f:
            ps = f.read()
        listed = [l.split('\t') for l in ps.split("$list = @'\r\n")[1].split("\r\n'@")[0].split('\r\n')]
        self.assertEqual(sorted(l[0] for l in listed), sorted(p['file'] for p in parts))
        for name, size, sha, rows in listed:
            with open(os.path.join(self.out, name), 'rb') as f:
                data = f.read()
            self.assertEqual((int(size), sha), (len(data), hashlib.sha256(data).hexdigest()))
        self.assertEqual(sum(int(l[3]) for l in listed), m['rows'])
        seqs = []
        for p in parts:
            with open(os.path.join(self.out, p['file']), 'rb') as f:
                self.assertEqual(hashlib.sha256(f.read()).hexdigest(), p['sha256'])
            rows = list(csv.DictReader(io.StringIO(self.read_file(p['file']).decode())))
            self.assertEqual(len(rows), p['rows'])
            self.assertEqual(list(rows[0].keys())[0], '_time')
            self.assertEqual(list(rows[0].keys())[-1], '_raw')
            self.assertNotIn('_bkt', rows[0])
            for r in rows:
                n = int(r['seq'])
                self.assertEqual(r['_raw'], mock_splunkd.make_event(n * 10)['_raw'])
                self.assertEqual(r['mv'], 'a%d\nb%d' % (n % 5, n % 7))
                seqs.append(n)
        self.assertEqual(len(seqs), len(set(seqs)))

    def test_jsonl_fields_no_gzip(self):
        rc, err = self.run_cli('--earliest', '-2h', '--slice', '0', '--format', 'jsonl', '--no-gzip',
                               '--fields', 'seq,host,mv,_si')
        self.assertEqual(rc, 0, err)
        m = self.manifest()
        self.assertEqual(m['rows'], 720)
        (p,) = self.all_parts(m)
        self.assertTrue(p['file'].endswith('.jsonl'))
        lines = self.read_file(p['file']).decode().splitlines()
        first = json.loads(lines[0])
        self.assertEqual(list(first.keys()), ['seq', 'host', 'mv', '_si'])
        self.assertIsInstance(first['mv'], list)

    def test_split_by_size(self):
        rc, err = self.run_cli('--earliest', '-1h', '--slice', '0', '--split-size', '20KB', '--no-gzip')
        self.assertEqual(rc, 0, err)
        parts = self.all_parts(self.manifest())
        self.assertGreaterEqual(len(parts), 3)
        for p in parts:
            self.assertLessEqual(os.path.getsize(os.path.join(self.out, p['file'])), 20 * 1024)
        self.assertEqual(sum(p['rows'] for p in parts), 360)

    def test_dropped_stream_is_retried(self):
        lo = mock_splunkd.STATE.now - 3 * 3600
        mock_splunkd.STATE.fail_export_once.add(lo + 3600)  # slice 2 drops mid-stream once
        rc, err = self.run_cli('--earliest', '-3h', '--slice', '1h', '--retries', '2')
        self.assertEqual(rc, 0, err)
        self.assertIn('retrying', err)
        m = self.manifest()
        self.assertEqual(m['rows'], 3 * 360)
        self.assertEqual(sorted(os.listdir(self.out)), sorted([p['file'] for p in self.all_parts(m)] + ['manifest.json'] + EXTRAS))

    def test_resume_after_failure(self):
        lo = mock_splunkd.STATE.now - 3 * 3600
        mock_splunkd.STATE.fail_export_once.add(lo + 3600)
        rc, err = self.run_cli('--earliest', '-3h', '--slice', '1h', '--retries', '0')
        self.assertEqual(rc, 2, err)
        m = self.manifest()
        self.assertFalse(m['complete'])
        self.assertEqual([s['status'] for s in m['slices']], ['done', 'failed', 'done'])
        self.assertFalse(any(n.startswith('export_s00002') for n in os.listdir(self.out)))
        # Same command again resumes and only re-runs slice 2.
        before = len(mock_splunkd.STATE.requests)
        rc, err = self.run_cli('--earliest', '-3h', '--slice', '1h', '--retries', '0')
        self.assertEqual(rc, 0, err)
        exports = [r for r in mock_splunkd.STATE.requests[before:] if 'export' in r[1]]
        self.assertEqual(len(exports), 1)
        m = self.manifest()
        self.assertTrue(m['complete'])
        self.assertEqual(m['rows'], 3 * 360)

    def test_settings_mismatch_refused(self):
        self.assertEqual(self.run_cli('--earliest', '-1h')[0], 0)
        with self.assertRaises(SystemExit) as cm:
            self.run_cli('--earliest', '-1h', '--format', 'jsonl')
        self.assertIn('different settings', str(cm.exception))
        rc, _ = self.run_cli('--earliest', '-1h', '--format', 'jsonl', '--restart')
        self.assertEqual(rc, 0)
        self.assertTrue(all('.jsonl' in n or n in ['manifest.json'] + EXTRAS for n in os.listdir(self.out)))

    def test_schema_growth_rolls_csv_part(self):
        # Header from the first row only. The newest event in the last hour has
        # seq 169999999 (n % 5 == 4), so it has no 'sparse' field.
        rc, err = self.run_cli('--earliest', '-1h', '--slice', '0', '--no-gzip', '--schema-lookahead', '1')
        self.assertEqual(rc, 0, err)
        parts = self.all_parts(self.manifest())
        self.assertEqual(len(parts), 2)
        rows = []
        for p in parts:
            rows += list(csv.DictReader(io.StringIO(self.read_file(p['file']).decode())))
        self.assertEqual(len(rows), 360)
        self.assertTrue(any(r.get('sparse') for r in rows))

    def test_dry_run(self):
        args = ['--url', self.url, '--token', 't', '--search', 'x', '--out', self.out, '--earliest', '-1d', '--slice', '6h', '--dry-run']
        out = io.StringIO()
        from contextlib import redirect_stdout
        with redirect_stdout(out), redirect_stderr(io.StringIO()):
            self.assertEqual(splunk_export.main(args), 0)
        self.assertEqual(len(out.getvalue().strip().splitlines()), 4)


class UnitTest(unittest.TestCase):
    def test_parsers(self):
        self.assertEqual(splunk_export.parse_duration('90m'), 5400)
        self.assertEqual(splunk_export.parse_duration('1d'), 86400)
        self.assertEqual(splunk_export.parse_size('1.5GB'), int(1.5 * 1024 ** 3))
        self.assertEqual(splunk_export.normalize_search('index=a'), 'search index=a')
        self.assertEqual(splunk_export.normalize_search('| tstats count'), '| tstats count')

    def test_csv_line_round_trips(self):
        import random
        rnd = random.Random(7)
        alphabet = ['a', 'Z', '0', ' ', ',', '"', '\n', '\r', '\t', "'", '=', '\u00e9', '\U0001F600', '\\', ';']
        rows = [[''], ['', ''], [' x '], ['"'], ['a,b', 'c"d', 'e\r\nf'], [None, 5, 1.5, ['m1', 'm2'], []]]
        for _ in range(3000):
            rows.append([''.join(rnd.choice(alphabet) for _ in range(rnd.randint(0, 12))) for _ in range(rnd.randint(1, 6))])
        text = ''.join(splunk_export.csv_line(r) for r in rows)
        parsed = list(csv.reader(io.StringIO(text, newline='')))
        want = [['' if v is None else '\n'.join(v) if isinstance(v, list) else str(v) for v in r] for r in rows]
        self.assertEqual(parsed, want)

    def test_json_stream_concatenated(self):
        data = b'{"a":1}{"b":2}\n {"c":[1,2]}\n'
        got = list(splunk_export.iter_json_stream(io.BytesIO(data), chunk_size=3))
        self.assertEqual(got, [{'a': 1}, {'b': 2}, {'c': [1, 2]}])

    def test_json_stream_truncated(self):
        with self.assertRaises(splunk_export.SplunkError):
            list(splunk_export.iter_json_stream(io.BytesIO(b'{"a":1}{"b":')))



class WaitTests(unittest.TestCase):
    def test_busy_and_outage_wait_by_time_not_tries(self):
        E = splunk_export.SplunkError
        st = {}
        busy = E('HTTP 503', retryable=True, busy=True)
        self.assertEqual([splunk_export.wait_for(busy, st, 1) for _ in range(6)], [2, 4, 8, 16, 30, 30])
        st['busy_since'] -= splunk_export.BUSY_PATIENCE + 1
        self.assertIsNone(splunk_export.wait_for(busy, st, 1))
        st = {}
        plain = E('HTTP 500', retryable=True)
        self.assertEqual([splunk_export.wait_for(plain, st, 2) for _ in range(3)], [2, 4, None])
        self.assertEqual(splunk_export.wait_for(E('HTTP 429', retryable=True, retry_after=45), {}, 2), 45)
        self.assertEqual(splunk_export.wait_for(E('HTTP 429', retryable=True, retry_after=9999), {}, 2), splunk_export.RETRY_AFTER_MAX)
        self.assertIsNone(splunk_export.wait_for(E('HTTP 400'), {}, 5))

    def test_html_is_stripped_from_error_text(self):
        self.assertEqual(splunk_export.plain_text('<html><head><style>b{}</style><title>503 Down</title></head>\n<body><h1>Try later</h1></body></html>'),
                         '503 Down Try later')

if __name__ == '__main__':
    unittest.main()
