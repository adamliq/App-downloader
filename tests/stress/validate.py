"""Check an export written by the Large Export engine against the mock's data.

Every expected event must appear exactly once, every value must round-trip
exactly, and no unexpected rows may exist.

usage: validate.py SPEC_JSON
  spec: {dir, prefix, format, opts, earliest, latest, dropInternal, fieldList,
         maxBytes, maxRows, allowMissing}
Prints a JSON report; exit code 1 on any failure.
"""
import csv
import gzip
import io
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import mock_splunkd  # noqa: E402

csv.field_size_limit(1 << 30)


def main():
    spec = json.loads(sys.argv[1])
    opts = dict(mock_splunkd.DEFAULT_OPTS)
    opts.update(spec.get('opts') or {})
    expected = {}
    for t in mock_splunkd.event_times(spec['earliest'], spec['latest'], opts):
        ev = mock_splunkd.make_event(t, opts)
        expected[ev['seq']] = ev
    drop = spec.get('dropInternal', True)
    fixed = spec.get('fieldList') or None

    def keep(k):
        return not (drop and k.startswith('_') and k not in ('_time', '_raw'))

    with open(os.path.join(spec['dir'], spec['prefix'] + '_manifest.json')) as f:
        manifest = json.load(f)
    errors = []
    seen = {}
    leftovers = [n for n in os.listdir(spec['dir']) if n.endswith('.crswap')]
    if leftovers:
        errors.append('uncommitted swap files left behind: %s' % leftovers[:5])
    listed = [p['file'] for p in manifest['parts']]
    on_disk = sorted(n for n in os.listdir(spec['dir']) if n.startswith(spec['prefix'] + '_part') and not n.endswith('.crswap'))
    if sorted(listed) != on_disk:
        errors.append('manifest parts %d != files on disk %d (extra: %s, missing: %s)' % (
            len(listed), len(on_disk), sorted(set(on_disk) - set(listed))[:5], sorted(set(listed) - set(on_disk))[:5]))
    max_part_bytes = 0
    for part in manifest['parts']:
        path = os.path.join(spec['dir'], part['file'])
        with open(path, 'rb') as f:
            data = f.read()
        if part['file'].endswith('.gz'):
            data = gzip.decompress(data)
        if len(data) != part['bytes_uncompressed']:
            errors.append('%s: %d bytes but manifest says %d' % (part['file'], len(data), part['bytes_uncompressed']))
        max_part_bytes = max(max_part_bytes, len(data))
        if spec.get('maxBytes') and len(data) > spec['maxBytes'] and part['rows'] > 1:
            errors.append('%s: %d bytes exceeds split size %d with %d rows' % (part['file'], len(data), spec['maxBytes'], part['rows']))
        if spec.get('maxRows') and part['rows'] > spec['maxRows']:
            errors.append('%s: %d rows exceeds %d' % (part['file'], part['rows'], spec['maxRows']))
        text = data.decode('utf-8')
        if spec['format'] == 'csv':
            rows = list(csv.DictReader(io.StringIO(text, newline='')))
        else:
            rows = [json.loads(line) for line in text.split('\n') if line]
        if len(rows) != part['rows']:
            errors.append('%s: %d rows but manifest says %d' % (part['file'], len(rows), part['rows']))
        for r in rows:
            seq = r.get('seq')
            if seq is None:
                errors.append('%s: row without seq' % part['file'])
                continue
            seen[seq] = seen.get(seq, 0) + 1
            ev = expected.get(seq)
            if ev is None:
                errors.append('%s: unexpected seq %s' % (part['file'], seq))
                continue
            if spec['format'] == 'csv':
                for k, v in r.items():
                    want = ev.get(k)
                    want = '' if want is None else ('\n'.join(want) if isinstance(want, list) else want)
                    if v != want:
                        errors.append('%s seq %s field %s: %r != %r' % (part['file'], seq, k, v[:80], want[:80]))
                cols = set(r.keys())
                for k in (fixed or [k for k in ev if keep(k)]):
                    if k not in cols and k in ev:
                        errors.append('%s seq %s: column %s missing' % (part['file'], seq, k))
            else:
                if fixed:
                    want = {k: ev[k] for k in fixed if k in ev}
                else:
                    want = {k: v for k, v in ev.items() if keep(k)}
                if r != want:
                    diff = sorted(k for k in set(r) | set(want) if r.get(k) != want.get(k))
                    errors.append('%s seq %s: object mismatch in %s' % (part['file'], seq, diff[:5]))
            if len(errors) > 50:
                break
    dups = [s for s, c in seen.items() if c > 1]
    missing = [s for s in expected if s not in seen]
    if dups:
        errors.append('%d duplicated rows, e.g. %s' % (len(dups), dups[:5]))
    if missing and not spec.get('allowMissing'):
        errors.append('%d missing rows, e.g. %s' % (len(missing), missing[:5]))
    if manifest['rows'] != sum(seen.values()):
        errors.append('manifest rows %d != rows found %d' % (manifest['rows'], sum(seen.values())))
    report = {'ok': not errors, 'expected': len(expected), 'found': sum(seen.values()), 'missing': len(missing),
              'duplicates': len(dups), 'files': len(listed), 'max_part_bytes': max_part_bytes,
              'warnings': len(manifest['warnings']), 'errors': errors[:20]}
    print(json.dumps(report))
    sys.exit(0 if not errors else 1)


if __name__ == '__main__':
    main()
