"""Build the report page: one self-contained HTML file with its data, CSS and scripts inlined.

usage: python3 -I build.py <data.json> <out.html> [--notes notes.json]

<data.json> comes from extract.py. --notes is optional: the page's prose that changes from one set of results to the
next (title, notes under each chart, why a system has no run); see SKILL.md for its keys. The page loads only its
fonts from outside (Google Fonts); everything else is in the file.
"""
import argparse, html, json, os, sys

PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'page')
NOTE_KEYS = {'page', 'perf', 'workloads', 'tests', 'missing', 'variants', 'failover', 'ladder'}

ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
ap.add_argument('data')
ap.add_argument('out')
ap.add_argument('--notes')
A = ap.parse_args()

read = lambda name: open(os.path.join(PAGE, name), encoding='utf-8').read()
data = open(A.data, encoding='utf-8').read()
json.loads(data)
notes = open(A.notes, encoding='utf-8').read() if A.notes else '{}'
nj = json.loads(notes)
unknown = set(nj) - NOTE_KEYS
if unknown:
    sys.exit(f'notes: unknown keys {sorted(unknown)}; known: {sorted(NOTE_KEYS)}')
for name, txt in (('data', data), ('notes', notes)):
    if '</script' in txt.lower():
        sys.exit(f'{name} contains "</script", which would end the page\'s script element')

js = '(() => {\n"use strict";\n' + read('config.js') + '\n' + read('charts.js') + '\n' + read('report.js') + '\n})();'
title = (nj.get('page') or {}).get('title') or 'Durable Execution Benchmark'
page = (read('report.html')
        .replace('__TITLE__', html.escape(title))
        .replace('/*__CSS__*/', read('report.css'))
        .replace('/*__DATA__*/', data)
        .replace('/*__NOTES__*/', notes)
        .replace('/*__JS__*/', js))
with open(A.out, 'w', encoding='utf-8') as f:
    f.write(page)
print('built', A.out, len(page), 'characters', file=sys.stderr)
