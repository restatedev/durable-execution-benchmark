"""Measured step executions per second during S and F runs, from the app pods' step counter.

usage: python3 -I stepseries.py <data.json> <steps dir> <test> [<test> ...]      e.g. ... s3 s4 f2a
       [--context <kubectl context>] [--prometheus <namespace>/<service>:<port>]

Every app process counts the steps it executes, re-executions included (bench_step_executions_total on the metrics
port), and Prometheus scrapes the app pods. For each run of the named tests in <data.json> (from extract.py; it needs
the runs' t0), this asks the in-cluster Prometheus, through the Kubernetes API server's service proxy, for

    sum(rate(bench_step_executions_total{namespace="<stack>-app"}[30s]))

every 10 s over the run, and writes <steps dir>/<stack>-<profile>-<test>.json; each row is [seconds from the run's t0
to the middle of the 30 s window, steps/s]. Run extract.py again with --steps <steps dir> to attach them. Prometheus
keeps its data for a limited time (its retention), so take the series while it still has the runs.
"""
import argparse, json, os, subprocess, urllib.parse

ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
ap.add_argument('data')
ap.add_argument('out')
ap.add_argument('tests', nargs='+')
ap.add_argument('--context', help='kubectl context (default: the current one)')
ap.add_argument('--prometheus', default='monitoring/prometheus-operated:9090', help='namespace/service:port')
A = ap.parse_args()
ns, rest = A.prometheus.split('/', 1)
svc, port = rest.split(':')
PROXY = f'/api/v1/namespaces/{ns}/services/http:{svc}:{port}/proxy/api/v1/query_range'
WIN, STEP = 30, 10
d = json.load(open(A.data))
os.makedirs(A.out, exist_ok=True)
for test in A.tests:
    for stack, per in d['sf'].get(test, {}).items():
        for prof, run in per.items():
            if not isinstance(run, dict) or 't0' not in run or 'rows' not in run:
                continue
            t0 = run['t0']
            start = int(t0 + run['phases'][0]['start'])
            end = int(t0 + run['rows'][-1][0] + run['step'] + WIN)
            q = f'sum(rate(bench_step_executions_total{{namespace="{stack}-app"}}[{WIN}s]))'
            url = PROXY + '?' + urllib.parse.urlencode({'query': q, 'start': start, 'end': end, 'step': STEP})
            cmd = ['kubectl'] + (['--context', A.context] if A.context else []) + ['get', '--raw', url]
            res = json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True).stdout)
            vals = res['data']['result'][0]['values'] if res['data']['result'] else []
            rows = [[round(float(ts) - WIN / 2 - t0, 1), round(float(v), 1)] for ts, v in vals]
            out = os.path.join(A.out, f'{stack}-{prof}-{test}.json')
            with open(out, 'w') as f:
                json.dump({'query': q, 'step_s': STEP, 'window_s': WIN, 't0': t0,
                           'note': 'row: [seconds from t0 to the middle of the rate window, step executions per second]',
                           'rows': rows}, f, separators=(',', ':'))
            print(out, len(rows), 'points, max', max((v for _, v in rows), default=None))
