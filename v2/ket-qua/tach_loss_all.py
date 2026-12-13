"""Per-run, identifier-based count reconciliation of every write run of Tables 3, 9, 11 and 13.

For each run the load generator writes the ids it got HTTP 2xx for (accepted-<run>.txt),
the ids it skipped because its pending queue was full (skipped-<run>.txt), and a summary
(run-<run>.properties: attempted, sent, http_2xx, http_failed, conflict, skipped).
The window is the ids above 30*rate and up to 90*rate. The stored count in the window is
the exact count from the analysis of each run (rows in PostgreSQL, documents in
Elasticsearch; one row or document per id, the id is a key).

Argument: if a run has no failed request (http_failed = 0, conflict = 0), every id that was
sent is in the accepted list. Only sent ids can reach the store, so the stored ids form a
subset of the accepted ids. If the stored count in the window equals the number of accepted
ids in the window, the two sets are equal: every accepted log was stored. The script checks
each step and writes tach-loss-all.csv."""
import csv, os, re, glob, statistics as st
from collections import defaultdict
K = os.path.dirname(os.path.abspath(__file__)); RUNS = os.path.join(K, '_runs')
V1 = os.path.join(K, '..', '..', 'ket-qua-cong-cu', '20261118-1300-day-du')

def lines(p): return [int(l) for l in open(p) if l.strip()]
def props(p): return dict(l.strip().split('=', 1) for l in open(p) if '=' in l)
def in_window(path):  # exact stored count written by the per-run analysis
    m = re.search(r'in window (\d+)', open(path).read()); return int(m.group(1))

def reconcile(table, system, rate, rid, stored, d, prefix=''):
    def f(kind, ext='txt'):
        q = os.path.join(d, f'{prefix}{kind}-{rid}.{ext}')
        return q if os.path.exists(q) else os.path.join(d, f'{kind}-{rid}.{ext}')
    p = props(f('run', 'properties')); acc = lines(f('accepted')); skp = lines(f('skipped'))
    lo, hi = 30 * rate, 90 * rate; exp = hi - lo
    aw = sum(lo < i <= hi for i in acc); sw = sum(lo < i <= hi for i in skp)
    checks = dict(no_failed=int(p['http_failed']) == 0 and int(p['conflict']) == 0,
                  accepted_file_matches=len(acc) == len(set(acc)) == int(p['http_2xx']),
                  skipped_file_matches=len(skp) == int(p['skipped']),
                  window_partition=aw + sw == exp,
                  stored_equals_accepted=stored == aw)
    return dict(table=table, system=system, rate=rate, run=rid, expected=exp, stored=stored,
                accepted_in_window=aw, skipped_in_window=sw, shortfall_pct=100 * (exp - stored) / exp,
                skipped_pct=100 * sw / exp, http_failed=p['http_failed'], conflict=p['conflict'],
                every_accepted_log_stored=all(checks.values()), **checks)

rows = []
for f, sysname in (('ket-qua-A.csv', None), ('ket-qua-B.csv', 'B')):          # Table 3
    for r in csv.DictReader(open(os.path.join(V1, f))):
        rows.append(reconcile('3', sysname or r['he_thong'], int(r['rate']), r['run_id'], int(r['da_luu']), os.path.join(V1, 'runs')))
for blk, sysname, pre in (('muc4', 'B2', ''), ('muc4-b1', 'B1', 'muc4-b1__')):  # Table 9
    for t in sorted(glob.glob(os.path.join(K, blk, 'ST-*-phan-tich.txt'))):
        rid = os.path.basename(t)[:-len('-phan-tich.txt')]
        rows.append(reconcile('9', sysname, int(rid.split('-')[1]), rid, in_window(t), RUNS, pre))
a2 = {}                                                                         # exact A2 counts
for m in glob.glob(os.path.join(K, 'muc6', 'a2-v*', 'metrics.csv')) + [os.path.join(K, 'muc7', 'tran-a2', 'metrics.csv')]:
    for r in csv.DictReader(open(m)): a2[r['run_id']] = int(r['da_luu'])
DISCARDED = {'b2-v1-loi-0log'}  # block discarded in Section 5.10 (Connect read from an old offset); it reused run ids r1, r2
def b_source(blocks, rid):
    """the one completed, non-discarded block that holds the analysis of this run"""
    found = [p for p in glob.glob(os.path.join(K, blocks, f'{rid}-phan-tich.txt'))
             if os.path.exists(os.path.join(os.path.dirname(p), '.done')) and os.path.basename(os.path.dirname(p)) not in DISCARDED]
    assert len(found) == 1, (rid, found)
    return found[0]
for f, tab, blocks in (('muc6/tong-hop.csv', '11', 'muc6/b?-v*'), ('muc7/tong-hop-tran.csv', '13', 'muc7/tran-b?')):  # Tables 11, 13
    for r in csv.DictReader(open(os.path.join(K, f))):
        rid, rate = r['run'], int(r['rate'])
        stored = a2[rid] if r['system'] == 'A2' else in_window(b_source(blocks, rid))
        rows.append(reconcile(tab, r['system'], rate, rid, stored, RUNS))
with open(os.path.join(K, 'tach-loss-all.csv'), 'w', newline='') as fo:
    w = csv.DictWriter(fo, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
g = defaultdict(list)
for x in rows: g[(x['table'], x['system'], x['rate'])].append(x)
print('runs', len(rows), '| every accepted log stored in all runs:', all(x['every_accepted_log_stored'] for x in rows))
for k in ('no_failed', 'accepted_file_matches', 'skipped_file_matches', 'window_partition', 'stored_equals_accepted'):
    bad = [x['run'] for x in rows if not x[k]]; print(k, 'failed in', len(bad), bad[:5])
print('max |shortfall - skipped| (percentage points):', max(abs(x['shortfall_pct'] - x['skipped_pct']) for x in rows))
