"""Split the loss of Tables 3, 9, 11 and 13 into: logs the load generator never sent
(skipped), requests that failed, and accepted logs that were not stored. Counts only
log ids in the window (30*rate, 90*rate] from the per-run id lists
(accepted-/failed-/skipped-<run_id>.txt). Writes tach-loss-all.csv next to this file."""
import csv, os, re, glob, statistics as st
from collections import defaultdict
K = os.path.dirname(os.path.abspath(__file__)); RUNS = os.path.join(K, '_runs')
V1 = os.path.join(K, '..', '..', 'ket-qua-cong-cu', '20261118-1300-day-du')
def ids(path, lo, hi):
    if not os.path.exists(path): return None
    with open(path) as f: return sum(1 for l in f if l.strip() and lo < int(l) <= hi)
def split(table, system, rate, rid, stored, d, prefix=''):
    exp, lo, hi = 60 * rate, 30 * rate, 90 * rate
    def p(kind):
        q = os.path.join(d, f'{prefix}{kind}-{rid}.txt')
        return q if os.path.exists(q) else os.path.join(d, f'{kind}-{rid}.txt')
    sk, fa, ac = ids(p('skipped'), lo, hi), ids(p('failed'), lo, hi) or 0, ids(p('accepted'), lo, hi)
    return dict(table=table, system=system, rate=rate, run=rid, expected=exp, stored=stored,
                loss_pct=100 * (exp - stored) / exp, unsent_pct=100 * sk / exp, failed=fa,
                accepted=ac, accepted_not_stored=ac - stored, unaccounted=exp - sk - fa - ac)
rows = []
for f, sysname in (('ket-qua-A.csv', None), ('ket-qua-B.csv', 'B')):
    for r in csv.DictReader(open(os.path.join(V1, f))):
        rows.append(split('3', sysname or r['he_thong'], int(r['rate']), r['run_id'], int(r['da_luu']), os.path.join(V1, 'runs')))
for blk, sysname, pre in (('muc4', 'B2', ''), ('muc4-b1', 'B1', 'muc4-b1__')):
    for t in sorted(glob.glob(os.path.join(K, blk, 'ST-*-phan-tich.txt'))):
        rid = os.path.basename(t)[:-len('-phan-tich.txt')]
        m = re.search(r'e2e_stored\s+n=\s*(\d+)', open(t).read())
        if not m: continue
        rows.append(split('9', sysname, int(rid.split('-')[1]), rid, int(m.group(1)), RUNS, pre))
for f, tab in (('muc6/tong-hop.csv', '11'), ('muc7/tong-hop-tran.csv', '13')):
    for r in csv.DictReader(open(os.path.join(K, f))):
        rate = int(r['rate'])
        rows.append(split(tab, r['system'], rate, r['run'], round((1 - float(r['loss_pct']) / 100) * 60 * rate), RUNS))
with open(os.path.join(K, 'tach-loss-all.csv'), 'w', newline='') as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
g = defaultdict(list)
for x in rows: g[(x['table'], x['system'], x['rate'])].append(x)
print('table system rate n | loss% mean | unsent% mean | failed max | acc-not-stored max | unaccounted max')
for k in sorted(g, key=lambda k: (int(k[0]), k[2], k[1])):
    v = g[k]
    print(k, len(v), '%.2f' % st.mean(x['loss_pct'] for x in v), '%.2f' % st.mean(x['unsent_pct'] for x in v),
          max(x['failed'] for x in v), max(x['accepted_not_stored'] for x in v), max(abs(x['unaccounted']) for x in v))
