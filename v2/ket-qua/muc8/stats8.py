"""Muc 8: kiem dinh tren HDFS khong lap va so voi muc 6 (Apache lap), cung cach voi muc6/stats6.py.
Moi lan chay la mot quan sat. Mann-Whitney hai phia, Holm trong tung ho. Phan so sanh hai bo du lieu la phan tich bo sung.
  cd v2\\ket-qua\\muc8 && python stats8.py"""
import os, numpy as np, pandas as pd
from scipy.stats import mannwhitneyu
H = os.path.dirname(os.path.abspath(__file__))
h = pd.read_csv(os.path.join(H, 'tong-hop.csv'))
a = pd.read_csv(os.path.join(H, '..', 'muc6', 'tong-hop-duoi.csv'))   # muc 6 co p99, max
a = a.rename(columns={'mx': 'max_ms', 'p99': 'p99_ms'})
def cliff(x, y):
    x, y = np.array(x), np.array(y); return (np.sum(x[:, None] > y[None, :]) - np.sum(x[:, None] < y[None, :])) / (len(x) * len(y))
def holm(ps):
    o = np.argsort(ps); m = len(ps); adj = np.empty(m); run = 0
    for k, i in enumerate(o): run = max(run, (m - k) * ps[i]); adj[i] = min(1, run)
    return adj
cols = ['loss_pct', 'stored_per_s', 'p50_ms', 'p95_ms', 'p99_ms']
print('=== trung vi, HDFS (muc 8) | Apache (muc 6) ===')
summ = []
for rate in (5000, 6000, 7000):
    for s in ('A2', 'B1', 'B2'):
        dh = h[(h.system == s) & (h.rate == rate)]; da = a[(a.system == s) & (a.rate == rate)]
        row = dict(rate=rate, system=s, n=len(dh))
        for c in cols: row[c + '_hdfs'] = dh[c].median(); row[c + '_apache'] = da[c].median()
        row['skipped_hdfs'] = dh.skipped.median(); row['skipped_apache'] = da.skipped.median()
        summ.append(row)
S = pd.DataFrame(summ); pd.set_option('display.width', 250); pd.set_option('display.float_format', lambda v: f'{v:.4g}')
print(S.to_string(index=False)); S.to_csv(os.path.join(H, 'tom-tat-8.csv'), index=False)
res = []
for rate in (5000, 6000, 7000):
    for x_, y_ in (('A2', 'B1'), ('A2', 'B2'), ('B1', 'B2')):
        for c in ('loss_pct', 'p50_ms', 'p95_ms', 'p99_ms'):
            x = h[(h.system == x_) & (h.rate == rate)][c]; y = h[(h.system == y_) & (h.rate == rate)][c]
            res.append(dict(family='HDFS ' + c, rate=rate, pair=f'{x_} vs {y_}', p=mannwhitneyu(x, y, alternative='two-sided').pvalue, cliff=cliff(x, y)))
    for s in ('A2', 'B1', 'B2'):
        for c in ('stored_per_s', 'loss_pct', 'p50_ms', 'p95_ms'):
            x = h[(h.system == s) & (h.rate == rate)][c]; y = a[(a.system == s) & (a.rate == rate)][c]
            res.append(dict(family='HDFS vs Apache ' + c, rate=rate, pair=s, p=mannwhitneyu(x, y, alternative='two-sided').pvalue, cliff=cliff(x, y), med_hdfs=x.median(), med_apache=y.median()))
r = pd.DataFrame(res)
for fam, g in r.groupby('family'): r.loc[g.index, 'p_holm'] = holm(g.p.values)
print(r.to_string(index=False)); r.to_csv(os.path.join(H, 'stats8.csv'), index=False)
