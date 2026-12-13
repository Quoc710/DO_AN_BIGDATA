import pandas as pd, numpy as np, itertools
from scipy.stats import mannwhitneyu
df = pd.read_csv('tong-hop.csv')
rng = np.random.default_rng(1)
def cliff(x, y):
    x, y = np.array(x), np.array(y)
    return (np.sum(x[:, None] > y[None, :]) - np.sum(x[:, None] < y[None, :])) / (len(x) * len(y))
def boot(x, y, n=5000):
    x, y = np.array(x), np.array(y)
    d = [np.median(rng.choice(x, len(x))) - np.median(rng.choice(y, len(y))) for _ in range(n)]
    return np.percentile(d, [2.5, 97.5])
def holm(ps):
    o = np.argsort(ps); m = len(ps); adj = np.empty(m); run = 0
    for k, i in enumerate(o):
        run = max(run, (m - k) * ps[i]); adj[i] = min(1, run)
    return adj
print('=== tom tat (trung vi [min-max]) ===')
for rate in (5000, 6000, 7000):
    for s in ('A2', 'B1', 'B2'):
        d = df[(df.system == s) & (df.rate == rate)]
        f = lambda c: f"{d[c].median():.2f} [{d[c].min():.2f}-{d[c].max():.2f}]"
        print(rate, s, 'n', len(d), 'loss', f('loss_pct'), 'mean', round(d.loss_pct.mean(), 2), '| tp', round(d.stored_per_s.median()), '| p50', f('p50_ms'), '| p95', f('p95_ms'), '| cpu_app', round(d.cpu_app.median()), '| cpu_pipe', round(d.cpu_pipeline.median()), '| skip', round(d.skipped.median()))
res = []
for rate in (5000, 6000, 7000):
    for a_, b_ in (('A2', 'B1'), ('A2', 'B2'), ('B1', 'B2')):
        x = df[(df.system == a_) & (df.rate == rate)].loss_pct; y = df[(df.system == b_) & (df.rate == rate)].loss_pct
        p = mannwhitneyu(x, y, alternative='two-sided').pvalue
        lo, hi = boot(x, y)
        res.append(dict(family='loss', rate=rate, pair=f'{a_} vs {b_}', p=p, cliff=cliff(x, y), med_diff=np.median(x) - np.median(y), lo=lo, hi=hi))
for rate in (5000, 6000, 7000):
    for col in ('p50_ms', 'p95_ms'):
        x = df[(df.system == 'B1') & (df.rate == rate)][col]; y = df[(df.system == 'B2') & (df.rate == rate)][col]
        p = mannwhitneyu(x, y, alternative='two-sided').pvalue; lo, hi = boot(x, y)
        res.append(dict(family='lat-' + col, rate=rate, pair='B1 vs B2', p=p, cliff=cliff(x, y), med_diff=np.median(x) - np.median(y), lo=lo, hi=hi))
r = pd.DataFrame(res)
for fam, g in r.groupby('family'):
    r.loc[g.index, 'p_holm'] = holm(g.p.values)
pd.set_option('display.width', 200); pd.set_option('display.float_format', lambda v: f'{v:.4g}')
print(r.to_string(index=False))
r.to_csv('stats6.csv', index=False)
# tuong quan loss va skipped
for s in ('A2', 'B1', 'B2'):
    d = df[df.system == s]
    from scipy.stats import spearmanr
    print(s, 'spearman(loss, skipped)', spearmanr(d.loss_pct, d.skipped))
