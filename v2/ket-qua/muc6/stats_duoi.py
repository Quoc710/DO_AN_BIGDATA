"""Muc 6, phan tich bo sung (lam sau, khong dinh truoc): kiem dinh duoi do tre p95 va p99 cua A2, B1, B2
o 5000, 6000, 7000 log/s. Moi lan chay la mot quan sat (10 lan moi o); Mann-Whitney hai phia, Holm trong tung chi so (9 phep).
max chi de mo ta. A2 lay tu metrics.csv, B1/B2 lay dong e2e_stored trong *-phan-tich.txt.
  cd v2\\ket-qua\\muc6 && python stats_duoi.py"""
import pandas as pd, numpy as np, glob, os
from scipy.stats import mannwhitneyu
B=os.path.dirname(os.path.abspath(__file__))  # v2/ket-qua/muc6
th=pd.read_csv(f'{B}/tong-hop.csv')
rows=[]
for f in glob.glob(f'{B}/a2-v*/metrics.csv'):
    d=pd.read_csv(f)
    for _,r in d.iterrows(): rows.append(dict(run=r.run_id,p50=r.p50_ms,p95=r.p95_ms,p99=r.p99_ms,mx=r.max_ms))
import re
for f in glob.glob(f'{B}/b*-v*/*-phan-tich.txt'):
    txt=open(f).read(); mm=re.search(r'e2e_stored\s+n=\s*\d+\s+p50=\s*([\d.]+)\s+p95=\s*([\d.]+)\s+p99=\s*([\d.]+)\s+max=\s*([\d.]+)',txt)
    if mm: rows.append(dict(run=os.path.basename(f).replace('-phan-tich.txt',''),p50=float(mm[1]),p95=float(mm[2]),p99=float(mm[3]),mx=float(mm[4]),src=f))
t=pd.DataFrame(rows).drop_duplicates('run',keep='last')
m=th.merge(t,on='run',how='left')
print('matched',m.p99.notna().sum(),'of',len(m))
print('max |p50 diff|',(m.p50_ms-m.p50).abs().max(),' max |p95 diff|',(m.p95_ms-m.p95).abs().max())
m.to_csv(os.path.join(B,'tong-hop-duoi.csv'),index=False)
def cliff(x,y):
    x,y=np.array(x),np.array(y); return (np.sum(x[:,None]>y[None,:])-np.sum(x[:,None]<y[None,:]))/(len(x)*len(y))
def holm(ps):
    o=np.argsort(ps); k=len(ps); adj=np.empty(k); run=0
    for j,i in enumerate(o): run=max(run,(k-j)*ps[i]); adj[i]=min(1,run)
    return adj
res=[]
for col in ('p95','p99'):
    for rate in (5000,6000,7000):
        for a,b in (('A2','B1'),('A2','B2'),('B1','B2')):
            x=m[(m.system==a)&(m.rate==rate)][col]; y=m[(m.system==b)&(m.rate==rate)][col]
            res.append(dict(metric=col,rate=rate,pair=f'{a} vs {b}',n=f'{len(x)}/{len(y)}',med_a=x.median(),med_b=y.median(),p=mannwhitneyu(x,y,alternative='two-sided').pvalue,cliff=cliff(x,y)))
r=pd.DataFrame(res)
for c,g in r.groupby('metric'): r.loc[g.index,'p_holm']=holm(g.p.values)
pd.set_option('display.width',200)
print(r.to_string(index=False,float_format=lambda v:f'{v:.4g}'))
r.to_csv(os.path.join(B,'kiem-dinh-duoi.csv'),index=False)
print('\nmax (median [min-max]) ms')
for rate in (5000,6000,7000):
    for s in ('A2','B1','B2'):
        d=m[(m.system==s)&(m.rate==rate)].mx
        print(rate,s,f'{d.median():.0f} [{d.min():.0f}-{d.max():.0f}]')
