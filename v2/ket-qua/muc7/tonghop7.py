import csv, glob, re, os, json, statistics
def cpu(path):
    d = {}
    if not os.path.exists(path): return d
    for r in csv.DictReader(open(path)):
        try: d.setdefault(r['name'], []).append(float(r['cpu'].strip('%')))
        except Exception: pass
    return {k: statistics.mean(v) for k, v in d.items()}
def skipped(path):
    if not os.path.exists(path): return None
    m = re.search(r'Bo qua \(qua tai phia gui\):\s*([\d,]+)', open(path, encoding='utf-8', errors='replace').read())
    return int(m.group(1).replace(',', '')) if m else None
# faults
fr = []
for p in sorted(glob.glob('loi-*/F7*-phan-tich.txt')):
    first = open(p, encoding='utf-8').readline()
    try: j = json.loads(first)
    except Exception: print('bad', p); continue
    j['block'] = p.split('/')[0]; fr.append(j)
if fr:
    keys = ['block','run_id','engine','fault','rate','expected','stored_in_window','loss_pct_total','acked_in_window','acked_missing','loss_pct_after_ack','n_reprocessed','n_total_in_index','e2e_p50','e2e_p99','e2e_max','n_over_5s','n_over_30s']
    with open('tong-hop-loi.csv','w',newline='') as f:
        w = csv.DictWriter(f, fieldnames=keys, extrasaction='ignore'); w.writeheader(); w.writerows(fr)
# ceiling
rows = []
for r in csv.DictReader(open('tran-a2/metrics.csv')):
    rid = r['run_id']
    if not rid.startswith('M7A2'): continue
    c = cpu(f'tran-a2/{rid}-cpu.csv')
    rows.append(dict(system='A2', rate=int(r['rate']), run=rid, loss_pct=float(r['ti_le_mat_pct']), stored_per_s=float(r['throughput']), p50_ms=float(r['p50_ms']), p95_ms=float(r['p95_ms']), cpu_app=c.get('la-app'), cpu_pipeline=c.get('la-postgres'), skipped=skipped(f'tran-a2/{rid}-loadgen.txt')))
for sysname, pre, d in (('B1','M7B1','tran-b1'),('B2','M7B2','tran-b2')):
    if not os.path.exists(f'{d}/stages.csv'): continue
    last = {}
    for r in csv.reader(open(f'{d}/stages.csv')):
        if not r or not r[0].startswith(pre+'-') or len(r) < 40: continue
        last[r[0]] = r
    for rid, r in sorted(last.items()):
        rate = int(r[3]); exp = int(r[4]); n = int(r[5])
        p50, p95 = (float(r[44]), float(r[45])) if sysname=='B1' else (float(r[23]), float(r[24]))
        c = cpu(f'{d}/{rid}-cpu.csv')
        pipe = sum(v for k,v in c.items() if k.startswith('la-spark')) if sysname=='B1' else c.get('la-connect')
        rows.append(dict(system=sysname, rate=rate, run=rid, loss_pct=100*(1-n/exp), stored_per_s=n/60, p50_ms=p50, p95_ms=p95, cpu_app=c.get('la-app'), cpu_pipeline=pipe, skipped=skipped(f'{d}/{rid}-loadgen.txt')))
with open('tong-hop-tran.csv','w',newline='') as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
from collections import Counter
print(len(fr), 'fault runs;', Counter((r['system'], r['rate']) for r in rows))
