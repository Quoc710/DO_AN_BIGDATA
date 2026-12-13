import csv, glob, re, os, statistics
rows = []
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
for d in sorted(glob.glob('a2-v*')):
    if not os.path.exists(f'{d}/.done'): continue
    for r in csv.DictReader(open(f'{d}/metrics.csv')):
        rid = r['run_id']
        if not rid.startswith('M6A2'): continue
        c = cpu(f'{d}/{rid}-cpu.csv'); rate = int(r['rate'])
        rows.append(dict(system='A2', rate=rate, run=rid, loss_pct=float(r['ti_le_mat_pct']), stored_per_s=float(r['throughput']), p50_ms=float(r['p50_ms']), p95_ms=float(r['p95_ms']),
                         searchable_p50_ms='', cpu_app=c.get('la-app'), cpu_pipeline=c.get('la-postgres'), cpu_kafka='', cpu_es='', skipped=skipped(f'{d}/{rid}-loadgen.txt')))
for sysname, pre, g in (('B1', 'M6B1', 'b1-v*'), ('B2', 'M6B2', 'b2-v*')):
    last = {}
    for d in sorted(glob.glob(g)):
        if not os.path.exists(f'{d}/.done'): continue
        for r in csv.reader(open(f'{d}/stages.csv')):
            if not r or not r[0].startswith(pre + '-') or len(r) < 40: continue
            last[r[0]] = r
    for rid, r in sorted(last.items()):
        owners = [d for d in sorted(glob.glob(g)) if os.path.exists(f'{d}/{rid}-cpu.csv') and os.path.exists(f'{d}/.done')]
        # the block that really ran this run: its analysis file reports the same stored count
        # (a discarded block, b2-v1-loi-0log, reused the run ids r1 and r2 and stored nothing)
        def n_in(dd):
            m = re.search(r'in window (\d+)', open(f'{dd}/{rid}-phan-tich.txt').read()) if os.path.exists(f'{dd}/{rid}-phan-tich.txt') else None
            return int(m.group(1)) if m else None
        match = [dd for dd in owners if n_in(dd) == int(r[5])]
        d = match[-1] if match else owners[-1]
        rate = int(r[3]); exp = int(r[4]); n = int(r[5])
        if sysname == 'B1': p50, p95, sp50 = float(r[44]), float(r[45]), float(r[51])
        else: p50, p95, sp50 = float(r[23]), float(r[24]), float(r[30])
        c = cpu(f'{d}/{rid}-cpu.csv')
        pipe = sum(v for k, v in c.items() if k.startswith('la-spark')) if sysname == 'B1' else c.get('la-connect')
        rows.append(dict(system=sysname, rate=rate, run=rid, loss_pct=100 * (1 - n / exp), stored_per_s=n / 60, p50_ms=p50, p95_ms=p95, searchable_p50_ms=sp50,
                         cpu_app=c.get('la-app'), cpu_pipeline=pipe, cpu_kafka=c.get('la-kafka'), cpu_es=c.get('la-elasticsearch'), skipped=skipped(f'{d}/{rid}-loadgen.txt')))
with open('tong-hop.csv', 'w', newline='') as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
from collections import Counter
print(Counter((r['system'], r['rate']) for r in rows))
