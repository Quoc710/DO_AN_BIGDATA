"""Muc 8: doi chieu theo ma log cho 90 lan chay tren HDFS (cung lap luan voi ../tach_loss_all.py).
Danh sach ma lay tu la-bench bang v2/muc8/KEO-RUNS.bat, giai nen vao v2/ket-qua/_runs_muc8.
  cd v2\\ket-qua\\muc8 && python tach_loss_muc8.py"""
import csv, os, re
K = os.path.dirname(os.path.abspath(__file__)); RUNS = os.path.join(K, '..', '_runs_muc8')
def lines(p): return [int(l) for l in open(p) if l.strip()]
def props(p): return dict(l.strip().split('=', 1) for l in open(p) if '=' in l)
stored = {}
for d in sorted(os.listdir(K)):
    m = os.path.join(K, d, 'metrics.csv')
    if os.path.exists(m):
        for r in csv.DictReader(open(m)): stored[r['run_id']] = int(r['da_luu'])
    if os.path.isdir(os.path.join(K, d)):
        for f in os.listdir(os.path.join(K, d)):
            if f.endswith('-phan-tich.txt'):
                n = re.search(r'in window (\d+)', open(os.path.join(K, d, f)).read())
                if n: stored[f[:-len('-phan-tich.txt')]] = int(n.group(1))
rows = []
for r in csv.DictReader(open(os.path.join(K, 'tong-hop.csv'))):
    rid, rate = r['run'], int(r['rate'])
    p = props(os.path.join(RUNS, f'run-{rid}.properties'))
    acc = lines(os.path.join(RUNS, f'accepted-{rid}.txt')); skp = lines(os.path.join(RUNS, f'skipped-{rid}.txt'))
    fp = os.path.join(RUNS, f'failed-{rid}.txt'); fl = lines(fp) if os.path.exists(fp) else []
    lo, hi = 30 * rate, 90 * rate; exp = hi - lo
    aw = sum(lo < i <= hi for i in acc); sw = sum(lo < i <= hi for i in skp); fw = sum(lo < i <= hi for i in fl)
    st = stored[rid]
    rows.append(dict(system=r['system'], rate=rate, run=rid, expected=exp, stored=st, accepted_in_window=aw, skipped_in_window=sw,
                     failed_in_window=fw, http_failed=p['http_failed'], conflict=p['conflict'],
                     accepted_file_ok=len(acc) == len(set(acc)) == int(p['http_2xx']), skipped_file_ok=len(skp) == int(p['skipped']),
                     window_partition=aw + sw + fw == exp, stored_equals_accepted=st == aw))
with open(os.path.join(K, 'tach-loss-muc8.csv'), 'w', newline='') as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
bad = [r for r in rows if not (r['accepted_file_ok'] and r['skipped_file_ok'] and r['window_partition'] and r['stored_equals_accepted'])]
print(len(rows), 'runs;', len(rows) - len(bad), 'pass all checks')
for r in bad: print(r)
for r in rows:
    if r['http_failed'] != '0' or r['conflict'] != '0': print('failed request:', r['run'], r['http_failed'], r['conflict'], 'failed in window', r['failed_in_window'])
