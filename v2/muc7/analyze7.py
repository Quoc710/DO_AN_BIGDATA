"""Muc 7 (V2): phan tich lan chay chiu loi. Chay trong la-bench.
Doc _source + _version tu Elasticsearch, ghep voi danh sach log da nhan 2xx (accepted-<run>.txt).
  acked_missing = log da nhan 2xx trong cua so do nhung khong co trong Elasticsearch (mat sau khi da xac nhan)
  n_reprocessed = document trong cua so co _version > 1 (bi ghi lai sau su co, id giong nhau nen khong tao ban sao)"""
import argparse, csv, json, statistics, urllib.request
from datetime import datetime
from pathlib import Path

def call(url, method='GET', payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={} if data is None else {'Content-Type': 'application/json'}, method=method)
    with urllib.request.urlopen(req, timeout=120) as r: return json.loads(r.read())
def ms(v):
    if isinstance(v, (int, float)): return int(v)
    return int(datetime.fromisoformat(v.replace('Z', '+00:00')).timestamp() * 1000)
def pct(v, p):
    v = sorted(v); k = (len(v) - 1) * p / 100; f = int(k); c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)

ap = argparse.ArgumentParser()
ap.add_argument('--run-id'); ap.add_argument('--rate', type=int); ap.add_argument('--engine', default='spark'); ap.add_argument('--fault', default='none')
ap.add_argument('--es', default='http://elasticsearch:9200'); ap.add_argument('--dir', default='/work/muc3/runs'); ap.add_argument('--out', default='/work/muc3/out/fault.csv')
a = ap.parse_args()
idx = 'app-logs-connect' if a.engine == 'connect' else 'app-logs-' + a.run_id.lower(); lo, hi = 30 * a.rate + 1, 90 * a.rate
st = {}
page = call(f'{a.es}/{idx}/_search?scroll=2m', 'POST', {'size': 5000, 'version': True, '_source': ['log_id', 'sent_ts', 'stored_ts'], 'query': {'match_all': {}}})
sid = page['_scroll_id']
while page['hits']['hits']:
    for h in page['hits']['hits']:
        s = h['_source']
        if 'stored_ts' in s and 'sent_ts' in s: st[s['log_id']] = (s['sent_ts'], ms(s['stored_ts']), h.get('_version', 1))
    page = call(a.es + '/_search/scroll', 'POST', {'scroll': '2m', 'scroll_id': sid}); sid = page.get('_scroll_id', sid)
acked = set()
p = Path(f'{a.dir}/accepted-{a.run_id}.txt')
if p.exists():
    acked = {int(x) for x in p.read_text().split() if x.strip().isdigit()}
win = [i for i in st if lo <= i <= hi]
acked_win = {i for i in acked if lo <= i <= hi}
e2e = [st[i][1] - st[i][0] for i in win]
row = {'run_id': a.run_id, 'engine': a.engine, 'fault': a.fault, 'rate': a.rate, 'expected': 60 * a.rate,
       'stored_in_window': len(win), 'loss_pct_total': round(100 * (1 - len(win) / (60 * a.rate)), 3),
       'acked_in_window': len(acked_win), 'acked_missing': len(acked_win - set(win)),
       'n_reprocessed': sum(1 for i in win if st[i][2] > 1), 'n_total_in_index': len(st)}
row['loss_pct_after_ack'] = round(100 * row['acked_missing'] / max(1, len(acked_win)), 4)
if e2e:
    row.update({'e2e_p50': round(pct(e2e, 50), 1), 'e2e_p99': round(pct(e2e, 99), 1), 'e2e_max': max(e2e), 'n_over_5s': sum(1 for v in e2e if v > 5000), 'n_over_30s': sum(1 for v in e2e if v > 30000)})
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
new = not Path(a.out).exists()
with open(a.out, 'a', newline='') as f:
    w = csv.DictWriter(f, fieldnames=list(row), extrasaction='ignore')
    if new: w.writeheader()
    w.writerow(row)
print(json.dumps(row, ensure_ascii=False))
print('expected', 60 * a.rate, 'in window', len(win))
