"""Tinh do tre tung giai doan cho mot lan chay. Doc _source tu Elasticsearch, ghep voi probe.csv."""
import argparse, bisect, csv, json, statistics, urllib.request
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
ap.add_argument('--run-id'); ap.add_argument('--rate', type=int); ap.add_argument('--trigger', type=int, default=0); ap.add_argument('--engine', default='spark')
ap.add_argument('--es', default='http://elasticsearch:9200'); ap.add_argument('--dir', default='/work/muc3/runs'); ap.add_argument('--out', default='/work/muc3/out/stages.csv')
a = ap.parse_args()
idx = 'app-logs-connect' if a.engine == 'connect' else 'app-logs-' + a.run_id.lower(); lo, hi = 30 * a.rate + 1, 90 * a.rate
docs = []
page = call(f'{a.es}/{idx}/_search?scroll=2m', 'POST', {'size': 5000, '_source': ['log_id', 'sent_ts', 'kafka_ts', 't_batch', 't_bulk', 'stored_ts'], 'query': {'match_all': {}}})
sid = page['_scroll_id']
while page['hits']['hits']:
    for h in page['hits']['hits']:
        s = h['_source']
        if a.engine == 'connect' and 'kafka_ts' in s: docs.append((s['log_id'], s['sent_ts'], s['kafka_ts'], s['kafka_ts'], s['kafka_ts'], ms(s['stored_ts'])))
        elif 't_bulk' in s: docs.append((s['log_id'], s['sent_ts'], s['kafka_ts'], s['t_batch'], s['t_bulk'], ms(s['stored_ts'])))
    page = call(a.es + '/_search/scroll', 'POST', {'scroll': '2m', 'scroll_id': sid}); sid = page.get('_scroll_id', sid)
total = len(docs)
# hang cua document theo thu tu luu: document thu k xuat hien khi so luong thay duoc >= k
order = sorted(range(total), key=lambda i: docs[i][5])
rank = {i: k + 1 for k, i in enumerate(order)}
probe = [(int(r['t_ms']), int(r['count'])) for r in csv.DictReader(open(f'{a.dir}/{a.run_id}-probe.csv'))]
pt = [p[0] for p in probe]; pc = [p[1] for p in probe]
# pc khong giam; tim thoi diem dau tien count >= k
mono = []; m = 0
for c in pc: m = max(m, c); mono.append(m)
S = {k: [] for k in ('s1_http_kafka', 's2_wait_trigger', 's3_spark_to_bulk', 's4_bulk_to_stored', 's5_stored_to_searchable', 'e2e_stored', 'e2e_searchable')}
for i, (lid, sent, kts, tb, tbk, st) in enumerate(docs):
    if not (lo <= lid <= hi): continue
    S['s1_http_kafka'].append(kts - sent)
    if a.engine == 'connect': S['s24_kafka_to_stored'] = S.get('s24_kafka_to_stored', []) + [st - kts]
    else: S['s2_wait_trigger'].append(tb - kts); S['s3_spark_to_bulk'].append(tbk - tb); S['s4_bulk_to_stored'].append(st - tbk)
    S['e2e_stored'].append(st - sent)
    j = bisect.bisect_left(mono, rank[i])
    if j < len(pt):
        S['s5_stored_to_searchable'].append(pt[j] - st); S['e2e_searchable'].append(pt[j] - sent)
row = {'run_id': a.run_id, 'engine': a.engine, 'trigger_ms': a.trigger, 'rate': a.rate, 'expected': 60 * a.rate, 'n_with_stages': len(S['e2e_stored']), 'n_total_in_index': total}
for k, v in S.items():
    if not v: continue
    row[k + '_n'] = len(v); row[k + '_mean'] = round(statistics.mean(v), 1)
    for p in (50, 95, 99): row[f'{k}_p{p}'] = round(pct(v, p), 1)
    row[k + '_min'] = min(v); row[k + '_max'] = max(v)
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
new = not Path(a.out).exists()
cols = list(row)
if not new:
    old = next(csv.reader(open(a.out)))
    cols = old if set(old) >= set(cols) else cols
with open(a.out, 'a', newline='') as f:
    w = csv.DictWriter(f, fieldnames=cols, extrasaction='ignore')
    if new: w.writeheader()
    w.writerow(row)
for k in S:
    if S[k]: print(f"{k:26s} n={len(S[k]):6d} p50={pct(S[k],50):8.1f} p95={pct(S[k],95):8.1f} p99={pct(S[k],99):8.1f} max={max(S[k])}")
print('expected', 60 * a.rate, 'in window', len(S['e2e_stored']))
