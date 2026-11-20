"""Do 5 cau truy van tren Elasticsearch, doi chung voi q-nap.sql / q-do.sql cua PostgreSQL.

1. Nap apache_500k.jsonl.gz vao index log_q, nhan ban --copies lan (mac dinh 10 = 5 trieu document),
   log_id = k*500000 + log_id goc, ts = 2026-01-01T00:00:00Z + log_id * 2592000 / N giay (giong q-nap.sql).
2. Refresh va force merge con 1 segment (tuong ung VACUUM ANALYZE ben PostgreSQL).
3. Moi cau: 2 lan khoi dong + --reps lan do, request_cache=false. Thoi gian = truong took (ms, do trong ES,
   khong tinh mang) va them thoi gian phia client de tham khao. Ghi ket-qua/truy-van-es.csv.

Cach chay (thu muc loadgen, Elasticsearch dang chay o cong 9200):
    python es_query_bench.py
    Chi do lai, khong nap lai:  python es_query_bench.py --skip-load
"""
import argparse, csv, gzip, http.client, json, statistics, time
from pathlib import Path
from urllib.parse import urlparse

EXPECTED = {'Q1': 80000, 'Q2': 1347500, 'Q3': 2, 'Q4': 6, 'Q5': 100}
BASE_MS = 1767225600000  # 2026-01-01T00:00:00Z


class ES:
    def __init__(self, url):
        u = urlparse(url)
        self.host, self.port = u.hostname, u.port or 9200
        self.conn = http.client.HTTPConnection(self.host, self.port, timeout=600)

    def call(self, method, path, body=None, ndjson=False, ok404=False):
        data = None
        headers = {}
        if body is not None:
            data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
            headers['Content-Type'] = 'application/x-ndjson' if ndjson else 'application/json'
        for attempt in range(2):
            try:
                self.conn.request(method, path, body=data, headers=headers)
                r = self.conn.getresponse()
                raw = r.read()
                break
            except (http.client.HTTPException, ConnectionError, OSError):
                self.conn.close()
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=600)
                if attempt == 1:
                    raise
        if r.status == 404 and ok404:
            return None
        if r.status >= 300:
            raise RuntimeError(f'{method} {path} -> HTTP {r.status}: {raw[:300]!r}')
        return json.loads(raw) if raw else {}


def load(es, index, file, copies, batch):
    es.call('DELETE', '/' + index, ok404=True)
    es.call('PUT', '/' + index, {
        'settings': {'number_of_shards': 1, 'number_of_replicas': 0, 'refresh_interval': '-1'},
        'mappings': {'properties': {
            'log_id': {'type': 'long'}, 'service_id': {'type': 'keyword'}, 'level': {'type': 'keyword'},
            'message': {'type': 'text'}, 'ts': {'type': 'date', 'format': 'epoch_millis'}}}})
    rows = []
    with gzip.open(file, 'rt', encoding='utf-8') as f:
        for line in f:
            if line.strip():
                j = json.loads(line)
                rows.append((int(j['log_id']), j['service_id'], j['level'], j['message']))
    cnt = len(rows)
    n = cnt * copies
    print(f'Doc {cnt:,} dong, nap {n:,} document vao {index} ...')
    t0 = time.time()
    buf = []
    done = 0
    for k in range(copies):
        for log_id, svc, lvl, msg in rows:
            r = k * cnt + log_id
            ts = BASE_MS + (r * 2592000 * 1000) // n
            buf.append('{"index":{"_id":"%d"}}\n' % r)
            buf.append(json.dumps({'log_id': r, 'service_id': svc, 'level': lvl, 'message': msg, 'ts': ts}, ensure_ascii=False) + '\n')
            if len(buf) >= 2 * batch:
                res = es.call('POST', f'/{index}/_bulk', ''.join(buf), ndjson=True)
                if res.get('errors'):
                    raise RuntimeError('Bulk loi: ' + json.dumps(res['items'][:2])[:300])
                done += len(buf) // 2
                buf.clear()
                if done % 500000 == 0:
                    print(f'  {done:,} / {n:,}  ({time.time() - t0:.0f} giay)')
    if buf:
        res = es.call('POST', f'/{index}/_bulk', ''.join(buf), ndjson=True)
        if res.get('errors'):
            raise RuntimeError('Bulk loi: ' + json.dumps(res['items'][:2])[:300])
    print(f'Nap xong sau {time.time() - t0:.0f} giay. Refresh va force merge ...')
    es.call('PUT', f'/{index}/_settings', {'index': {'refresh_interval': '1s'}})
    es.call('POST', f'/{index}/_refresh')
    t1 = time.time()
    es.call('POST', f'/{index}/_forcemerge?max_num_segments=1')
    es.call('POST', f'/{index}/_refresh')
    print(f'Force merge xong sau {time.time() - t1:.0f} giay.')


QUERIES = [
    ('Q1', 'Q1 tim chu forbidden', {'size': 0, 'track_total_hits': True, 'query': {'match_phrase': {'message': 'forbidden'}}}),
    ('Q2', 'Q2 tim cum error state', {'size': 0, 'track_total_hits': True, 'query': {'match_phrase': {'message': 'error state'}}}),
    ('Q3', 'Q3 dem theo level', {'size': 0, 'aggs': {'g': {'terms': {'field': 'level', 'size': 100}}}}),
    ('Q4', 'Q4 dem theo service 1 ngay', {'size': 0, 'query': {'range': {'ts': {'gte': '2026-01-10T00:00:00Z', 'lt': '2026-01-11T00:00:00Z', 'format': 'strict_date_optional_time'}}},
                                          'aggs': {'g': {'terms': {'field': 'service_id', 'size': 1000}}}}),
    ('Q5', 'Q5 100 log error moi nhat', {'size': 100, 'track_total_hits': False, 'query': {'term': {'level': 'error'}}, 'sort': [{'ts': 'desc'}]}),
]


def result_of(code, res):
    if code in ('Q1', 'Q2'):
        return res['hits']['total']['value']
    if code in ('Q3', 'Q4'):
        return len(res['aggregations']['g']['buckets'])
    return len(res['hits']['hits'])


def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser()
    ap.add_argument('--es', default='http://localhost:9200')
    ap.add_argument('--file', default=str(here / 'apache_500k.jsonl.gz'))
    ap.add_argument('--index', default='log_q')
    ap.add_argument('--copies', type=int, default=10)
    ap.add_argument('--reps', type=int, default=10)
    ap.add_argument('--batch', type=int, default=5000)
    ap.add_argument('--skip-load', action='store_true')
    ap.add_argument('--out', default=None, help='folder for the CSV results (default ../ket-qua)')
    a = ap.parse_args()
    es = ES(a.es)
    if not a.skip_load:
        load(es, a.index, a.file, a.copies, a.batch)
    stats = es.call('GET', f'/{a.index}/_stats/docs,store')['indices'][a.index]['primaries']
    docs, size_mb = stats['docs']['count'], stats['store']['size_in_bytes'] / 1048576
    print(f'Index {a.index}: {docs:,} document, {size_mb:,.0f} MB')

    out = Path(a.out) if a.out else here.parent / 'ket-qua'
    out.mkdir(exist_ok=True)
    per_run, summary = [], []
    for code, name, body in QUERIES:
        path = f'/{a.index}/_search?request_cache=false'
        res = es.call('POST', path, body)
        n = result_of(code, res)
        for _ in range(2):
            es.call('POST', path, body)
        tooks, walls = [], []
        for k in range(1, a.reps + 1):
            t0 = time.perf_counter()
            res = es.call('POST', path, body)
            wall = (time.perf_counter() - t0) * 1000
            tooks.append(res['took'])
            walls.append(wall)
            per_run.append({'nhan': 'elasticsearch', 'cau': name, 'lan': k, 'took_ms': res['took'], 'client_ms': f'{wall:.2f}', 'ket_qua': n})
        row = {'nhan': 'elasticsearch', 'cau': name, 'so_lan': a.reps,
               'trung_vi_ms': f'{statistics.median(tooks):.2f}', 'min_ms': f'{min(tooks):.2f}', 'max_ms': f'{max(tooks):.2f}',
               'ket_qua': n, 'trung_vi_client_ms': f'{statistics.median(walls):.2f}'}
        summary.append(row)
        exp = EXPECTED[code] * a.copies // 10 if code in ('Q1', 'Q2') else EXPECTED[code]
        flag = '' if n == exp else f'   <-- KHAC PostgreSQL ({exp:,})'
        print(f'{name:28s} took trung vi {row["trung_vi_ms"]:>9} ms  client {row["trung_vi_client_ms"]:>9} ms  ket qua {n:,}{flag}')

    with open(out / 'truy-van-es.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0]))
        w.writeheader(); w.writerows(summary)
    with open(out / 'truy-van-es-tung-lan.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(per_run[0]))
        w.writeheader(); w.writerows(per_run)
    (out / 'truy-van-es-kich-thuoc.txt').write_text(f'index={a.index}\ndocs={docs}\nstore_mb={size_mb:.1f}\n', encoding='utf-8')
    print('Da ghi ket-qua/truy-van-es.csv, truy-van-es-tung-lan.csv, truy-van-es-kich-thuoc.txt')


if __name__ == '__main__':
    main()
