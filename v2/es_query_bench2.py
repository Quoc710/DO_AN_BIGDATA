"""Muc 1 (V2): do 5 cau truy van tren Elasticsearch phia client, cung cach voi pg_query_bench.py.
Dung lai QUERIES va ham ES cua loadgen/es_query_bench.py (khong nap lai du lieu).
Them: TCP_NODELAY (tranh tre ~40 ms do Nagle + delayed ACK khi gui header va body rieng), do do tre nen
(GET / va truy van rong) de biet phan co dinh cua duong localhost -> Docker, kich thuoc index va so segment.
"""
import argparse, csv, socket, statistics, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'loadgen'))
import es_query_bench as B

def pct(v, p):
    v = sorted(v); k = (len(v) - 1) * p / 100; f = int(k); c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--es', default='http://127.0.0.1:9200')
    ap.add_argument('--index', default='log_q')
    ap.add_argument('--reps', type=int, default=30)
    ap.add_argument('--out', default='v2/ket-qua/muc1/es2')
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    es = B.ES(a.es)
    notes = []
    # 1. nen: GET / khong NODELAY va co NODELAY
    for nd in (False, True):
        es.conn.close(); es.conn.connect()
        if nd: es.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        es.call('GET', '/')
        ts = []
        for _ in range(a.reps):
            t0 = time.perf_counter(); es.call('GET', '/'); ts.append((time.perf_counter() - t0) * 1000)
        es.call('POST', f'/{a.index}/_search?request_cache=false', {'size': 0, 'query': {'match_none': {}}})
        ts2 = []
        for _ in range(a.reps):
            t0 = time.perf_counter(); es.call('POST', f'/{a.index}/_search?request_cache=false', {'size': 0, 'query': {'match_none': {}}}); ts2.append((time.perf_counter() - t0) * 1000)
        notes.append(f'nodelay={nd}: GET / p50={statistics.median(ts):.2f} ms; POST match_none p50={statistics.median(ts2):.2f} ms')
        print(notes[-1], flush=True)
    # 2. kich thuoc va segment
    segs = es.call('GET', f'/_cat/segments/{a.index}?format=json')
    ind = es.call('GET', f'/_cat/indices/{a.index}?format=json&bytes=b')
    notes.append(f'segments={len(segs)}; indices={ind}')
    print(notes[-1], flush=True)
    st = es.call('GET', f'/{a.index}/_stats/docs,store')['indices'][a.index]['primaries']
    docs, mb = st['docs']['count'], st['store']['size_in_bytes'] / 1048576
    notes.append(f'docs={docs} store_mb={mb:.1f}')
    print(notes[-1], flush=True)
    # 3. do 5 cau
    path = f'/{a.index}/_search?request_cache=false'
    per_run = []
    for code, name, body in B.QUERIES:
        n = B.result_of(code, es.call('POST', path, body))
        for _ in range(2): es.call('POST', path, body)
        cl, tk = [], []
        for k in range(1, a.reps + 1):
            t0 = time.perf_counter(); res = es.call('POST', path, body); ms = (time.perf_counter() - t0) * 1000
            cl.append(ms); tk.append(res['took'])
            per_run.append({'nhan': 'elasticsearch', 'ma': code, 'cau': name, 'lan': k, 'client_ms': f'{ms:.3f}', 'took_ms': res['took'], 'ket_qua': n})
        print(f'{name:30s} client p50 {statistics.median(cl):8.2f} p95 {pct(cl,95):8.2f} | took p50 {statistics.median(tk):6.1f} | ket qua {n:,}', flush=True)
    with open(out / 'es-tung-lan.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(per_run[0])); w.writeheader(); w.writerows(per_run)
    (out / 'es-ghi-chu.txt').write_text('\n'.join(notes) + '\n', encoding='utf-8')

if __name__ == '__main__':
    main()
