"""Muc 2 (V2): bo du lieu thu hai, HDFS_v1 (Loghub), 5 trieu dong dau KHONG lap lai.
  python hdfs_run.py pg-load | pg-bench | es-load | es-bench
Moi dong: 'YYMMDD HHMMSS PID LEVEL component: message'. log_id = so dong, service_id = component,
level, message = phan sau 'component: ', ts = thoi gian that trong file (UTC).
Cach do giong muc 1: dong ho client (time.perf_counter), 2 lan khoi dong, PG 30 lan, ES 100 lan."""
import argparse, calendar, csv, gzip, io, json, statistics, sys, time
from pathlib import Path

SRC = '/work/data/hdfs_5m.log.gz'
OUT = Path('/work/out')

def parse():
    with gzip.open(SRC, 'rt', encoding='utf-8') as f:
        for i, line in enumerate(f, 1):
            d, t, _pid, lvl, comp, msg = line.rstrip('\n').split(' ', 5)
            ts = calendar.timegm((2000 + int(d[:2]), int(d[2:4]), int(d[4:6]), int(t[:2]), int(t[2:4]), int(t[4:6])))
            yield i, comp.rstrip(':'), lvl, msg, ts

def pct(v, p):
    v = sorted(v); k = (len(v) - 1) * p / 100; f = int(k); c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)

class Stream:
    def __init__(self):
        self.gen = self.chunks(); self.buf = ''
    def chunks(self):
        sio = io.StringIO(); w = csv.writer(sio); n = 0
        for i, comp, lvl, msg, ts in parse():
            w.writerow((i, comp, lvl, msg, time.strftime('%Y-%m-%d %H:%M:%S+00', time.gmtime(ts))))
            n += 1
            if n % 20000 == 0:
                yield sio.getvalue(); sio.seek(0); sio.truncate()
        yield sio.getvalue()
    def read(self, size=-1):
        while len(self.buf) < size:
            c = next(self.gen, None)
            if c is None: break
            self.buf += c
        r, self.buf = self.buf[:size], self.buf[size:]
        return r

def pg_connect(host):
    import psycopg2
    con = psycopg2.connect(host=host, port=5432, user='loguser', password='logpass', dbname='logdb')
    con.autocommit = True
    return con

PGQ = [
    ('Q1_ilike', 'Q1 tu succeeded (ILIKE, trigram)', "SELECT count(*) FROM log_h WHERE message ILIKE '%succeeded%'"),
    ('Q1_tsv', 'Q1 tu succeeded (tsvector)', "SELECT count(*) FROM log_h WHERE msg_tsv @@ phraseto_tsquery('simple','succeeded')"),
    ('Q2_ilike', 'Q2 cum is added to (ILIKE, trigram)', "SELECT count(*) FROM log_h WHERE message ILIKE '%is added to%'"),
    ('Q2_tsv', 'Q2 cum is added to (tsvector)', "SELECT count(*) FROM log_h WHERE msg_tsv @@ phraseto_tsquery('simple','is added to')"),
    ('Q3', 'Q3 dem theo level', "SELECT level, count(*) FROM log_h GROUP BY level"),
    ('Q4', 'Q4 dem theo service 1 gio', "SELECT service_id, count(*) FROM log_h WHERE ts >= '2008-11-10 10:00:00+00' AND ts < '2008-11-10 11:00:00+00' GROUP BY service_id"),
    ('Q5', 'Q5 100 log WARN moi nhat', "SELECT * FROM log_h WHERE level = 'WARN' ORDER BY ts DESC LIMIT 100"),
]

def pg_load(host):
    con = pg_connect(host); cur = con.cursor()
    log = open(OUT / 'hdfs-pg-nap.txt', 'w')
    def step(msg, sql=None):
        t0 = time.time()
        if sql: cur.execute(sql)
        s = f'{msg}: {time.time() - t0:.1f} s'; print(s, flush=True); log.write(s + '\n'); log.flush()
    cur.execute('DROP TABLE IF EXISTS log_h')
    cur.execute("""CREATE TABLE log_h (log_id BIGINT NOT NULL PRIMARY KEY, service_id VARCHAR(80) NOT NULL,
      level VARCHAR(10) NOT NULL, message TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL)""")
    t0 = time.time()
    cur.copy_expert("COPY log_h FROM STDIN WITH (FORMAT csv)", Stream(), size=1 << 20)
    s = f'COPY 5M dong: {time.time() - t0:.1f} s'; print(s, flush=True); log.write(s + '\n')
    cur.execute('SET max_parallel_maintenance_workers = 0')
    cur.execute('CREATE EXTENSION IF NOT EXISTS pg_trgm')
    step('GIN trigram message', 'CREATE INDEX log_h_msg_trgm ON log_h USING gin (message gin_trgm_ops)')
    step('btree (level, ts)', 'CREATE INDEX log_h_level_ts ON log_h (level, ts)')
    step('btree (ts, service_id)', 'CREATE INDEX log_h_ts_svc ON log_h (ts, service_id)')
    step('cot msg_tsv (generated)', "ALTER TABLE log_h ADD COLUMN msg_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', message)) STORED")
    step('GIN tsvector', 'CREATE INDEX log_h_msg_tsv ON log_h USING gin (msg_tsv)')
    step('VACUUM ANALYZE', 'VACUUM ANALYZE log_h')
    cur.execute("select count(*), pg_table_size('log_h'), pg_indexes_size('log_h') from log_h")
    n, tb, ib = cur.fetchone()
    log.write(f'rows={n}\ntable_bytes={tb}\nindexes_bytes={ib}\n')
    cur.execute("select indexrelname, pg_relation_size(indexrelid) from pg_stat_user_indexes where relname='log_h' order by 1")
    for a, b in cur.fetchall(): log.write(f'index {a} bytes={b}\n')
    log.close(); print('rows', n, 'table', tb, 'indexes', ib)

def pg_bench(host, reps):
    con = pg_connect(host); cur = con.cursor()
    cur.execute('SELECT 1'); cur.fetchall(); base = []
    for _ in range(reps):
        t0 = time.perf_counter(); cur.execute('SELECT 1'); cur.fetchall(); base.append((time.perf_counter() - t0) * 1000)
    print(f'nen SELECT 1 p50 {statistics.median(base):.3f} ms', flush=True)
    per, plans = [], []
    for code, name, sql in PGQ:
        cur.execute(sql); rows = cur.fetchall()
        n = rows[0][0] if code.startswith(('Q1', 'Q2')) else len(rows)
        for _ in range(2): cur.execute(sql); cur.fetchall()
        ts = []
        for k in range(1, reps + 1):
            t0 = time.perf_counter(); cur.execute(sql); cur.fetchall(); ms = (time.perf_counter() - t0) * 1000
            ts.append(ms); per.append({'nhan': 'postgresql', 'ma': code, 'cau': name, 'lan': k, 'client_ms': f'{ms:.3f}', 'ket_qua': n})
        print(f'{name:40s} p50 {statistics.median(ts):10.2f} p95 {pct(ts, 95):10.2f} ket qua {n:,}', flush=True)
        cur.execute('EXPLAIN (ANALYZE, BUFFERS) ' + sql)
        plans.append(f'=== {name}\n{sql}\n' + '\n'.join(r[0] for r in cur.fetchall()) + '\n')
    with open(OUT / 'hdfs-pg-tung-lan.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(per[0])); w.writeheader(); w.writerows(per)
    (OUT / 'hdfs-pg-explain.txt').write_text('\n'.join(plans))
    (OUT / 'hdfs-pg-nen.txt').write_text(f'select1_p50_ms={statistics.median(base):.3f}\n')

ESQ = [
    ('Q1', 'Q1 tu succeeded', {'size': 0, 'track_total_hits': True, 'query': {'match_phrase': {'message': 'succeeded'}}}),
    ('Q2', 'Q2 cum is added to', {'size': 0, 'track_total_hits': True, 'query': {'match_phrase': {'message': 'is added to'}}}),
    ('Q3', 'Q3 dem theo level', {'size': 0, 'aggs': {'g': {'terms': {'field': 'level', 'size': 100}}}}),
    ('Q4', 'Q4 dem theo service 1 gio', {'size': 0, 'query': {'range': {'ts': {'gte': '2008-11-10T10:00:00Z', 'lt': '2008-11-10T11:00:00Z', 'format': 'strict_date_optional_time'}}},
                                          'aggs': {'g': {'terms': {'field': 'service_id', 'size': 1000}}}}),
    ('Q5', 'Q5 100 log WARN moi nhat', {'size': 100, 'track_total_hits': False, 'query': {'term': {'level': 'WARN'}}, 'sort': [{'ts': 'desc'}]}),
]

def es_conn(url):
    import socket
    sys.path.insert(0, '/work/loadgen'); import es_query_bench as B
    es = B.ES(url); es.conn.connect(); es.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return es, B

def es_load(url):
    es, B = es_conn(url)
    es.call('DELETE', '/log_h', ok404=True)
    es.call('PUT', '/log_h', {'settings': {'number_of_shards': 1, 'number_of_replicas': 0, 'refresh_interval': '-1'},
        'mappings': {'properties': {'log_id': {'type': 'long'}, 'service_id': {'type': 'keyword'}, 'level': {'type': 'keyword'},
                                    'message': {'type': 'text'}, 'ts': {'type': 'date', 'format': 'epoch_millis'}}}})
    t0 = time.time(); buf = []; done = 0
    def flush():
        res = es.call('POST', '/log_h/_bulk', ''.join(buf), ndjson=True)
        if res.get('errors'): raise RuntimeError(json.dumps(res['items'][:2])[:300])
        buf.clear()
    for i, comp, lvl, msg, ts in parse():
        buf.append('{"index":{"_id":"%d"}}\n' % i)
        buf.append(json.dumps({'log_id': i, 'service_id': comp, 'level': lvl, 'message': msg, 'ts': ts * 1000}) + '\n')
        done += 1
        if done % 5000 == 0:
            flush()
            if done % 500000 == 0: print(f'  {done:,} ({time.time() - t0:.0f} s)', flush=True)
    if buf: flush()
    nap = time.time() - t0
    es.call('PUT', '/log_h/_settings', {'index': {'refresh_interval': '1s'}}); es.call('POST', '/log_h/_refresh')
    t1 = time.time(); es.call('POST', '/log_h/_forcemerge?max_num_segments=1'); es.call('POST', '/log_h/_refresh')
    st = es.call('GET', '/log_h/_stats/docs,store')['indices']['log_h']['primaries']
    s = f"nap {nap:.1f} s; forcemerge {time.time() - t1:.1f} s; docs={st['docs']['count']}; store_bytes={st['store']['size_in_bytes']}"
    print(s); (OUT / 'hdfs-es-nap.txt').write_text(s + '\n')

def es_bench(url, reps):
    es, B = es_conn(url)
    path = '/log_h/_search?request_cache=false'; per = []
    st = es.call('GET', '/log_h/_stats/docs,store')['indices']['log_h']['primaries']
    seg = len(es.call('GET', '/_cat/segments/log_h?format=json'))
    notes = [f"docs={st['docs']['count']} store_bytes={st['store']['size_in_bytes']} segments={seg}"]
    for code, name, body in ESQ:
        n = B.result_of(code, es.call('POST', path, body))
        for _ in range(2): es.call('POST', path, body)
        cl, tk = [], []
        for k in range(1, reps + 1):
            t0 = time.perf_counter(); res = es.call('POST', path, body); ms = (time.perf_counter() - t0) * 1000
            cl.append(ms); tk.append(res['took'])
            per.append({'nhan': 'elasticsearch', 'ma': code, 'cau': name, 'lan': k, 'client_ms': f'{ms:.3f}', 'took_ms': res['took'], 'ket_qua': n})
        print(f'{name:30s} client p50 {statistics.median(cl):8.2f} p95 {pct(cl, 95):8.2f} | took p50 {statistics.median(tk):6.1f} | ket qua {n:,}', flush=True)
    with open(OUT / 'hdfs-es-tung-lan.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(per[0])); w.writeheader(); w.writerows(per)
    (OUT / 'hdfs-es-ghi-chu.txt').write_text('\n'.join(notes) + '\n')

if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('cmd'); ap.add_argument('--host', default='la-postgres')
    ap.add_argument('--es', default='http://la-elasticsearch:9200'); ap.add_argument('--reps', type=int, default=30)
    a = ap.parse_args(); OUT.mkdir(parents=True, exist_ok=True)
    {'pg-load': lambda: pg_load(a.host), 'pg-bench': lambda: pg_bench(a.host, a.reps),
     'es-load': lambda: es_load(a.es), 'es-bench': lambda: es_bench(a.es, a.reps)}[a.cmd]()
