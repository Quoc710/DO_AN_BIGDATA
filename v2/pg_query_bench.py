"""Muc 1 (V2): do 5 cau truy van tren PostgreSQL bang dong ho PHIA CLIENT (time.perf_counter),
cung cach voi thoi gian client cua es_query_bench.py. Co ca ban ILIKE+trigram va ban tsvector cho Q1, Q2.
Moi cau: 2 lan khoi dong + --reps lan do. Ghi tung lan ra CSV (de tinh p50, p95, min, max sau)
va EXPLAIN (ANALYZE, BUFFERS) cua tung cau.
Chay:  python v2\\pg_query_bench.py --reps 30 --out v2\\ket-qua\\muc1
"""
import argparse, csv, time
from pathlib import Path
import psycopg2

Q = [
    ('Q1_ilike', 'Q1 tim chu forbidden (ILIKE, trigram)', "SELECT count(*) FROM log_q WHERE message ILIKE '%forbidden%'"),
    ('Q1_tsv',   'Q1 tim chu forbidden (tsvector)',       "SELECT count(*) FROM log_q WHERE msg_tsv @@ phraseto_tsquery('simple','forbidden')"),
    ('Q2_ilike', 'Q2 tim cum error state (ILIKE, trigram)', "SELECT count(*) FROM log_q WHERE message ILIKE '%error state%'"),
    ('Q2_tsv',   'Q2 tim cum error state (tsvector)',     "SELECT count(*) FROM log_q WHERE msg_tsv @@ phraseto_tsquery('simple','error state')"),
    ('Q3', 'Q3 dem theo level', "SELECT level, count(*) FROM log_q GROUP BY level"),
    ('Q4', 'Q4 dem theo service 1 ngay', "SELECT service_id, count(*) FROM log_q WHERE ts >= '2026-01-10' AND ts < '2026-01-11' GROUP BY service_id"),
    ('Q5', 'Q5 100 log error moi nhat', "SELECT * FROM log_q WHERE level = 'error' ORDER BY ts DESC LIMIT 100"),
]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--reps', type=int, default=30)
    ap.add_argument('--out', default='v2/ket-qua/muc1')
    ap.add_argument('--host', default='127.0.0.1')
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    con = psycopg2.connect(host=a.host, port=5432, user='loguser', password='logpass', dbname='logdb')
    con.autocommit = True
    cur = con.cursor()
    # ghi lai cau hinh va kich thuoc
    with open(out / 'pg-cau-hinh.txt', 'w', encoding='utf-8') as f:
        for k in ('server_version', 'shared_buffers', 'jit', 'max_parallel_workers_per_gather', 'work_mem', 'maintenance_work_mem'):
            cur.execute(f'SHOW {k}'); f.write(f'{k}={cur.fetchone()[0]}\n')
        cur.execute("select count(*) from log_q"); f.write(f'log_q_rows={cur.fetchone()[0]}\n')
        cur.execute("select indexrelname, pg_relation_size(indexrelid) from pg_stat_user_indexes where relname='log_q' order by 1")
        for n, s in cur.fetchall(): f.write(f'index {n} bytes={s}\n')
        cur.execute("select indexdef from pg_indexes where tablename='log_q' order by indexname")
        for (d,) in cur.fetchall(): f.write(d + '\n')
        cur.execute("select pg_table_size('log_q')"); f.write(f'table_bytes={cur.fetchone()[0]}\n')
    per_run, plans = [], []
    cur.execute('SELECT 1'); cur.fetchall()
    base = []
    for _ in range(a.reps):
        t0 = time.perf_counter(); cur.execute('SELECT 1'); cur.fetchall(); base.append((time.perf_counter() - t0) * 1000)
    base.sort(); print(f'nen SELECT 1: p50 {base[len(base)//2]:.2f} ms', flush=True)
    (out / 'pg-nen.txt').write_text(f'select1_p50_ms={base[len(base)//2]:.3f}\n', encoding='utf-8')
    for code, name, sql in Q:
        cur.execute(sql); rows = cur.fetchall()
        n = rows[0][0] if code.startswith(('Q1', 'Q2')) else len(rows)
        for _ in range(2):
            cur.execute(sql); cur.fetchall()
        ts = []
        for k in range(1, a.reps + 1):
            t0 = time.perf_counter()
            cur.execute(sql); cur.fetchall()
            ms = (time.perf_counter() - t0) * 1000
            ts.append(ms)
            per_run.append({'nhan': 'postgresql', 'ma': code, 'cau': name, 'lan': k, 'client_ms': f'{ms:.3f}', 'ket_qua': n})
        ts.sort()
        print(f'{name:40s} p50 {ts[len(ts)//2]:>10.2f} ms  min {ts[0]:>9.2f}  max {ts[-1]:>9.2f}  ket qua {n:,}', flush=True)
        cur.execute('EXPLAIN (ANALYZE, BUFFERS) ' + sql)
        plans.append(f'=== {name}\n{sql}\n' + '\n'.join(r[0] for r in cur.fetchall()) + '\n')
    with open(out / 'pg-tung-lan.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(per_run[0])); w.writeheader(); w.writerows(per_run)
    (out / 'pg-explain.txt').write_text('\n'.join(plans), encoding='utf-8')
    print('Da ghi pg-tung-lan.csv, pg-explain.txt, pg-cau-hinh.txt')

if __name__ == '__main__':
    main()
