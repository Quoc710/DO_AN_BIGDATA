"""Muc 1 (V2): tim vi sao Q3 cua PostgreSQL la 0,70 s (do client) trong khi buoi do truoc (DO block trong may chu) bao 1,7 s."""
import time, statistics, psycopg2
Q3 = "SELECT level, count(*) FROM log_q GROUP BY level"
con = psycopg2.connect(host='la-postgres', port=5432, user='loguser', password='logpass', dbname='logdb')
con.autocommit = True
cur = con.cursor()
def run(label, pre=None, n=15):
    if pre: cur.execute(pre)
    for _ in range(2): cur.execute(Q3); cur.fetchall()
    ts = []
    for _ in range(n):
        t0 = time.perf_counter(); cur.execute(Q3); cur.fetchall(); ts.append((time.perf_counter() - t0) * 1000)
    print(f'{label:55s} p50 {statistics.median(ts):8.1f} ms  min {min(ts):8.1f}  max {max(ts):8.1f}', flush=True)
run('A client, mac dinh (song song 2 worker)')
run('B client, max_parallel_workers_per_gather=0', 'SET max_parallel_workers_per_gather = 0')
cur.execute('RESET max_parallel_workers_per_gather')
cur.execute("EXPLAIN SELECT level, count(*) FROM log_q GROUP BY level"); print('\n'.join(r[0] for r in cur.fetchall()[:6]))
# C: kieu V1: DO block + EXECUTE, do bang clock_timestamp trong may chu
cur.execute('DROP TABLE IF EXISTS q3_tmp'); cur.execute('CREATE TABLE q3_tmp (ms numeric)')
cur.execute("""DO $$ DECLARE t0 timestamptz; k int; BEGIN
 FOR k IN 1..2 LOOP EXECUTE 'SELECT level, count(*) FROM log_q GROUP BY level'; END LOOP;
 FOR k IN 1..15 LOOP t0 := clock_timestamp(); EXECUTE 'SELECT level, count(*) FROM log_q GROUP BY level';
   INSERT INTO q3_tmp VALUES (extract(epoch FROM clock_timestamp() - t0) * 1000); END LOOP; END $$;""")
cur.execute('SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), min(ms), max(ms) FROM q3_tmp')
m = cur.fetchone(); print(f'{"C kieu V1: DO block EXECUTE, do trong may chu":55s} p50 {float(m[0]):8.1f} ms  min {float(m[1]):8.1f}  max {float(m[2]):8.1f}', flush=True)
cur.execute('DROP TABLE q3_tmp')
