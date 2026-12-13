"""Do thoi diem 'tim duoc': cu 100 ms hoi _count cua index, ghi (thoi diem nhan tra loi ms, so document thay duoc)."""
import argparse, http.client, json, os, time
ap = argparse.ArgumentParser(); ap.add_argument('--host', default='elasticsearch'); ap.add_argument('--index'); ap.add_argument('--out'); ap.add_argument('--stop-file')
ap.add_argument('--period', type=float, default=0.1); a = ap.parse_args()
conn = http.client.HTTPConnection(a.host, 9200, timeout=10)
with open(a.out, 'w') as f:
    f.write('t_ms,count\n')
    while not os.path.exists(a.stop_file):
        t0 = time.time()
        try:
            conn.request('GET', f'/{a.index}/_count')
            r = conn.getresponse(); raw = r.read()
            c = json.loads(raw).get('count', 0) if r.status == 200 else 0
        except Exception:
            conn.close(); conn = http.client.HTTPConnection(a.host, 9200, timeout=10); c = 0
        t1 = time.time()
        f.write(f'{int(t1*1000)},{c}\n')
        time.sleep(max(0, a.period - (t1 - t0)))
