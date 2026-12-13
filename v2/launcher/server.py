"""Launcher for the V2 experiments: http://localhost:8091  (Python standard library only).

It lists the sections of the paper (5.4 to 5.12), starts one section at a time with exactly the
commands in v2/README.md, streams its log, stops it, and shows the result tables computed from the CSV files.
Run:  python v2/launcher/server.py      (or double-click v2/CHAY-CONG-CU-V2.bat)
"""
import csv, json, os, statistics, subprocess, sys, threading, time, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
V2 = HERE.parent
ROOT = V2.parent
KQ = V2 / 'ket-qua'
PORT = int(os.environ.get('V2_LAUNCHER_PORT', '8091'))
PY = sys.executable
WIN = os.name == 'nt'

def bat(name):
    return ['cmd', '/c', str(V2 / name)] if WIN else ['bash', '-c', f'echo "{name} needs Windows (cmd). See v2/README.md for the Python commands."; exit 2']

def py(*args, cwd=None):
    return ([PY] + list(args), cwd)

# id -> section. cmds: list of (argv, cwd or None). minutes: duration we saw (None = not timed as a whole)
SECTIONS = [
    dict(id='muc1', sec='5.4', table='6', en='Queries on 5 million documents (PostgreSQL vs Elasticsearch)', vi='Truy vấn trên 5 triệu document (PostgreSQL và Elasticsearch)', minutes=None, out='muc1',
         cmds=[(bat('CHAY-MUC1.bat'), None), (bat('CHAY-MUC1-HOANTAT.bat'), None)]),
    dict(id='muc2', sec='5.4', table='7', en='Queries on 5 million non-repeating HDFS lines', vi='Truy vấn trên 5 triệu dòng HDFS không lặp', minutes=None, out='muc2',
         cmds=[(bat('CHAY-MUC2.bat'), None)]),
    dict(id='muc3', sec='5.7', table='8', en='Latency by stage and trigger interval (B1)', vi='Độ trễ theo giai đoạn và chu kỳ trigger (B1)', minutes=70, out='muc3',
         cmds=[(bat('CHAY-MUC3.bat'), None)]),
    dict(id='muc4', sec='5.8', table='9', en='Spark (B1) against Kafka Connect (B2), 9 loads x 5 runs', vi='Spark (B1) so với Kafka Connect (B2), 9 mức tải x 5 lần', minutes=330, out='muc4',
         cmds=[(bat('CHAY-MUC4-DUNG.bat'), None), (bat('CHAY-MUC4.bat'), None), (bat('CHAY-MUC4-B1.bat'), None)]),
    dict(id='muc5', sec='5.9', table='10', en='A2 with the same resource budget as B', vi='A2 với cùng ngân sách tài nguyên như B', minutes=100, out='muc5',
         cmds=[(bat('CHAY-MUC5.bat'), None)]),
    dict(id='muc6', sec='5.10', table='11', en='Ten interleaved runs per cell, with statistics', vi='Mười lần chạy xen kẽ mỗi ô, kèm thống kê', minutes=300, out='muc6',
         cmds=[(bat('CHAY-MUC6.bat'), None), py('tonghop.py', cwd=KQ / 'muc6'), py('stats6.py', cwd=KQ / 'muc6')]),
    dict(id='muc7-loi', sec='5.11', table='12', en='Fault injection (7 blocks + 2 recovery blocks)', vi='Gây lỗi (7 khối + 2 khối phục hồi)', minutes=190, out='muc7',
         cmds=[(bat('CHAY-MUC7.bat'), None), (bat('CHAY-MUC7-PHUC-HOI.bat'), None), py('tonghop7.py', cwd=KQ / 'muc7')]),
]
BY_ID = {s['id']: s for s in SECTIONS}
# Section 5.12 is the last three blocks of CHAY-MUC7.bat; it has no command of its own (see README).
SECTIONS.append(dict(id='muc7-tran', sec='5.12', table='13', en='Ceiling with a 3-CPU receiver (3 blocks of CHAY-MUC7.bat)', vi='Trần với bộ nhận 3 CPU (3 khối cuối của CHAY-MUC7.bat)', minutes=150, out='muc7',
                     cmds=None, note='Runs together with 5.11 (CHAY-MUC7.bat). / Chạy cùng với 5.11.'))
BY_ID = {s['id']: s for s in SECTIONS}

state = dict(proc=None, id=None, step=0, steps=0, started=None, log=None, lock=threading.Lock(), stop=False)

def log_path(sid):
    return KQ / f'launcher-{sid}.log'

def worker(sec):
    st = state
    lp = log_path(sec['id']); lp.parent.mkdir(parents=True, exist_ok=True)
    with open(lp, 'a', encoding='utf-8', errors='replace') as f:
        f.write(f"\n===== {time.strftime('%Y-%m-%d %H:%M:%S')} start {sec['id']} =====\n"); f.flush()
        for i, (argv, cwd) in enumerate(sec['cmds']):
            if st['stop']: break
            st['step'] = i + 1
            f.write(f"--- step {i+1}/{len(sec['cmds'])}: {' '.join(argv)}\n"); f.flush()
            if cwd: Path(cwd).mkdir(parents=True, exist_ok=True)
            try:
                p = subprocess.Popen(argv, cwd=str(cwd or ROOT), stdout=f, stderr=subprocess.STDOUT)
            except Exception as e:
                f.write(f'cannot start: {e}\n'); continue
            st['proc'] = p; p.wait()
            f.write(f'--- step {i+1} exit code {p.returncode}\n'); f.flush()
        f.write(f"===== {time.strftime('%Y-%m-%d %H:%M:%S')} end {sec['id']} =====\n")
    with st['lock']:
        st['proc'] = None; st['id'] = None

def start(sid):
    sec = BY_ID.get(sid)
    if not sec or not sec['cmds']:
        return {'error': 'unknown or not startable section'}
    with state['lock']:
        if state['id']:
            return {'error': f"{state['id']} is already running"}
        state.update(id=sid, step=0, steps=len(sec['cmds']), started=time.time(), stop=False)
    threading.Thread(target=worker, args=(sec,), daemon=True).start()
    return {'ok': True}

def stop():
    with state['lock']:
        p, sid = state['proc'], state['id']
        state['stop'] = True
    if p is None:
        return {'error': 'nothing is running'}
    if WIN:   # kill the whole tree started by this launcher (cmd, python, ...)
        subprocess.run(['taskkill', '/PID', str(p.pid), '/T', '/F'], capture_output=True)
        subprocess.run(['docker', 'stop'] + [c for c in ('la-app', 'la-kafka', 'la-elasticsearch', 'la-spark-master', 'la-spark-worker-1', 'la-spark-worker-2', 'la-bench', 'la-postgres', 'la-connect')], capture_output=True)
        subprocess.run(['docker', 'rm', '-f', 'la-connect'], capture_output=True)
    else:
        p.terminate()
    return {'ok': True, 'stopped': sid}

def section_status(s):
    out = KQ / s['out']
    done = False
    if s['id'] == 'muc7-loi': done = (out / 'tong-hop-loi.csv').exists()
    elif s['id'] == 'muc7-tran': done = (out / 'tong-hop-tran.csv').exists()
    elif s['id'] == 'muc6': done = (out / 'tong-hop.csv').exists()
    else: done = out.exists() and any(out.iterdir())
    if state['id'] == s['id']: return 'running'
    return 'has results' if done else 'not run'

def api_sections():
    rows = []
    for s in SECTIONS:
        rows.append({k: s[k] for k in ('id', 'sec', 'table', 'en', 'vi', 'minutes', 'out')} | {'status': section_status(s), 'note': s.get('note', ''),
                     'commands': [' '.join(a) for a, _ in (s['cmds'] or [])]})
    return {'sections': rows, 'running': state['id'], 'step': state['step'], 'steps': state['steps'],
            'elapsed': int(time.time() - state['started']) if state['id'] else 0, 'windows': WIN, 'root': str(ROOT)}

def read_csv(path):
    if not Path(path).exists(): return []
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))

def med(v): return statistics.median(v) if v else float('nan')

def f(x, d=2): return f'{x:,.{d}f}'

def results(sid):
    """Tables like those in the paper, computed from the CSV files."""
    s = BY_ID.get(sid)
    if not s: return {'error': 'unknown'}
    out = KQ / s['out']; tables = []
    if sid == 'muc6':
        rows = read_csv(out / 'tong-hop.csv'); g = {}
        for r in rows: g.setdefault((int(r['rate']), r['system']), []).append(r)
        body = []
        for (rate, sy), v in sorted(g.items()):
            c = lambda k: [float(x[k]) for x in v if x[k] not in ('', None)]
            body.append([f'{rate:,}', sy, len(v), f"{f(med(c('loss_pct')))} ({f(max(c('loss_pct')))})", f(med(c('stored_per_s')), 0), f"{f(med(c('p50_ms')), 0)} ({f(med(c('p95_ms')), 0)})"])
        tables.append(dict(title='Table 11 (median, maximum shortfall in brackets)', head=['Rate', 'System', 'Runs', 'Shortfall % (max)', 'Stored/s', 'p50 (p95) ms'], rows=body))
        st = read_csv(out / 'stats6.csv')
        if st:
            tables.append(dict(title='Tests (Mann-Whitney, Holm, Cliff delta, bootstrap CI)', head=list(st[0].keys()), rows=[[(f(float(x), 4) if _isnum(x) else x) for x in r.values()] for r in st]))
    elif sid == 'muc7-tran':
        rows = read_csv(out / 'tong-hop-tran.csv'); g = {}
        for r in rows: g.setdefault((int(r['rate']), r['system']), []).append(r)
        body = []
        for (rate, sy), v in sorted(g.items()):
            c = lambda k: [float(x[k]) for x in v if x[k] not in ('', None)]
            body.append([f'{rate:,}', sy, len(v), f"{f(med(c('loss_pct')))} ({f(max(c('loss_pct')))})", f(med(c('stored_per_s')), 0), f"{f(med(c('p50_ms')), 1)} ({f(med(c('p95_ms')), 1)})", f(med(c('cpu_app')), 0)])
        tables.append(dict(title='Table 13 (median, maximum shortfall in brackets)', head=['Rate', 'System', 'Runs', 'Shortfall % (max)', 'Stored/s', 'p50 (p95) ms', 'CPU receiver %'], rows=body))
    elif sid == 'muc7-loi':
        rows = read_csv(out / 'tong-hop-loi.csv'); g = {}
        for r in rows: g.setdefault(r['block'], []).append(r)
        body = []
        for b, v in g.items():
            c = lambda k: [float(x[k]) for x in v]
            rng = lambda k, sc=1, d=1: f"{f(min(c(k)) / sc, d)}-{f(max(c(k)) / sc, d)}"
            body.append([b, len(v), rng('loss_pct_total', 1, 2), rng('loss_pct_after_ack', 1, 2), rng('e2e_p50', 1000), rng('e2e_max', 1000)])
        tables.append(dict(title='Table 12 (range over runs)', head=['Block', 'Runs', 'Not stored %', 'Ack. missing %', 'p50 s', 'Max s'], rows=body))
    files = []
    if out.exists():
        for p in sorted(out.rglob('*.csv'))[:60]:
            files.append(str(p.relative_to(KQ)))
    return {'tables': tables, 'files': files, 'dir': str(out)}

def _isnum(x):
    try: float(x); return True
    except Exception: return False

def tail(sid, n=200):
    p = log_path(sid)
    if not p.exists(): return ''
    return ''.join(p.read_text(encoding='utf-8', errors='replace').splitlines(True)[-n:])

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send(self, body, ctype='application/json', code=200):
        b = body if isinstance(body, bytes) else body.encode('utf-8')
        self.send_response(code); self.send_header('Content-Type', ctype + '; charset=utf-8'); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        path = self.path.split('?')[0]
        if path == '/': return self.send((HERE / 'index.html').read_text(encoding='utf-8'), 'text/html')
        if path == '/api/sections': return self.send(json.dumps(api_sections()))
        if path.startswith('/api/results/'): return self.send(json.dumps(results(path.rsplit('/', 1)[1])))
        if path.startswith('/api/log/'): return self.send(tail(path.rsplit('/', 1)[1]), 'text/plain')
        self.send('not found', 'text/plain', 404)
    def do_POST(self):
        n = int(self.headers.get('Content-Length') or 0)
        body = json.loads(self.rfile.read(n) or b'{}') if n else {}
        if self.path == '/api/start': return self.send(json.dumps(start(body.get('id', ''))))
        if self.path == '/api/stop': return self.send(json.dumps(stop()))
        self.send('not found', 'text/plain', 404)

if __name__ == '__main__':
    srv = ThreadingHTTPServer(('127.0.0.1', PORT), H)
    print(f'V2 launcher: http://localhost:{PORT}  (repository: {ROOT})')
    if '--no-browser' not in sys.argv:
        threading.Timer(1.0, lambda: webbrowser.open(f'http://localhost:{PORT}')).start()
    try: srv.serve_forever()
    except KeyboardInterrupt: pass
