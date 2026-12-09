"""Chay toan bo phep do (A ghi tung dong, A ghi theo lo, B pipeline, truy van) theo mot cau hinh.

Chay ben trong container la-bench. Dieu khien cac container khac qua Docker socket:
doi CPU/RAM bang Docker API (update), khoi dong lai, chay lenh ben trong (exec).
Bo ban tai LoadGen.java chay ngay trong container nay.
"""
import csv, io, json, os, subprocess, tarfile, threading, time, traceback, urllib.request, urllib.error
from datetime import datetime
from pathlib import Path

import docker
import psycopg2

from i18n import tr, num

OPT = Path('/opt/bench')
LOADGEN = OPT / 'loadgen' / 'LoadGen.java'
DATASET = OPT / 'loadgen' / 'apache_500k.jsonl.gz'
SQL = OPT / 'sql'
DATA = Path(os.environ.get('BENCH_DATA', '/data'))
APP = os.environ.get('APP_URL', 'http://app:8080')
ES = os.environ.get('ES_URL', 'http://elasticsearch:9200')
SPARK_UI = os.environ.get('SPARK_UI', 'http://spark-master:8080')
PG = dict(host=os.environ.get('PG_HOST', 'postgres'), port=5432, user='loguser', password='logpass', dbname='logdb')

A_CONT = ['la-postgres', 'la-app']
B_CONT = ['la-kafka', 'la-elasticsearch', 'la-spark-master', 'la-spark-worker-1', 'la-spark-worker-2']
SVC = {'postgres': 'la-postgres', 'app': 'la-app', 'kafka': 'la-kafka', 'elasticsearch': 'la-elasticsearch',
       'spark_master': 'la-spark-master', 'spark_worker_1': 'la-spark-worker-1', 'spark_worker_2': 'la-spark-worker-2'}
MIN_MEM = {'postgres': 256, 'app': 512, 'kafka': 768, 'elasticsearch': 1024, 'spark_master': 1024,
           'spark_worker_1': 900, 'spark_worker_2': 900}

DEFAULT = {
    'label': 'default',
    'rates': [1000, 2000, 3000, 3500, 4000, 5000, 6000, 7000, 8000],
    'repeats': 5,
    'systems': {'single': True, 'batch': True, 'pipeline': True, 'query_pg': True, 'query_es': True, 'long': True},
    # chay dai: A ghi tung dong, 1 muc tai, 2 lan (bang trong roi bang nap san 'preload' dong)
    'long': {'rate': 2500, 'minutes': 30, 'preload': 10_000_000},
    'resources': {  # cpus, mem (MB): dung cau hinh trong bai bao
        'postgres': [1.0, 512], 'app': [1.5, 768], 'kafka': [1.0, 1024], 'elasticsearch': [1.5, 1200],
        'spark_master': [1.0, 1536], 'spark_worker_1': [0.75, 1024], 'spark_worker_2': [0.75, 1024]},
    'workers': 400, 'rest': 30, 'query_copies': 10, 'query_reps': 10,
}
QUICK = {'rates': [1000, 4000], 'repeats': 2, 'query_copies': 2, 'query_reps': 5,
         'long': {'rate': 2500, 'minutes': 5, 'preload': 1_000_000}}


def vn(v, lang='en'):
    return num(lang, v)


class Stop(Exception):
    pass


class Runner:
    def __init__(self):
        self.dc = docker.from_env(timeout=300)
        self.thread = None
        self.stop_flag = False
        self.state = {'status': 'idle'}
        self.lock = threading.Lock()
        self.lang = 'en'  # language of log lines and messages of the current run (set from the config)

    def t(self, text, **kw):
        return tr(self.lang, text, **kw)

    def n(self, v):
        return num(self.lang, v)

    # ------------------------------------------------------------------ utils
    def log(self, msg):
        line = f'{datetime.now():%H:%M:%S} {msg}'
        print(line, flush=True)
        with self.lock:
            self.state.setdefault('log', []).append(line)
            self.state['log'] = self.state['log'][-300:]
            self.state['step'] = msg
        if self.dir:
            with open(self.dir / 'nhat-ky.txt', 'a', encoding='utf-8') as f:
                f.write(line + '\n')

    def check(self):
        if self.stop_flag:
            raise Stop()

    def sleep(self, s):
        end = time.time() + s
        while time.time() < end:
            self.check()
            time.sleep(min(1, end - time.time()) if end > time.time() else 0)

    def http(self, url, method='GET', body=None, timeout=30, ok404=False):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={'Content-Type': 'application/json'} if data else {})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as e:
            if ok404 and e.code == 404:
                return None
            raise

    def cont(self, name):
        return self.dc.containers.get(name)

    def host_info(self):
        i = self.dc.info()
        return {'cpus': i.get('NCPU'), 'mem_gb': round(i.get('MemTotal', 0) / 2**30, 1),
                'os': i.get('OperatingSystem'), 'docker': i.get('ServerVersion'), 'kernel': i.get('KernelVersion')}

    def preflight(self, cfg, lang='en'):
        """Return (errors, warnings) before a run, in the requested language."""
        t = lambda text, **kw: tr(lang, text, **kw)
        errors, warns = [], []
        try:
            names = {c.name: c for c in self.dc.containers.list(all=True)}
        except Exception as e:
            return [t('Cannot talk to Docker: {e}', e=e)], []
        need = A_CONT + (B_CONT if cfg['systems'].get('pipeline') or cfg['systems'].get('query_es') else [])
        for n in need:
            if n not in names:
                errors.append(t('Container {n} is missing. Run CHAY-CONG-CU.bat (or chay-cong-cu.sh) to start all containers.', n=n))
        if cfg['systems'].get('long'):
            L = cfg.get('long') or DEFAULT['long']
            if int(L['minutes']) < 5:
                errors.append(t('The long run needs at least 5 minutes (the first 3 minutes are warm-up and are not counted).'))
            if int(L['rate']) <= 0 or int(L['preload']) < 0:
                errors.append(t('The long-run rate must be positive and the preload cannot be negative.'))
        info = self.host_info()
        res = cfg['resources']
        for k, (c, m) in res.items():
            if c <= 0 or c > info['cpus']:
                errors.append(t('CPU of {k} must be in the range (0, {cpus}].', k=k, cpus=info['cpus']))
            if m < MIN_MEM[k]:
                errors.append(t('RAM of {k} must be at least {mb} MB.', k=k, mb=MIN_MEM[k]))
        bench_cpu = (self.dc.containers.get('la-bench').attrs['HostConfig'].get('NanoCpus') or 0) / 1e9 if 'la-bench' in names else 0
        b_cpu = sum(res[k][0] for k in res if k != 'postgres') + res['postgres'][0]
        b_mem = sum(res[k][1] for k in res) / 1024
        if b_cpu + bench_cpu > info['cpus']:
            warns.append(t('Total CPU allocated ({b_cpu} + {bench_cpu} for the load generator) exceeds the CPUs Docker sees ({cpus}): containers will compete and the results are less reliable.', b_cpu=f'{b_cpu:.2f}', bench_cpu=f'{bench_cpu:.1f}', cpus=info['cpus']))
        if b_mem > info['mem_gb'] * 0.9:
            warns.append(t('Total RAM allocated ({b_mem} GB) is close to or above the RAM Docker sees ({mem_gb} GB).', b_mem=f'{b_mem:.1f}', mem_gb=info['mem_gb']))
        others = [c.name for c in self.dc.containers.list() if not c.name.startswith('la-')]
        if others:
            warns.append(t('Other containers are running ({names}): they will compete for CPU with the measurement; stop them first.', names=', '.join(others)))
        return errors, warns

    # ------------------------------------------------------------- docker ops
    def apply_limits(self, keys):
        res = self.cfg['resources']
        for k in keys:
            c = self.cont(SVC[k])
            cpus, mem = res[k]
            body = {'NanoCpus': int(cpus * 1e9), 'Memory': int(mem) * 2**20, 'MemorySwap': int(mem) * 2**20}
            # ha RAM xuong duoi muc dang dung se bi tu choi khi container dang chay, nen dung truoc
            if c.status == 'running':
                c.stop(timeout=30)
            self.dc.api._raise_for_status(self.dc.api._post_json(self.dc.api._url('/containers/{0}/update', c.id), data=body))
            self.log(self.t('  {name}: {cpus} CPU, {mem} MB', name=SVC[k], cpus=cpus, mem=mem))

    def start(self, names):
        for n in names:
            c = self.cont(n)
            c.reload()
            if c.status != 'running':
                c.start()

    def stop_cont(self, names):
        for n in names:
            try:
                c = self.cont(n)
                if c.status == 'running':
                    c.stop(timeout=30)
            except docker.errors.NotFound:
                pass

    def wait_healthy(self, name, timeout=600):
        t0 = time.time()
        while time.time() - t0 < timeout:
            self.check()
            c = self.cont(name)
            c.reload()
            h = c.attrs['State'].get('Health', {}).get('Status')
            if h == 'healthy' or (h is None and c.status == 'running'):
                return
            time.sleep(5)
        raise RuntimeError(self.t('{name} is not ready after {timeout} seconds', name=name, timeout=timeout))

    def wait_app(self, timeout=300):
        t0 = time.time()
        while time.time() - t0 < timeout:
            self.check()
            try:
                self.http(APP + '/clock', timeout=5)
                return
            except Exception:
                time.sleep(3)
        raise RuntimeError(self.t('The app does not answer /clock'))

    def exec(self, name, cmd, detach=False, check=True):
        r = self.cont(name).exec_run(cmd, detach=detach)
        if detach:
            return ''
        out = r.output.decode('utf-8', 'replace') if r.output else ''
        if check and r.exit_code != 0:
            raise RuntimeError(self.t('Command inside {name} failed ({code}): {out}', name=name, code=r.exit_code, out=out[-800:]))
        return out

    def put_file(self, name, src, dest_name):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode='w') as t:
            t.add(str(src), arcname=dest_name)
        buf.seek(0)
        self.cont(name).put_archive('/', buf.getvalue())

    # ------------------------------------------------------------- stats
    def sample_stats(self, names, stop_evt, out):
        def one(name):
            try:
                for s in self.cont(name).stats(stream=True, decode=True):
                    if stop_evt.is_set():
                        break
                    try:
                        cd = s['cpu_stats']['cpu_usage']['total_usage'] - s['precpu_stats']['cpu_usage']['total_usage']
                        sd = s['cpu_stats']['system_cpu_usage'] - s['precpu_stats'].get('system_cpu_usage', 0)
                        ncpu = s['cpu_stats'].get('online_cpus') or len(s['cpu_stats']['cpu_usage'].get('percpu_usage') or [1])
                        if sd <= 0 or not s['precpu_stats'].get('system_cpu_usage'):
                            continue
                        mem = s['memory_stats'].get('usage', 0) - s['memory_stats'].get('stats', {}).get('inactive_file', 0)
                        out.append((time.time(), name, cd / sd * ncpu * 100, mem / 2**20))
                    except (KeyError, TypeError):
                        continue
            except Exception:
                pass
        ts = [threading.Thread(target=one, args=(n,), daemon=True) for n in names]
        for t in ts:
            t.start()
        return ts

    def summarize_stats(self, run_id, samples, t0):
        rows = []
        by = {}
        for t, n, cpu, mem in samples:
            if 30 <= t - t0 <= 90:
                by.setdefault(n, []).append((cpu, mem))
        for n, v in sorted(by.items()):
            cpus = [x[0] for x in v]
            rows.append({'run_id': run_id, 'container': n, 'cpu_tb_pct': round(sum(cpus) / len(cpus), 1),
                         'cpu_max_pct': round(max(cpus), 1), 'mem_max_mib': round(max(x[1] for x in v), 1), 'so_mau': len(v)})
        self.append_csv('docker-stats.csv', rows)
        return rows

    # ------------------------------------------------------------- files
    def append_csv(self, name, rows):
        if not rows:
            return
        p = self.dir / name
        new = not p.exists()
        with open(p, 'a', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            if new:
                w.writeheader()
            w.writerows(rows)

    def done_runs(self):
        s = set()
        for n in ('ket-qua-A.csv', 'ket-qua-B.csv', 'chay-dai.csv'):
            p = self.dir / n
            if p.exists():
                s |= {r['run_id'] for r in csv.DictReader(open(p, encoding='utf-8'))}
        return s

    def progress(self, inc=True):
        with self.lock:
            if inc:
                self.state['done'] = self.state.get('done', 0) + 1
            d, t = self.state.get('done', 0), self.state.get('total', 1)
            el = time.time() - self.state['t_start']
            self.state['eta_min'] = round(el / max(d, 1) * (t - d) / 60) if d else None

    # ------------------------------------------------------------- loadgen
    def loadgen(self, run_id, rate, path, duration=None):
        runs = self.dir / 'runs'
        runs.mkdir(exist_ok=True)
        cmd = ['java', '-Xmx1g', str(LOADGEN), '--url', APP, '--file', str(DATASET), '--rate', str(rate),
               '--run-id', run_id, '--path', path, '--workers', str(self.cfg['workers'])]
        if duration:
            cmd += ['--duration', str(duration)]
        with open(runs / f'{run_id}-loadgen.txt', 'w', encoding='utf-8') as f:
            p = subprocess.Popen(cmd, cwd=runs, stdout=f, stderr=subprocess.STDOUT)
            while p.poll() is None:
                if self.stop_flag:
                    p.kill()
                    raise Stop()
                time.sleep(1)
        props = dict(x.split('=', 1) for x in (runs / f'run-{run_id}.properties').read_text().splitlines() if '=' in x)
        return props

    def one_run(self, run_id, rate, path, conts):
        stop_evt, samples = threading.Event(), []
        threads = self.sample_stats(conts, stop_evt, samples)
        t0 = time.time()
        props = self.loadgen(run_id, rate, path)
        stop_evt.set()
        self.summarize_stats(run_id, samples, t0)
        return props

    # ------------------------------------------------------------- phase A
    def pg(self):
        c = psycopg2.connect(**PG)
        c.autocommit = True
        return c

    def metrics_a(self, run_id, rate, mode, props):
        sql = (SQL / 'metrics-csv.sql').read_text().split('\n')
        sql = '\n'.join(l for l in sql if not l.startswith('--'))
        sql = sql.replace(":'run'", "%(run)s").replace(':rate', '%(rate)s')
        with self.pg() as c, c.cursor() as cur:
            cur.execute(sql, {'run': run_id, 'rate': rate})
            vals = cur.fetchone()[0].split(',')
        cols = ['run_id', 'rate', 'can_nhan', 'da_luu', 'ti_le_mat_pct', 'throughput_log_per_s', 'p50_ms', 'p95_ms', 'p99_ms', 'max_ms']
        row = dict(zip(cols, vals))
        row.update({'he_thong': mode, 'http_2xx': props.get('http_2xx'), 'sender_skipped': props.get('skipped'),
                    'visible_errors': props.get('http_failed')})
        return row

    def phase_a(self, plan):
        self.log(self.t('== Phase A: PostgreSQL (the containers of B are stopped so they do not compete for CPU)'))
        self.stop_cont(B_CONT + ['la-redis'])
        self.apply_limits(['postgres', 'app'])
        self.start(['la-postgres'])
        self.wait_healthy('la-postgres')
        self.start(['la-app'])
        self.wait_app()
        with self.pg() as c, c.cursor() as cur:
            cur.execute('TRUNCATE app_log')
        self.log(self.t('One warm-up run at {rate} logs/s (not counted in the results)', rate=self.n(1000)))
        self.one_run('wa-1000', 1000, '/logs', A_CONT + ['la-bench'])
        self.sleep(self.cfg['rest'])
        done = self.done_runs()
        for run_id, rate, mode in plan:
            if run_id in done:
                continue
            self.check()
            path = '/logs' if mode == 'A1' else '/logs-batch'
            with self.pg() as c, c.cursor() as cur:
                cur.execute('TRUNCATE app_log')
            self.log(self.t('{run_id}: {rate} logs/s to {path}', run_id=run_id, rate=rate, path=path))
            props = self.one_run(run_id, rate, path, A_CONT + ['la-bench'])
            row = self.metrics_a(run_id, rate, mode, props)
            self.append_csv('ket-qua-A.csv', [row])
            self.log(self.t('  loss {loss}%  throughput {thr}  p50 {p50} ms  p99 {p99} ms', loss=row['ti_le_mat_pct'], thr=row['throughput_log_per_s'], p50=row['p50_ms'], p99=row['p99_ms']))
            self.progress()
            self.sleep(self.cfg['rest'])
        with self.pg() as c, c.cursor() as cur:
            cur.execute('TRUNCATE app_log')

    # ------------------------------------------------------------- chay dai
    def long_runs(self):
        return self.long_runs_for(self.cfg)

    @staticmethod
    def long_runs_for(cfg):
        L = cfg.get('long') or DEFAULT['long']
        r = int(L['rate'])
        return [(f'pg-long-{r}-trong', 0), (f'pg-long-{r}', int(L['preload']))] if int(L['preload']) > 0 else [(f'pg-long-{r}-trong', 0)]

    def pg_monitor(self, stop_evt, out, t0):
        q = ("SELECT (SELECT count(*) FROM pg_stat_activity WHERE backend_type='autovacuum worker'), "
             "(SELECT checkpoints_timed + checkpoints_req FROM pg_stat_bgwriter)")
        try:
            c = self.pg()
            while not stop_evt.is_set():
                try:
                    with c.cursor() as cur:
                        cur.execute(q)
                        av, ck = cur.fetchone()
                    out.append((time.time() - t0, int(av), int(ck)))
                except Exception:
                    pass
                stop_evt.wait(5)
            c.close()
        except Exception:
            pass

    def phase_long(self):
        L = self.cfg.get('long') or DEFAULT['long']
        rate, minutes = int(L['rate']), int(L['minutes'])
        todo = [x for x in self.long_runs() if x[0] not in self.done_runs()]
        if not todo:
            return
        self.log(self.t('== Long run: A row by row, {rate} logs/s for {minutes} minutes (empty table, then preloaded table)', rate=rate, minutes=minutes))
        self.stop_cont(B_CONT + ['la-redis'])
        self.apply_limits(['postgres', 'app'])
        self.start(['la-postgres'])
        self.wait_healthy('la-postgres')
        self.start(['la-app'])
        self.wait_app()
        self.put_file('la-postgres', SQL / 'nap-bang-lon.sql', 'nap-bang-lon.sql')
        psql = ['psql', '-U', 'loguser', '-d', 'logdb', '-q', '-v', 'ON_ERROR_STOP=1']
        # app vua khoi dong lai: lam nong de lan dau (bang trong) khong bi thiet hon lan sau
        with self.pg() as c, c.cursor() as cur:
            cur.execute('TRUNCATE app_log')
        self.log(self.t('One warm-up run at {rate} logs/s, 90 seconds (not counted in the results)', rate=self.n(rate)))
        self.one_run(f'wl-{rate}', rate, '/logs', A_CONT + ['la-bench'])
        self.sleep(self.cfg['rest'])
        msql = '\n'.join(l for l in (SQL / 'metrics-theo-phut.sql').read_text().split('\n') if not l.startswith('--'))
        msql = msql.replace(":'run'", '%(run)s').replace(':rate', '%(rate)s')
        for run_id, pre in todo:
            self.check()
            with self.pg() as c, c.cursor() as cur:
                cur.execute('TRUNCATE app_log')
            if pre:
                self.log(self.t('{run_id}: preloading {rows} rows into app_log (a few minutes)', run_id=run_id, rows=self.n(pre)))
                self.exec('la-postgres', psql + ['-v', f'n={pre}', '-f', '/nap-bang-lon.sql'])
                with self.pg() as c, c.cursor() as cur:
                    cur.execute('CHECKPOINT')
                self.log(self.t('  waiting 60 seconds for PostgreSQL to flush to disk'))
                self.sleep(60)
            else:
                self.log(self.t('{run_id}: empty table (control run)', run_id=run_id))
            self.log(self.t('  sending {rate} logs/s for {minutes} minutes to /logs', rate=rate, minutes=minutes))
            stop_evt, samples, mon = threading.Event(), [], []
            self.sample_stats(A_CONT + ['la-bench'], stop_evt, samples)
            t0 = time.time()
            threading.Thread(target=self.pg_monitor, args=(stop_evt, mon, t0), daemon=True).start()
            props = self.loadgen(run_id, rate, '/logs', duration=minutes * 60)
            stop_evt.set()
            # so do theo phut
            with self.pg() as c, c.cursor() as cur:
                cur.execute(msql, {'run': run_id, 'rate': rate})
                lines = [r[0] for r in cur.fetchall()]
                cur.execute("SELECT count(*), pg_total_relation_size('app_log') FROM app_log")
                n_rows, size = cur.fetchone()
            cols = ['phut', 'can_nhan', 'da_luu', 'ti_le_mat_pct', 'throughput_log_per_s', 'p50_ms', 'p95_ms', 'p99_ms']
            per = [dict(zip(cols, map(float, l.split(',')))) for l in lines]
            self.append_csv('chay-dai-theo-phut.csv', [{'run_id': run_id, 'nap_san': pre, **{k: (int(v) if k in ('phut', 'can_nhan', 'da_luu') else v) for k, v in p.items()}} for p in per])
            # tai nguyen theo 5 giay
            buckets = {}
            for t, n, cpu, mem in samples:
                b = int((t - t0) // 5) * 5
                if b >= 0:
                    buckets.setdefault(b, {}).setdefault(n, []).append((cpu, mem))
            mon_by = {int(t // 5) * 5: (av, ck) for t, av, ck in mon}
            rows, last = [], (0, None)
            for b in sorted(buckets):
                g = buckets[b]
                f = lambda n, i: round(sum(x[i] for x in g[n]) / len(g[n]), 1) if n in g else ''
                last = mon_by.get(b, last)
                rows.append({'run_id': run_id, 'giay': b, 'pg_cpu_pct': f('la-postgres', 0), 'app_cpu_pct': f('la-app', 0),
                             'bench_cpu_pct': f('la-bench', 0), 'pg_mem_mib': f('la-postgres', 1),
                             'autovacuum_dang_chay': last[0], 'so_checkpoint': last[1] if last[1] is not None else ''})
            self.append_csv('chay-dai-theo-doi.csv', rows)
            # tom tat tu phut 4 (3 phut dau la khoi dong)
            st = [p for p in per if p['phut'] >= 4] or per
            pg_cpu = [r['pg_cpu_pct'] for r in rows if r['giay'] >= 180 and r['pg_cpu_pct'] != '']
            app_cpu = [r['app_cpu_pct'] for r in rows if r['giay'] >= 180 and r['app_cpu_pct'] != '']
            ck = [x[2] for x in mon]
            avg = lambda v: round(sum(v) / len(v), 2) if v else ''
            summ = {'run_id': run_id, 'nap_san': pre, 'rate': rate, 'phut': minutes, 'tong_dong_cuoi': n_rows,
                    'dung_luong_mb': round(size / 2**20), 'ti_le_mat_pct': round(100 * (1 - sum(p['da_luu'] for p in st) / sum(p['can_nhan'] for p in st)), 3),
                    'throughput_log_per_s': avg([p['throughput_log_per_s'] for p in st]), 'p50_ms': avg([p['p50_ms'] for p in st]),
                    'p95_ms': avg([p['p95_ms'] for p in st]), 'p99_ms': avg([p['p99_ms'] for p in st]), 'p99_max_ms': max(p['p99_ms'] for p in st),
                    'pg_cpu_tb_pct': avg(pg_cpu), 'app_cpu_tb_pct': avg(app_cpu),
                    'autovacuum_lan_thay': sum(1 for x in mon if x[1] > 0), 'checkpoint_tang': (max(ck) - min(ck)) if ck else '',
                    'http_2xx': props.get('http_2xx'), 'sender_skipped': props.get('skipped'), 'visible_errors': props.get('http_failed')}
            self.append_csv('chay-dai.csv', [summ])
            self.log(self.t('  from minute 4: loss {loss}%  throughput {thr}  p50 {p50} ms  p99 {p99} ms  PG CPU {cpu}%  final table {rows} rows ({mb} MB)',
                            loss=summ['ti_le_mat_pct'], thr=summ['throughput_log_per_s'], p50=summ['p50_ms'], p99=summ['p99_ms'],
                            cpu=summ['pg_cpu_tb_pct'], rows=self.n(n_rows), mb=summ['dung_luong_mb']))
            with self.pg() as c, c.cursor() as cur:
                cur.execute('TRUNCATE app_log')
            self.progress()
            self.sleep(self.cfg['rest'])

    # ------------------------------------------------------------- query PG
    def phase_query_pg(self):
        if (self.dir / 'truy-van-pg.csv').exists():
            return
        self.log(self.t('== Measuring the 5 queries on PostgreSQL'))
        self.start(['la-postgres'])
        self.wait_healthy('la-postgres')
        self.put_file('la-postgres', DATASET, 'apache_500k.jsonl.gz')
        for f in ('q-nap.sql', 'q-index.sql', 'q-do.sql'):
            self.put_file('la-postgres', SQL / f, f)
        psql = ['psql', '-U', 'loguser', '-d', 'logdb', '-q', '-v', 'ON_ERROR_STOP=1']
        cp, reps = self.cfg['query_copies'], self.cfg['query_reps']
        self.log(self.t('  loading {copies} x 500,000 rows', copies=cp))
        self.exec('la-postgres', psql + ['-v', f'copies={cp}', '-f', '/q-nap.sql'])
        self.exec('la-postgres', psql + ['-c', 'DROP TABLE IF EXISTS q_ketqua'])
        self.log(self.t('  running the 5 queries WITHOUT indexes'))
        self.exec('la-postgres', psql + ['-v', 'nhan=khong-index', '-v', f'reps={reps}', '-f', '/q-do.sql'])
        self.log(self.t('  creating indexes'))
        self.exec('la-postgres', psql + ['-f', '/q-index.sql'])
        self.log(self.t('  running the 5 queries WITH indexes'))
        self.exec('la-postgres', psql + ['-v', 'nhan=co-index', '-v', f'reps={reps}', '-f', '/q-do.sql'])
        q = ("SELECT nhan, cau, count(*) AS so_lan, round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS trung_vi_ms, "
             "round(min(ms), 2) AS min_ms, round(max(ms), 2) AS max_ms, max(ket_qua) AS ket_qua FROM q_ketqua GROUP BY nhan, cau ORDER BY nhan DESC, cau")
        with self.pg() as c, c.cursor() as cur:
            cur.execute(q)
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, map(str, r))) for r in cur.fetchall()]
            cur.execute("SELECT count(*), pg_table_size('log_q'), pg_indexes_size('log_q') FROM log_q")
            n, tb, ix = cur.fetchone()
            cur.execute('DROP TABLE IF EXISTS log_q, q_ketqua')
        self.append_csv('truy-van-pg.csv', rows)
        (self.dir / 'truy-van-pg-kich-thuoc.json').write_text(json.dumps({'docs': n, 'table_mb': tb / 2**20, 'index_mb': ix / 2**20}))
        self.progress()

    # ------------------------------------------------------------- phase B
    def spark_ready(self):
        try:
            sp = self.http(SPARK_UI + '/json/', timeout=5)
        except Exception:
            return False, False
        alive = sum(1 for w in sp.get('workers', []) if w.get('state') == 'ALIVE')
        running = any(a.get('name') == 'logs-kafka-to-elasticsearch' and a.get('state') == 'RUNNING' for a in sp.get('activeapps', []))
        return alive >= 2, running

    def setup_es(self):
        self.http(ES + '/_ingest/pipeline/logs-ingest-time', 'PUT', {'description': 'Stamp the time Elasticsearch receives each log',
                  'processors': [{'set': {'field': 'stored_ts', 'value': '{{_ingest.timestamp}}', 'override': True}}]})
        self.http(ES + '/_index_template/logs-benchmark-template', 'PUT', {
            'index_patterns': ['app-logs-*'], 'priority': 500,
            'template': {'settings': {'number_of_shards': 1, 'number_of_replicas': 0, 'refresh_interval': '1s', 'default_pipeline': 'logs-ingest-time'},
                         'mappings': {'properties': {'run_id': {'type': 'keyword'}, 'log_id': {'type': 'long'}, 'service_id': {'type': 'keyword'},
                                                     'level': {'type': 'keyword'}, 'message': {'type': 'text'},
                                                     'sent_ts': {'type': 'date', 'format': 'epoch_millis'}, 'stored_ts': {'type': 'date'}}}}})

    def phase_b(self, plan):
        self.log(self.t('== Phase B: Kafka, Spark, Elasticsearch'))
        self.apply_limits(['kafka', 'elasticsearch', 'spark_master', 'spark_worker_1', 'spark_worker_2', 'app'])
        self.start(['la-postgres', 'la-kafka', 'la-elasticsearch'])
        self.wait_healthy('la-kafka')
        self.wait_healthy('la-elasticsearch')
        self.start(['la-spark-master'])
        self.sleep(5)
        self.start(['la-spark-worker-1', 'la-spark-worker-2', 'la-app'])
        self.wait_app()
        kt = '/opt/kafka/bin/kafka-topics.sh'
        self.exec('la-kafka', [kt, '--bootstrap-server', 'localhost:9092', '--create', '--if-not-exists', '--topic', 'logs',
                               '--partitions', '2', '--replication-factor', '1'])
        d = self.exec('la-kafka', [kt, '--bootstrap-server', 'localhost:9092', '--describe', '--topic', 'logs'])
        if 'PartitionCount: 2' not in d and 'PartitionCount:2' not in d.replace(' ', ''):
            raise RuntimeError(self.t('Topic logs does not have 2 partitions: {detail}', detail=d[:300]))
        self.setup_es()
        self.log(self.t('  topic logs with 2 partitions, ingest pipeline and index template are ready'))
        t0 = time.time()
        while not self.spark_ready()[0]:
            self.check()
            if time.time() - t0 > 300:
                raise RuntimeError(self.t('Spark does not have 2 ALIVE workers'))
            time.sleep(5)
        self.exec('la-spark-master', ['rm', '-rf', '/tmp/spark-checkpoints'], check=False)
        self.log(self.t('  starting the Spark job (the first time it downloads libraries, which can take a few minutes)'))
        self.exec('la-spark-master', ['/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
                                      '--conf', 'spark.driver.host=spark-master', '--conf', 'spark.driver.bindAddress=0.0.0.0',
                                      '--conf', 'spark.jars.ivy=/tmp/spark-ivy', '--conf', 'spark.executor.memoryOverhead=128m',
                                      '--driver-memory', '512m', '--executor-memory', '512m', '--total-executor-cores', '2',
                                      '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1', '/opt/spark-jobs/logs_to_es.py'],
                  detach=True)
        t0 = time.time()
        while not self.spark_ready()[1]:
            self.check()
            if time.time() - t0 > 600:
                raise RuntimeError(self.t('The Spark job is not RUNNING after 10 minutes'))
            time.sleep(5)
        self.sleep(30)
        conts = ['la-postgres', 'la-app', 'la-bench'] + B_CONT
        self.log(self.t('One warm-up run at {rate} logs/s (not counted in the results)', rate=self.n(1000)))
        self.one_run('wb-1000', 1000, '/logs-kafka', conts)
        self.sleep(65)
        self.http(ES + '/app-logs-wb-1000', 'DELETE', ok404=True)
        done = self.done_runs()
        for run_id, rate, _ in plan:
            if run_id in done:
                continue
            self.check()
            if not self.spark_ready()[1]:
                raise RuntimeError(self.t('The Spark job stopped midway'))
            self.log(self.t('{run_id}: {rate} logs/s to {path}', run_id=run_id, rate=rate, path='/logs-kafka'))
            self.one_run(run_id, rate, '/logs-kafka', conts)
            self.log(self.t('  waiting 60 seconds for the pipeline to drain, then computing the metrics'))
            out = subprocess.run(['python', str(OPT / 'loadgen' / 'metrics_pipeline.py'), '--run-id', run_id, '--rate', str(rate),
                                  '--es', ES, '--wait-drain', '--out', str(self.dir / 'ket-qua-B.csv')],
                                 cwd=self.dir / 'runs', capture_output=True, text=True)
            (self.dir / 'runs' / f'{run_id}-metrics.txt').write_text(out.stdout + out.stderr, encoding='utf-8')
            if out.returncode != 0:
                raise RuntimeError(self.t('Computing the metrics of {run_id} failed: {err}', run_id=run_id, err=out.stderr[-500:]))
            for l in out.stdout.splitlines():
                if l.startswith(('expected=', 'E2E', 'saved from')):
                    self.log('  ' + l)
            self.http(ES + '/app-logs-' + run_id.lower(), 'DELETE', ok404=True)
            self.progress()
            self.sleep(self.cfg['rest'])

    # ------------------------------------------------------------- query ES
    def phase_query_es(self):
        if (self.dir / 'truy-van-es.csv').exists():
            return
        self.log(self.t('== Measuring the 5 queries on Elasticsearch (Spark, Kafka and the app are stopped so they do not compete for CPU)'))
        self.stop_cont(['la-spark-worker-1', 'la-spark-worker-2', 'la-spark-master', 'la-kafka', 'la-app'])
        self.apply_limits(['elasticsearch'])
        self.start(['la-elasticsearch'])
        self.wait_healthy('la-elasticsearch')
        p = subprocess.Popen(['python', str(OPT / 'loadgen' / 'es_query_bench.py'), '--es', ES, '--file', str(DATASET),
                              '--copies', str(self.cfg['query_copies']), '--reps', str(self.cfg['query_reps']), '--out', str(self.dir)],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in p.stdout:
            self.log('  ' + line.rstrip())
            if self.stop_flag:
                p.kill()
                raise Stop()
        if p.wait() != 0:
            raise RuntimeError(self.t('The Elasticsearch query measurement failed'))
        self.http(ES + '/log_q', 'DELETE', ok404=True)
        self.progress()

    # ------------------------------------------------------------- main
    def plan(self, cfg):
        s, A, B = cfg['systems'], [], []
        for r in cfg['rates']:
            for k in range(1, cfg['repeats'] + 1):
                if s.get('single'):
                    A.append((f'pg-{r}-r{k}', r, 'A1'))
                if s.get('batch'):
                    A.append((f'pgb-{r}-r{k}', r, 'A2'))
                if s.get('pipeline'):
                    B.append((f'kf-{r}-r{k}', r, 'B'))
        return A, B

    def start_run(self, cfg, resume_dir=None, lang=None):
        if self.thread and self.thread.is_alive():
            raise RuntimeError(self.t('A measurement is already running'))
        if resume_dir:
            self.dir = Path(resume_dir)
            cfg = json.loads((self.dir / 'cau-hinh.json').read_text())
        else:
            safe = ''.join(ch if ch.isalnum() or ch in '-_' else '-' for ch in cfg.get('label', 'do'))[:40]
            self.dir = DATA / f'{datetime.now():%Y%m%d-%H%M}-{safe}'
            self.dir.mkdir(parents=True, exist_ok=True)
            cfg['may'] = self.host_info()
            cfg['bat_dau'] = datetime.now().isoformat(timespec='seconds')
            (self.dir / 'cau-hinh.json').write_text(json.dumps(cfg, indent=2, ensure_ascii=False))
        self.cfg = cfg
        self.lang = lang or cfg.get('lang', 'en')
        A, B = self.plan(cfg)
        nl = len(self.long_runs()) if cfg['systems'].get('long') else 0
        total = len(A) + len(B) + nl + int(bool(cfg['systems'].get('query_pg'))) + int(bool(cfg['systems'].get('query_es')))
        done = len(self.done_runs()) + int((self.dir / 'truy-van-pg.csv').exists()) + int((self.dir / 'truy-van-es.csv').exists())
        self.stop_flag = False
        self.state = {'status': 'running', 'dir': self.dir.name, 'total': total, 'done': done, 't_start': time.time(), 'log': [], 'eta_min': None}
        self.thread = threading.Thread(target=self._run, args=(A, B), daemon=True)
        self.thread.start()

    def _run(self, A, B):
        status = 'done'
        try:
            (self.dir / 'trang-thai.txt').write_text('running')
            s = self.cfg['systems']
            if A:
                self.phase_a(A)
            if s.get('long'):
                self.phase_long()
            if s.get('query_pg'):
                self.phase_query_pg()
            if B:
                self.phase_b(B)
            if s.get('query_es'):
                self.phase_query_es()
            self.log(self.t('== Drawing charts and building the report'))
            from report import build_report
            build_report(self.dir, self.lang)
            self.log(self.t('DONE. Open the results page.'))
        except Stop:
            status = 'stopped'
            self.log(self.t('Stopped on request. Press "Resume" to continue from where it stopped.'))
        except Exception as e:
            status = 'error'
            self.log(self.t('ERROR: {e}', e=e))
            self.log(traceback.format_exc()[-1500:])
        finally:
            with self.lock:
                self.state['status'] = status
            (self.dir / 'trang-thai.txt').write_text(status)

    dir = None
