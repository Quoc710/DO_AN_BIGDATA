"""Muc 5 (V2): A2 (ghi theo lo, /logs-batch) voi ngan sach PostgreSQL khac nhau, cung phien do.
  python v2\\a2\\run_a2.py --rates 1000,3000,5000,6000,8000 --reps 5 --out v2\\ket-qua\\muc5
Cau hinh: 'goc' = PostgreSQL 1 CPU / 512 MB (nhu bai), 'lon' = 5 CPU / 5632 MB (phan con lai cua ngan sach B 6,5 CPU / 6,4 GB).
Bo nhan van 1,5 CPU / 768 MB nhu B. Tham so PostgreSQL (shared_buffers=128MB) KHONG doi."""
import argparse, subprocess, sys, threading, time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument('--rates', default='1000,3000,5000,6000,8000'); ap.add_argument('--reps', type=int, default=5)
ap.add_argument('--configs', default='goc:1:512,lon:5:5632'); ap.add_argument('--out', default='v2/ket-qua/muc5'); ap.add_argument('--rep-start', type=int, default=1); ap.add_argument('--prefix', default='A2'); ap.add_argument('--app-cpus', default='1.5'); ap.add_argument('--app-mem', default='768')
a = ap.parse_args()
OUT = Path(a.out); OUT.mkdir(parents=True, exist_ok=True)
LOG = open(OUT / 'nhat-ky-chay.txt', 'a', encoding='utf-8')
REPO = Path(__file__).resolve().parents[2]
STARTED = []
SAMPLE = ['la-app', 'la-postgres']

def log(s):
    line = time.strftime('%H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f'{cmd} -> {r.returncode}: {r.stdout[-300:]} {r.stderr[-500:]}')
    return r

def bench(*args, check=True, timeout=None, workdir=None):
    return sh(['docker', 'exec'] + (['-w', workdir] if workdir else []) + ['la-bench'] + list(args), check, timeout)

def http_ok(url):
    return bench('python3', '-c', f"import urllib.request;urllib.request.urlopen('{url}',timeout=5)", check=False).returncode == 0

def wait(cond, what, limit=600):
    t0 = time.time()
    while not cond():
        if time.time() - t0 > limit: raise RuntimeError('Het gio cho ' + what)
        time.sleep(5)

def healthy(n):
    return sh(['docker', 'inspect', '--format', '{{.State.Health.Status}}', n], check=False).stdout.strip() == 'healthy'

def running(n):
    return sh(['docker', 'inspect', '--format', '{{.State.Running}}', n], check=False).stdout.strip() == 'true'

def sampler(run_id, stop):
    with open(OUT / f'{run_id}-cpu.csv', 'w') as f:
        f.write('t,name,cpu,mem\n')
        while not stop.is_set():
            r = sh(['docker', 'stats', '--no-stream', '--format', '{{.Name}},{{.CPUPerc}},{{.MemUsage}}'] + SAMPLE, check=False)
            t = int(time.time())
            for l in r.stdout.strip().splitlines(): f.write(f'{t},{l}\n')
            f.flush()

def psql(*args):
    return sh(['docker', 'exec', 'la-postgres', 'psql', '-U', 'loguser', '-d', 'logdb', '-q'] + list(args))

def setup(name, cpus, mem):
    log(f'Cau hinh {name}: PostgreSQL {cpus} CPU, {mem} MB; bo nhan ' + a.app_cpus + ' CPU, ' + a.app_mem + ' MB')
    sh(['docker', 'stop', 'la-app', 'la-postgres'], check=False)
    sh(['docker', 'update', '--cpus', str(cpus), '--memory', f'{mem}m', '--memory-swap', f'{mem}m', 'la-postgres'])
    sh(['docker', 'update', '--cpus', a.app_cpus, '--memory', a.app_mem + 'm', '--memory-swap', a.app_mem + 'm', 'la-app'])
    sh(['docker', 'start', 'la-postgres']); wait(lambda: healthy('la-postgres'), 'postgres')
    sh(['docker', 'start', 'la-app']); wait(lambda: http_ok('http://app:8080/clock'), 'app', 300)
    log(sh(['docker', 'inspect', '--format', '{{.Name}} cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}', 'la-app', 'la-postgres']).stdout.replace('\n', ' ; '))
    log('Gia tri shared_buffers: ' + psql('-t', '-A', '-c', 'show shared_buffers').stdout.strip())

def one_run(run_id, rate, record=True):
    log(f'Chay {run_id}: {rate} log/s')
    psql('-c', 'TRUNCATE app_log')
    stop = threading.Event(); th = threading.Thread(target=sampler, args=(run_id, stop), daemon=True); th.start()
    r = bench('java', '-Xmx1g', '/opt/bench/loadgen/LoadGen.java', '--url', 'http://app:8080', '--file', '/opt/bench/loadgen/apache_500k.jsonl.gz',
              '--rate', str(rate), '--run-id', run_id, '--path', '/logs-batch', '--workers', '400', workdir='/work/muc3/runs', check=False, timeout=900)
    stop.set(); time.sleep(2)
    (OUT / f'{run_id}-loadgen.txt').write_text(r.stdout + r.stderr, encoding='utf-8')
    if record:
        m = psql('-t', '-A', '-v', f'run={run_id}', '-v', f'rate={rate}', '-f', '/metrics-csv.sql').stdout.strip().splitlines()[-1]
        with open(OUT / 'metrics.csv', 'a', encoding='utf-8') as f:
            f.write(f'{run_id},{m}\n')
        log('  ' + m)

try:
    for n in ('la-postgres', 'la-bench'):
        if not running(n): sh(['docker', 'start', n]); STARTED.append(n)
    sh(['docker', 'cp', str(REPO / 'metrics-csv.sql'), 'la-postgres:/metrics-csv.sql'])
    bench('mkdir', '-p', '/work/muc3/runs')
    if not (OUT / 'metrics.csv').exists():
        (OUT / 'metrics.csv').write_text('run_id,run,rate,can_nhan,da_luu,ti_le_mat_pct,throughput,p50_ms,p95_ms,p99_ms,max_ms\n')
    for cfg in a.configs.split(','):
        name, cpus, mem = cfg.split(':')
        setup(name, cpus, mem)
        one_run(f'WU-{name}', 1000, record=False)
        time.sleep(20)
        for rate in [int(x) for x in a.rates.split(',')]:
            for k in range(a.rep_start, a.rep_start + a.reps):
                one_run(f'{a.prefix}-{name}-{rate}-r{k}', rate)
                time.sleep(20)
finally:
    log('Dung cac container da bat')
    sh(['docker', 'stop', 'la-app', 'la-postgres', 'la-bench'], check=False)
    sh(['docker', 'update', '--cpus', '1', '--memory', '512m', '--memory-swap', '512m', 'la-postgres'], check=False)
    sh(['docker', 'update', '--cpus', '1.5', '--memory', '768m', '--memory-swap', '768m', 'la-app'], check=False)
    log('XONG')
