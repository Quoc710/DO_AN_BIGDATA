"""Muc 3 (V2): do do tre tung giai doan cua pipeline B, thu nhieu chu ky trigger.
Chay tren may Windows (can lenh docker). Dung cac container co san, KHONG sua ma V1.
  python run_stages.py --rates 1000,5000 --triggers 1000,500,200 --reps 3 --out v2\\ket-qua\\muc3
Moi lan chay: LoadGen 90 giay (bo 30 giay dau), cho 65 giay de pipeline xa het, roi tinh."""
import argparse, subprocess, sys, threading, time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument('--rates', default='1000'); ap.add_argument('--triggers', default='1000')
ap.add_argument('--reps', type=int, default=1); ap.add_argument('--out', default='v2/ket-qua/muc3'); ap.add_argument('--no-warmup', action='store_true'); ap.add_argument('--engine', default='spark', choices=['spark', 'connect']); ap.add_argument('--diag', action='store_true'); ap.add_argument('--rep-start', type=int, default=1); ap.add_argument('--prefix', default='ST')
ap.add_argument('--app-cpus', default=''); ap.add_argument('--app-mem', default=''); ap.add_argument('--fault', default='none', choices=['none', 'spark-worker', 'spark-driver', 'connect', 'kafka', 'es'])
ap.add_argument('--recover', action='store_true'); ap.add_argument('--fault-at', type=int, default=45); ap.add_argument('--fault-for', type=int, default=15); ap.add_argument('--out-csv', default='/work/muc3/out/fault.csv')
a = ap.parse_args()
OUT = Path(a.out); OUT.mkdir(parents=True, exist_ok=True)
LOG = open(OUT / 'nhat-ky-chay.txt', 'a', encoding='utf-8')
HERE = Path(__file__).resolve().parents[1] / 'muc3'
STARTED = []
SPARK = ['la-spark-master', 'la-spark-worker-1', 'la-spark-worker-2']
SAMPLE = ['la-app', 'la-kafka', 'la-elasticsearch'] + (SPARK if a.engine == 'spark' else ['la-connect'])

def log(s):
    line = time.strftime('%H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f'{cmd} -> {r.returncode}: {r.stdout[-300:]} {r.stderr[-500:]}')
    return r

def bench(*args, check=True, timeout=None, workdir=None):
    cmd = ['docker', 'exec'] + (['-w', workdir] if workdir else []) + ['la-bench'] + list(args)
    return sh(cmd, check, timeout)

def http_ok(url):
    return bench('python3', '-c', f"import urllib.request;urllib.request.urlopen('{url}',timeout=5)", check=False).returncode == 0

def wait(cond, what, limit=600):
    t0 = time.time()
    while not cond():
        if time.time() - t0 > limit: raise RuntimeError('Het gio cho ' + what)
        time.sleep(5)

def healthy(name):
    r = sh(['docker', 'inspect', '--format', '{{.State.Health.Status}}', name], check=False)
    return r.stdout.strip() == 'healthy'

def spark_state():
    r = bench('python3', '-c', "import urllib.request,json;d=json.load(urllib.request.urlopen('http://spark-master:8080/json/',timeout=5));"
              "print(sum(1 for w in d['workers'] if w['state']=='ALIVE'), any(x['name']=='logs-kafka-to-elasticsearch' and x['state']=='RUNNING' for x in d['activeapps']))", check=False)
    try:
        w, run = r.stdout.split(); return int(w), run == 'True'
    except Exception:
        return 0, False

def start(names):
    for n in names:
        st = sh(['docker', 'inspect', '--format', '{{.State.Running}}', n]).stdout.strip()
        if st != 'true':
            sh(['docker', 'start', n]); STARTED.append(n)

def start_stack():
    log('Bat container ...')
    start(['la-postgres', 'la-kafka', 'la-elasticsearch', 'la-bench'])
    wait(lambda: healthy('la-kafka'), 'kafka'); wait(lambda: healthy('la-elasticsearch'), 'elasticsearch')
    if a.engine == 'spark':
        start(['la-spark-master']); time.sleep(5); start(['la-spark-worker-1', 'la-spark-worker-2', 'la-app'])
    else:
        start(['la-app'])
    wait(lambda: http_ok('http://app:8080/clock'), 'app', 300)
    sh(['docker', 'exec', 'la-kafka', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', '--create', '--if-not-exists',
        '--topic', 'logs', '--partitions', '2', '--replication-factor', '1'])
    bench('mkdir', '-p', '/work/muc3/runs', '/work/muc3/out')
    for f in ('probe.py', 'analyze.py', 'setup_es.py', 'logs_to_es_stages.py'):
        sh(['docker', 'cp', str(HERE / f), f'la-bench:/work/muc3/{f}'])
    sh(['docker', 'cp', str(HERE.parent / 'muc7' / 'analyze7.py'), 'la-bench:/work/muc3/analyze7.py'])
    if a.app_cpus:
        sh(['docker', 'update', '--cpus', a.app_cpus, '--memory', a.app_mem + 'm', '--memory-swap', a.app_mem + 'm', 'la-app'])
        log(f'la-app dat {a.app_cpus} CPU, {a.app_mem} MB')
    log(bench('python3', '/work/muc3/setup_es.py').stdout.strip().replace('\n', ' | '))
    log('Gioi han tai nguyen: ' + sh(['docker', 'inspect', '--format', '{{.Name}} cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}'] + ['la-app', 'la-kafka', 'la-elasticsearch'] + SPARK).stdout.replace('\n', ' ; '))

def submit_spark(trigger):
    sh(['docker', 'exec', '-d', 'la-spark-master', '/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
        '--conf', 'spark.driver.host=spark-master', '--conf', 'spark.driver.bindAddress=0.0.0.0', '--conf', 'spark.jars.ivy=/tmp/spark-ivy',
        '--conf', 'spark.executor.memoryOverhead=128m', '--driver-memory', '512m', '--executor-memory', '512m', '--total-executor-cores', '2',
        '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1', '/tmp/logs_to_es_stages.py', str(trigger)])

def start_spark(trigger):
    log(f'Khoi dong Spark voi trigger {trigger} ms')
    sh(['docker', 'restart'] + SPARK)
    wait(lambda: spark_state()[0] >= 2, 'worker Spark', 300)
    sh(['docker', 'exec', 'la-spark-master', 'rm', '-rf', '/tmp/spark-checkpoints'], check=False)
    sh(['docker', 'cp', str(HERE / 'logs_to_es_stages.py'), 'la-spark-master:/tmp/logs_to_es_stages.py'])
    submit_spark(trigger)
    wait(lambda: spark_state()[1], 'job Spark', 600)
    time.sleep(30)

def start_connect():
    log('Khoi dong Kafka Connect (B2)')
    net = sh(['docker', 'inspect', '-f', '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}', 'la-kafka']).stdout.strip()
    sh(['docker', 'rm', '-f', 'la-connect'], check=False)
    env = {'CONNECT_BOOTSTRAP_SERVERS': 'kafka:29092', 'CONNECT_REST_ADVERTISED_HOST_NAME': 'connect', 'CONNECT_GROUP_ID': 'la-connect',
           'CONNECT_CONFIG_STORAGE_TOPIC': '_connect-configs', 'CONNECT_OFFSET_STORAGE_TOPIC': '_connect-offsets', 'CONNECT_STATUS_STORAGE_TOPIC': '_connect-status',
           'CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR': '1', 'CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR': '1', 'CONNECT_STATUS_STORAGE_REPLICATION_FACTOR': '1',
           'CONNECT_KEY_CONVERTER': 'org.apache.kafka.connect.storage.StringConverter', 'CONNECT_VALUE_CONVERTER': 'org.apache.kafka.connect.json.JsonConverter',
           'CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE': 'false', 'KAFKA_HEAP_OPTS': '-Xms512m -Xmx1g', 'CONNECT_CONSUMER_AUTO_OFFSET_RESET': 'latest'}
    cmd = ['docker', 'run', '-d', '--name', 'la-connect', '--network', net, '--network-alias', 'connect', '--cpus', '2.5', '--memory', '3584m', '--memory-swap', '3584m']
    for k, v in env.items(): cmd += ['-e', f'{k}={v}']
    sh(cmd + ['la-connect-img']); STARTED.append('la-connect')
    wait(lambda: http_ok('http://connect:8083/connectors'), 'Connect REST', 300)
    sh(['docker', 'cp', str(HERE.parent / 'b2' / 'connector.json'), 'la-bench:/work/muc3/connector.json'])
    bench('python3', '-c', "import urllib.request;urllib.request.urlopen(urllib.request.Request('http://connect:8083/connectors/logs-es-sink',method='DELETE'))", check=False)
    time.sleep(3)
    for i in range(24):
        r = sh(['docker', 'exec', 'la-kafka', '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'localhost:9092', '--group', 'connect-logs-es-sink',
                '--topic', 'logs', '--reset-offsets', '--to-latest', '--execute'], check=False)
        if r.returncode == 0 and 'Error' not in r.stdout + r.stderr:
            log('Dat offset group connect-logs-es-sink ve cuoi topic (bo backlog cu)'); break
        time.sleep(5)
    else:
        raise RuntimeError('Khong dat duoc offset ve cuoi topic: ' + r.stdout[-300:] + r.stderr[-300:])
    mk_index()
    log(bench('python3', '-c', "import urllib.request,urllib.error,json;r=urllib.request.Request('http://connect:8083/connectors',data=open('/work/muc3/connector.json','rb').read(),headers={'Content-Type':'application/json'},method='POST');exec('try:\\n print(urllib.request.urlopen(r,timeout=60).status)\\nexcept urllib.error.HTTPError as e:\\n print(e.code, e.read().decode()[:1500])')").stdout.strip())
    def running():
        r = bench('python3', '-c', "import urllib.request,json;d=json.load(urllib.request.urlopen('http://connect:8083/connectors/logs-es-sink/status',timeout=5));print(d['connector']['state'],[t['state'] for t in d['tasks']])", check=False)
        log('  ' + r.stdout.strip()); return 'RUNNING' in r.stdout and 'FAILED' not in r.stdout and r.stdout.count('RUNNING') >= 3
    wait(running, 'connector RUNNING', 300)
    time.sleep(30)

def sampler(run_id, stop):
    with open(OUT / f'{run_id}-cpu.csv', 'w') as f:
        f.write('t,name,cpu,mem\n')
        while not stop.is_set():
            r = sh(['docker', 'stats', '--no-stream', '--format', '{{.Name}},{{.CPUPerc}},{{.MemUsage}}'] + SAMPLE, check=False)
            t = int(time.time())
            for l in r.stdout.strip().splitlines(): f.write(f'{t},{l}\n')
            f.flush()

def mk_index():
    sh(['docker', 'exec', 'la-bench', 'python3', '-c', "import urllib.request\nr=urllib.request.Request('http://elasticsearch:9200/app-logs-connect',data=b'{}',headers={'Content-Type':'application/json'},method='PUT')\ntry: urllib.request.urlopen(r)\nexcept Exception as e: print(e)"], check=False)

def IDX(run_id):
    return 'app-logs-connect' if a.engine == 'connect' else 'app-logs-' + run_id.lower()

def one_run(run_id, rate, trigger, analyze=True):
    log(f'Chay {run_id}: {rate} log/s, trigger {trigger} ms')
    bench('rm', '-f', f'/work/muc3/runs/{run_id}.stop')
    sh(['docker', 'exec', 'la-bench', 'python3', '-c', f"import urllib.request\ntry: urllib.request.urlopen(urllib.request.Request('http://elasticsearch:9200/{IDX(run_id)}',method='DELETE'))\nexcept Exception: pass"], check=False)
    if a.engine == 'connect': mk_index()
    stop = threading.Event(); th = threading.Thread(target=sampler, args=(run_id, stop), daemon=True); th.start()
    sh(['docker', 'exec', '-d', 'la-bench', 'python3', '/work/muc3/probe.py', '--index', IDX(run_id),
        '--out', f'/work/muc3/runs/{run_id}-probe.csv', '--stop-file', f'/work/muc3/runs/{run_id}.stop'])
    r = bench('java', '-Xmx1g', '/opt/bench/loadgen/LoadGen.java', '--url', 'http://app:8080', '--file', '/opt/bench/loadgen/apache_500k.jsonl.gz',
              '--rate', str(rate), '--run-id', run_id, '--path', '/logs-kafka', '--workers', '400', workdir='/work/muc3/runs', check=False, timeout=900)
    open(OUT / f'{run_id}-loadgen.txt', 'w', encoding='utf-8').write(r.stdout + r.stderr)
    stop.set()  # CPU chi lay trong luc chay tai
    log('  cho 65 giay de pipeline xa het')
    time.sleep(65)
    bench('touch', f'/work/muc3/runs/{run_id}.stop')
    time.sleep(1)
    if analyze:
        r = bench('python3', '/work/muc3/analyze.py', '--engine', a.engine, '--run-id', run_id, '--rate', str(rate), '--trigger', str(trigger), check=False, timeout=600)
        out = r.stdout + r.stderr
        open(OUT / f'{run_id}-phan-tich.txt', 'w', encoding='utf-8').write(out)
        for l in out.splitlines(): log('  ' + l)
        if 'in window 0' in out: raise RuntimeError('Khong co log nao trong cua so do cua ' + run_id)
    sh(['docker', 'exec', 'la-bench', 'python3', '-c', f"import urllib.request;urllib.request.urlopen(urllib.request.Request('http://elasticsearch:9200/{IDX(run_id)}',method='DELETE'))"], check=False)

def diag():
    out = []
    send = "import urllib.request,json,time\nfor i in range(1,21):\n    b=json.dumps({'run_id':'DIAG','log_id':i,'service_id':'s','level':'info','message':'hello '+str(i),'sent_ts':int(time.time()*1000)}).encode()\n    r=urllib.request.Request('http://app:8080/logs-kafka',data=b,headers={'Content-Type':'application/json'},method='POST')\n    print(urllib.request.urlopen(r).status,end=' ')\n"
    out.append('send: ' + bench('python3', '-c', send, check=False).stdout)
    time.sleep(25)
    out.append('status: ' + bench('python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://connect:8083/connectors/logs-es-sink/status').read().decode())", check=False).stdout)
    out.append('indices: ' + bench('python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://elasticsearch:9200/_cat/indices?v').read().decode())", check=False).stdout)
    out.append('connect logs:\n' + sh(['docker', 'logs', '--tail', '150', 'la-connect'], check=False).stdout[-6000:] + sh(['docker', 'logs', '--tail', '150', 'la-connect'], check=False).stderr[-6000:])
    out.append('lag:\n' + sh(['docker', 'exec', 'la-kafka', '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'localhost:9092', '--describe', '--group', 'connect-logs-es-sink'], check=False).stdout)
    out.append('topic offsets:\n' + sh(['docker', 'exec', 'la-kafka', '/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'localhost:9092', '--topic', 'logs'], check=False).stdout)
    (OUT / 'diag.txt').write_text('\n'.join(out), encoding='utf-8')

def connect_ok():
    r = bench('python3', '-c', "import urllib.request,json;d=json.load(urllib.request.urlopen('http://connect:8083/connectors/logs-es-sink/status',timeout=5));print(d['connector']['state'],[t['state'] for t in d['tasks']])", check=False)
    return r.stdout.count('RUNNING') >= 3 and 'FAILED' not in r.stdout

def ensure_up(trigger):
    for n in ('la-kafka', 'la-elasticsearch'):
        if not healthy(n):
            log(f'  {n} chua khoe, bat lai'); sh(['docker', 'start', n], check=False); wait(lambda: healthy(n), n, 300)
    start(['la-app', 'la-bench'])
    wait(lambda: http_ok('http://app:8080/clock'), 'app', 300)
    bench('python3', '/work/muc3/setup_es.py', check=False)
    if a.engine == 'spark':
        w, run = spark_state()
        if w < 2 or not run:
            log('  job Spark khong con chay, khoi dong lai (checkpoint moi)'); start_spark(a.trigger_now)
    elif not connect_ok():
        log('  Connect khong con chay, khoi dong lai'); start_connect()

def inject(kind, run_id):
    time.sleep(a.fault_at)
    log(f'  [{run_id}] GAY LOI {kind} trong {a.fault_for} giay')
    c = {'spark-worker': 'la-spark-worker-1', 'spark-driver': 'la-spark-master', 'connect': 'la-connect', 'kafka': 'la-kafka', 'es': 'la-elasticsearch'}[kind]
    sh(['docker', 'kill', c], check=False)
    time.sleep(a.fault_for)
    sh(['docker', 'start', c], check=False)
    if kind == 'spark-driver':
        try:
            wait(lambda: spark_state()[0] >= 2, 'worker Spark dang ky lai', 180)
            submit_spark(a.trigger_now)
            log('  da nop lai job Spark voi checkpoint cu')
        except Exception as e:
            log('  khong nop lai duoc job Spark: ' + str(e))
    if kind in ('kafka', 'es'):
        try: wait(lambda: healthy(c), c, 240)
        except Exception as e: log('  ' + str(e))
    if a.recover and kind in ('es', 'kafka', 'connect'):
        time.sleep(5)
        if a.engine == 'spark':
            w, run = spark_state()
            if not run:
                try:
                    submit_spark(a.trigger_now); log('  [phuc hoi] job Spark da chet, nop lai voi checkpoint cu')
                except Exception as e: log('  [phuc hoi] loi nop lai: ' + str(e))
            else: log('  [phuc hoi] job Spark van chay, khong can nop lai')
        else:
            r = bench('python3', '-c', "import urllib.request;r=urllib.request.Request('http://connect:8083/connectors/logs-es-sink/restart?includeTasks=true&onlyFailed=true',method='POST');print(urllib.request.urlopen(r,timeout=60).status)", check=False)
            log('  [phuc hoi] restart task Connect bi loi: ' + (r.stdout + r.stderr).strip()[-200:])
    log(f'  [{run_id}] ket thuc phan gay loi')

def one_run(run_id, rate, trigger, analyze=True):
    a.trigger_now = trigger
    fault = a.fault if analyze else 'none'
    log(f'Chay {run_id}: {rate} log/s, trigger {trigger} ms, loi: {fault}')
    ensure_up(trigger)
    bench('rm', '-f', f'/work/muc3/runs/{run_id}.stop')
    sh(['docker', 'exec', 'la-bench', 'python3', '-c', f"import urllib.request\ntry: urllib.request.urlopen(urllib.request.Request('http://elasticsearch:9200/{IDX(run_id)}',method='DELETE'))\nexcept Exception: pass"], check=False)
    if a.engine == 'connect': mk_index()
    stop = threading.Event(); th = threading.Thread(target=sampler, args=(run_id, stop), daemon=True); th.start()
    sh(['docker', 'exec', '-d', 'la-bench', 'python3', '/work/muc3/probe.py', '--index', IDX(run_id),
        '--out', f'/work/muc3/runs/{run_id}-probe.csv', '--stop-file', f'/work/muc3/runs/{run_id}.stop'])
    ft = None
    if fault != 'none':
        ft = threading.Thread(target=inject, args=(fault, run_id), daemon=True); ft.start()
    r = bench('java', '-Xmx1g', '/opt/bench/loadgen/LoadGen.java', '--url', 'http://app:8080', '--file', '/opt/bench/loadgen/apache_500k.jsonl.gz',
              '--rate', str(rate), '--run-id', run_id, '--path', '/logs-kafka', '--workers', '400', workdir='/work/muc3/runs', check=False, timeout=900)
    open(OUT / f'{run_id}-loadgen.txt', 'w', encoding='utf-8').write(r.stdout + r.stderr)
    stop.set()
    if ft is not None: ft.join(timeout=400)
    wait_s = (240 if a.recover else 120) if fault != 'none' else 65
    log(f'  cho {wait_s} giay de pipeline xa het')
    time.sleep(wait_s)
    bench('touch', f'/work/muc3/runs/{run_id}.stop')
    time.sleep(1)
    if analyze:
        if a.fault_mode:
            r = bench('python3', '/work/muc3/analyze7.py', '--engine', a.engine, '--run-id', run_id, '--rate', str(rate), '--fault', fault, '--out', a.out_csv, check=False, timeout=900)
        else:
            r = bench('python3', '/work/muc3/analyze.py', '--engine', a.engine, '--run-id', run_id, '--rate', str(rate), '--trigger', str(trigger), check=False, timeout=600)
        out = r.stdout + r.stderr
        open(OUT / f'{run_id}-phan-tich.txt', 'w', encoding='utf-8').write(out)
        for l in out.splitlines(): log('  ' + l)
        if 'in window 0' in out: raise RuntimeError('Khong co log nao trong cua so do cua ' + run_id)
    sh(['docker', 'exec', 'la-bench', 'python3', '-c', f"import urllib.request;urllib.request.urlopen(urllib.request.Request('http://elasticsearch:9200/{IDX(run_id)}',method='DELETE'))"], check=False)

a.fault_mode = a.fault != 'none'

try:
    start_stack()
    if a.diag:
        start_connect(); diag(); sys.exit(0)
    for trig in [int(x) for x in a.triggers.split(',')]:
        if a.engine == 'spark': start_spark(trig)
        else: start_connect()
        if not a.no_warmup:
            one_run(f'WU{a.prefix}-{trig}', 1000, trig, analyze=False)
        for rate in [int(x) for x in a.rates.split(',')]:
            for k in range(a.rep_start, a.rep_start + a.reps):
                one_run(f'{a.prefix}-{rate}-{trig}-r{k}', rate, trig)
                time.sleep(20)
    sh(['docker', 'cp', 'la-bench:/work/muc3/out/stages.csv', str(OUT / 'stages.csv')], check=False)
    sh(['docker', 'cp', 'la-bench:/work/muc3/runs/.', str(OUT / 'runs')], check=False)
finally:
    log('Dung cac container da bat')
    sh(['docker', 'update', '--cpus', '1.5', '--memory', '768m', '--memory-swap', '768m', 'la-app'], check=False)
    sh(['docker', 'stop'] + SPARK + [n for n in STARTED if n not in SPARK], check=False)
    sh(['docker', 'rm', '-f', 'la-connect'], check=False)
    log('XONG')
