"""Muc 8 (V2): lap lai muc 6 tren du lieu ghi KHONG LAP (HDFS_v1).
A2, B1 (Spark), B2 (Connect) o 5000, 6000, 7000 log/s; moi vong chay ca 3 he thong, moi he thong 2 lan o moi muc;
thu tu he thong xoay vong nhu muc 6. Mac dinh 5 vong = 10 lan moi o (khoang 5 gio).
Truoc khi chay: python v2\\muc8\\make_hdfs_jsonl.py (tao loadgen\\hdfs_700k.jsonl.gz).
  python v2\\muc8\\run_all.py [so_vong]
Co the chay lai: khoi nao da co file .done thi bo qua."""
import subprocess, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'v2' / 'ket-qua' / 'muc8'; OUT.mkdir(parents=True, exist_ok=True)
DATA_HOST = ROOT / 'loadgen' / 'hdfs_700k.jsonl.gz'
DATA = '/opt/bench/loadgen/hdfs_700k.jsonl.gz'
RATES = '5000,6000,7000'
ORDERS = [['a2', 'b1', 'b2'], ['b1', 'b2', 'a2'], ['b2', 'a2', 'b1'], ['a2', 'b2', 'b1'], ['b1', 'a2', 'b2']]
ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 5
LOG = open(OUT / 'console.txt', 'a', encoding='utf-8')

def log(s):
    line = time.strftime('%d/%m %H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def cmd(system, rnd):
    out = str(OUT / f'{system}-v{rnd}'); k = 2 * (rnd - 1) + 1
    if system == 'a2':
        return ['python', str(ROOT / 'v2' / 'a2' / 'run_a2.py'), '--rates', RATES, '--reps', '2', '--rep-start', str(k), '--configs', 'goc:1:512', '--prefix', 'M8A2', '--out', out, '--data', DATA], out
    eng = 'spark' if system == 'b1' else 'connect'
    return ['python', str(ROOT / 'v2' / 'muc3' / 'run_stages.py'), '--engine', eng, '--rates', RATES, '--triggers', '1000', '--reps', '2', '--rep-start', str(k), '--prefix', 'M8' + system.upper(), '--out', out, '--data', DATA], out

if not DATA_HOST.exists():
    sys.exit(f'Thieu {DATA_HOST}; chay truoc: python v2\\muc8\\make_hdfs_jsonl.py')
log(f'BAT DAU muc 8 (HDFS khong lap): {ROUNDS} vong x 3 he thong x 3 muc x 2 lan = {ROUNDS * 18} lan chay')
for rnd, order in enumerate(ORDERS[:ROUNDS], 1):
    for system in order:
        c, out = cmd(system, rnd)
        Path(out).mkdir(parents=True, exist_ok=True)
        done = Path(out) / '.done'
        if done.exists():
            log(f'Vong {rnd} {system}: da xong, bo qua'); continue
        subprocess.run(['docker', 'cp', str(DATA_HOST), f'la-bench:{DATA}'], check=True)   # chep du lieu vao container bo ban tai
        for attempt in (1, 2):
            log(f'Vong {rnd} {system}: chay (lan thu {attempt})')
            with open(Path(out) / 'console.txt', 'w', encoding='utf-8') as f:
                r = subprocess.run(c, stdout=f, stderr=subprocess.STDOUT, cwd=str(ROOT))
            txt = (Path(out) / 'console.txt').read_text(encoding='utf-8', errors='replace')
            bad = 'Traceback' in txt or 'RuntimeError' in txt or 'in window 0' in txt
            if r.returncode == 0 and 'XONG' in txt and not bad:
                done.write_text('ok'); log(f'Vong {rnd} {system}: xong'); break
            log(f'Vong {rnd} {system}: LOI (ma {r.returncode}); xem {out}\\console.txt')
            time.sleep(60)
        else:
            log(f'Vong {rnd} {system}: that bai 2 lan, tiep tuc he thong khac')
log('XONG')
