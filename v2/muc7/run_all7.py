"""Muc 7 (V2): (A) chiu loi, (B) tran that khi tang CPU lop nhan len 3. Chay lai duoc: khoi nao co .done thi bo qua.
  python v2\\muc7\\run_all7.py"""
import subprocess, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'v2' / 'ket-qua' / 'muc7'; OUT.mkdir(parents=True, exist_ok=True)
LOG = open(OUT / 'console.txt', 'a', encoding='utf-8')
PY = ROOT / 'v2'

def log(s):
    line = time.strftime('%d/%m %H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def b(engine, extra, out, prefix):
    return ['python', str(PY / 'muc7' / 'run_stages7.py'), '--engine', engine, '--triggers', '1000', '--prefix', prefix, '--out', out] + extra

BLOCKS = []
# A. chiu loi: toc do 5000 log/s, 3 lan moi loai loi, gay loi o giay 45 trong 15 giay
for kind, eng, pre in [('spark-worker', 'spark', 'F7SW'), ('spark-driver', 'spark', 'F7SD'), ('kafka', 'spark', 'F7SK'), ('es', 'spark', 'F7SE'),
                       ('connect', 'connect', 'F7CC'), ('kafka', 'connect', 'F7CK'), ('es', 'connect', 'F7CE')]:
    name = f'loi-{eng}-{kind}'
    BLOCKS.append((name, b(eng, ['--rates', '5000', '--reps', '3', '--fault', kind, '--fault-at', '45', '--fault-for', '15'], str(OUT / name), pre)))
# B. tran that: CPU lop nhan 3 (A2: PostgreSQL van 1 CPU / 512 MB)
CR = '7000,8000,10000,12000'
BLOCKS.append(('tran-a2', ['python', str(PY / 'muc7' / 'run_a27.py'), '--rates', CR, '--reps', '3', '--configs', 'goc:1:512', '--app-cpus', '3', '--app-mem', '1536', '--prefix', 'M7A2', '--out', str(OUT / 'tran-a2')]))
BLOCKS.append(('tran-b1', b('spark', ['--rates', CR, '--reps', '3', '--app-cpus', '3', '--app-mem', '1536'], str(OUT / 'tran-b1'), 'M7B1')))
BLOCKS.append(('tran-b2', b('connect', ['--rates', CR, '--reps', '3', '--app-cpus', '3', '--app-mem', '1536'], str(OUT / 'tran-b2'), 'M7B2')))

log(f'BAT DAU muc 7: {len(BLOCKS)} khoi')
for name, c in BLOCKS:
    out = OUT / name; out.mkdir(parents=True, exist_ok=True)
    if (out / '.done').exists():
        log(f'{name}: da xong, bo qua'); continue
    for attempt in (1, 2):
        log(f'{name}: chay (lan thu {attempt})')
        with open(out / 'console.txt', 'w', encoding='utf-8') as f:
            r = subprocess.run(c, stdout=f, stderr=subprocess.STDOUT, cwd=str(ROOT))
        txt = (out / 'console.txt').read_text(encoding='utf-8', errors='replace')
        bad = 'Traceback' in txt or 'RuntimeError' in txt
        if r.returncode == 0 and 'XONG' in txt and not bad:
            (out / '.done').write_text('ok'); log(f'{name}: xong'); break
        log(f'{name}: LOI (ma {r.returncode}); xem {out}\\console.txt')
        time.sleep(60)
    else:
        log(f'{name}: that bai 2 lan, tiep tuc khoi khac')
log('XONG')
