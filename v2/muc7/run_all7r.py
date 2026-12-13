"""Muc 7 (V2): (A) chiu loi, (B) tran that khi tang CPU lop nhan len 3. Chay lai duoc: khoi nao co .done thi bo qua.
  python v2\\muc7\\run_all7.py"""
import subprocess, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'v2' / 'ket-qua' / 'muc7'; OUT.mkdir(parents=True, exist_ok=True)
LOG = open(OUT / 'console-phuc-hoi.txt', 'a', encoding='utf-8')
PY = ROOT / 'v2'

def log(s):
    line = time.strftime('%d/%m %H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def b(engine, extra, out, prefix):
    return ['python', str(PY / 'muc7' / 'run_stages7.py'), '--engine', engine, '--triggers', '1000', '--prefix', prefix, '--out', out] + extra

BLOCKS = []
for kind, eng, pre in [('es', 'spark', 'F7RS'), ('es', 'connect', 'F7RC')]:
    name = f'loi-{eng}-{kind}-phuc-hoi'
    BLOCKS.append((name, ['python', str(PY / 'muc7' / 'run_stages7r.py'), '--engine', eng, '--triggers', '1000', '--prefix', pre, '--out', str(OUT / name),
                          '--rates', '5000', '--reps', '3', '--fault', kind, '--fault-at', '45', '--fault-for', '15', '--recover']))

log(f'BAT DAU muc 7 (phuc hoi): {len(BLOCKS)} khoi')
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
