"""Muc 6 (V2): do lap A2, B1 (Spark), B2 (Connect) o 5000, 6000, 7000 log/s, 10 lan moi o, xen ke theo khoi.
5 vong; moi vong chay ca 3 he thong, moi he thong 2 lan o moi muc; thu tu he thong xoay vong de can bang anh huong thu tu.
  python v2\\muc6\\run_all.py
Co the chay lai: khoi nao da co file .done thi bo qua."""
import subprocess, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'v2' / 'ket-qua' / 'muc6'; OUT.mkdir(parents=True, exist_ok=True)
RATES = '5000,6000,7000'
ORDERS = [['a2', 'b1', 'b2'], ['b1', 'b2', 'a2'], ['b2', 'a2', 'b1'], ['a2', 'b2', 'b1'], ['b1', 'a2', 'b2']]
LOG = open(OUT / 'console.txt', 'a', encoding='utf-8')

def log(s):
    line = time.strftime('%d/%m %H:%M:%S ') + s; print(line, flush=True); LOG.write(line + '\n'); LOG.flush()

def cmd(system, rnd):
    out = str(OUT / f'{system}-v{rnd}'); k = 2 * (rnd - 1) + 1
    if system == 'a2':
        return ['python', str(ROOT / 'v2' / 'a2' / 'run_a2.py'), '--rates', RATES, '--reps', '2', '--rep-start', str(k), '--configs', 'goc:1:512', '--prefix', 'M6A2', '--out', out], out
    eng = 'spark' if system == 'b1' else 'connect'
    return ['python', str(ROOT / 'v2' / 'muc3' / 'run_stages.py'), '--engine', eng, '--rates', RATES, '--triggers', '1000', '--reps', '2', '--rep-start', str(k), '--prefix', 'M6' + system.upper(), '--out', out], out

log('BAT DAU muc 6: 5 vong x 3 he thong x 3 muc x 2 lan = 90 lan chay')
for rnd, order in enumerate(ORDERS, 1):
    for system in order:
        c, out = cmd(system, rnd)
        Path(out).mkdir(parents=True, exist_ok=True)
        done = Path(out) / '.done'
        if done.exists():
            log(f'Vong {rnd} {system}: da xong, bo qua'); continue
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
