@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc5-thu 2> nul
python v2\a2\run_a2.py --rates 5000 --reps 1 --out v2\ket-qua\muc5-thu > v2\ket-qua\muc5-thu\console.txt 2>&1
exit
