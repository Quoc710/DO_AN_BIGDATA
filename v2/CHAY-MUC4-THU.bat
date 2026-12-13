@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc4-thu 2> nul
python v2\muc3\run_stages.py --engine connect --rates 1000,5000 --triggers 0 --reps 1 --out v2\ket-qua\muc4-thu > v2\ket-qua\muc4-thu\console.txt 2>&1
exit
