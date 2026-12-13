@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc4-b1 2> nul
python v2\muc3\run_stages.py --engine spark --rates 1000,2000,3000,3500,4000,5000,6000,7000,8000 --triggers 1000 --reps 5 --out v2\ket-qua\muc4-b1 > v2\ket-qua\muc4-b1\console.txt 2>&1
exit
