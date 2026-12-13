@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc3 2> nul
python v2\muc3\run_stages.py --rates 1000,5000 --triggers 1000,500,200 --reps 3 --out v2\ket-qua\muc3 > v2\ket-qua\muc3\console.txt 2>&1
exit
