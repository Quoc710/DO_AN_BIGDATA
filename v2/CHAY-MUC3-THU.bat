@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc3-thu 2> nul
where python > v2\ket-qua\muc3-thu\python-where.txt 2>&1
python v2\muc3\run_stages.py --rates 1000 --triggers 1000 --reps 1 --out v2\ket-qua\muc3-thu > v2\ket-qua\muc3-thu\console.txt 2>&1
exit
