@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc5 2> nul
python v2\a2\run_a2.py --rates 1000,3000,5000,6000,8000 --reps 5 --out v2\ket-qua\muc5 > v2\ket-qua\muc5\console.txt 2>&1
exit
