@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc4-diag 2> nul
python v2\muc3\run_stages.py --engine connect --diag --triggers 0 --out v2\ket-qua\muc4-diag > v2\ket-qua\muc4-diag\console.txt 2>&1
exit
