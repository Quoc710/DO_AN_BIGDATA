@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc6 2> nul
python v2\muc6\run_all.py > v2\ket-qua\muc6\console-chinh.txt 2>&1
exit
