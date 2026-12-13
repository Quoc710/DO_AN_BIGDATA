@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc7 2> nul
python v2\muc7\run_all7.py > v2\ket-qua\muc7\console-chinh.txt 2>&1
exit
