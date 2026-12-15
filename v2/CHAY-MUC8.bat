@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc8 2> nul
if not exist loadgen\hdfs_700k.jsonl.gz python v2\muc8\make_hdfs_jsonl.py
python v2\muc8\run_all.py %1 > v2\ket-qua\muc8\console-chinh.txt 2>&1
exit
