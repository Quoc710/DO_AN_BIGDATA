@echo off
cd /d "%~dp0.."
mkdir v2\ket-qua\muc8-thu 2> nul
set LOG=v2\ket-qua\muc8-thu\console.txt
echo BAT DAU %date% %time% > %LOG%
docker info > nul 2>&1 && (echo DOCKER_OK >> %LOG%) || (echo DOCKER_KHONG_CHAY >> %LOG% & exit)
if not exist loadgen\hdfs_700k.jsonl.gz python v2\muc8\make_hdfs_jsonl.py >> %LOG% 2>&1
docker cp loadgen\hdfs_700k.jsonl.gz la-bench:/opt/bench/loadgen/hdfs_700k.jsonl.gz >> %LOG% 2>&1
python v2\a2\run_a2.py --rates 5000 --reps 1 --configs goc:1:512 --prefix M8THU --out v2\ket-qua\muc8-thu --data /opt/bench/loadgen/hdfs_700k.jsonl.gz >> %LOG% 2>&1
echo KET_THUC %date% %time% >> %LOG%
exit
