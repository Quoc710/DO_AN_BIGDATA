@echo off
cd /d "%~dp0.."
echo %time% dung muc 6 > v2\ket-qua\muc6\dung.txt
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*muc6*run_all.py*' -or $_.CommandLine -like '*muc3*run_stages.py*' -or $_.CommandLine -like '*a2*run_a2.py*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }" >> v2\ket-qua\muc6\dung.txt 2>&1
docker stop la-app la-kafka la-elasticsearch la-spark-master la-spark-worker-1 la-spark-worker-2 la-bench la-postgres la-connect >> v2\ket-qua\muc6\dung.txt 2>&1
docker rm -f la-connect >> v2\ket-qua\muc6\dung.txt 2>&1
echo %time% XONG >> v2\ket-qua\muc6\dung.txt
exit
