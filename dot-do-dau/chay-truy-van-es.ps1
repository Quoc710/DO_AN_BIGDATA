# Do 5 cau truy van tren Elasticsearch (doi chung voi chay-truy-van.ps1 cua PostgreSQL).
#   Nap 5 trieu document vao index log_q (giong bang log_q ben PostgreSQL), force merge,
#   roi chay 5 cau, moi cau 2 lan khoi dong + 10 lan do, lay trung vi truong took.
# Can: Elasticsearch dang chay (docker compose --profile streaming up -d) va Python 3.
# Nen tat Spark/Kafka/app trong luc do de Elasticsearch khong bi tranh CPU:
#   docker stop la-spark-master la-spark-worker-1 la-spark-worker-2 la-kafka la-app
# Cach chay (PowerShell, thu muc DO_AN_BIGDATA):
#   powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-truy-van-es.ps1
#   Chi do lai, khong nap lai:  powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-truy-van-es.ps1 -SkipLoad
# Mat khoang 10-30 phut (phan lon la luc nap).

param([int]$Copies = 10, [int]$Reps = 10, [switch]$SkipLoad)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
try { $h = Invoke-RestMethod -TimeoutSec 5 http://localhost:9200/_cluster/health }
catch { Write-Host "LOI: Elasticsearch (cong 9200) chua chay." -ForegroundColor Red; exit 1 }
$args2 = @("loadgen/es_query_bench.py", "--copies", "$Copies", "--reps", "$Reps")
if ($SkipLoad) { $args2 += "--skip-load" }
python @args2
if ($LASTEXITCODE -ne 0) { Write-Host "LOI: do truy van khong duoc." -ForegroundColor Red; exit 1 }
Import-Csv ket-qua\truy-van-es.csv | Format-Table -AutoSize
Write-Host "XONG. Gui file ket-qua\truy-van-es.csv cho Claude." -ForegroundColor Green
