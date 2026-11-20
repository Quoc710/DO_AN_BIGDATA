# Chay tu dong toan bo phan do he thong B. Moi thu in ra deu duoc luu vao ket-qua\pipeline\tu-dong-<Phase>.log
#   -Phase thu        : cap nhat code (neu chua), bat Kafka/Spark/Elasticsearch/app, tao topic + template,
#                       bat job Spark, chay thu 1 lan o 1000 log/s.
#   -Phase chinh-thuc : (dam bao he thong dang chay) do 6 muc x 5 lan, roi do 5 cau truy van tren Elasticsearch.
param([ValidateSet("thu", "chinh-thuc")][string]$Phase = "thu")
$ErrorActionPreference = "Continue"
$root = (Split-Path -Parent $PSScriptRoot)
$here = $PSScriptRoot
Set-Location $root
New-Item -ItemType Directory -Force -Path (Join-Path $root "ket-qua\pipeline") | Out-Null
$log = Join-Path $root "ket-qua\pipeline\tu-dong-$Phase.log"
$done = Join-Path $root "ket-qua\pipeline\XONG-$Phase.txt"
Remove-Item -ErrorAction SilentlyContinue $done
Start-Transcript -Path $log -Force | Out-Null
function Step($m) { Write-Host ""; Write-Host "==> $(Get-Date -Format HH:mm:ss) $m" -ForegroundColor Cyan }
function Fail($m) { Write-Host "LOI: $m" -ForegroundColor Red; "LOI: $m" | Out-File -Encoding utf8 $done; Stop-Transcript | Out-Null; Read-Host "Nhan Enter de dong"; exit 1 }

Step "Kiem tra code"
if (-not (Test-Path (Join-Path $here "chay-pipeline.ps1"))) {
    if (Test-Path (Join-Path $root "_cap-nhat\ap-dung.ps1")) {
        & (Join-Path $root "_cap-nhat\ap-dung.ps1") 2>&1 | Out-Host
        git commit -q -m "Hoan thien pipeline va bao cao final" 2>&1 | Out-Host
    }
    if (-not (Test-Path (Join-Path $here "chay-pipeline.ps1"))) { Fail "Chua cap nhat duoc code (git pull loi?)." }
}
Write-Host "Code da cap nhat."

Step "Kiem tra Python va Docker"
$py = (python --version) 2>&1
if ("$py" -notmatch "Python 3") { Fail "Chua co Python 3. Cai tu python.org (tick Add python.exe to PATH) roi chay lai." }
Write-Host $py
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    $dd = "C:\Program Files\Docker\Docker\Docker Desktop.exe"
    if (Test-Path $dd) { Write-Host "Dang mo Docker Desktop..."; Start-Process $dd }
    for ($i = 0; $i -lt 60; $i++) { Start-Sleep 5; docker info *> $null; if ($LASTEXITCODE -eq 0) { break } }
    if ($LASTEXITCODE -ne 0) { Fail "Docker chua chay." }
}
Write-Host "Docker dang chay."

Step "Bat he thong B (lan dau tai image, co the mat 10-20 phut)"
docker compose --profile streaming --profile app up -d --build 2>&1 | Out-Host
foreach ($c in "la-kafka", "la-elasticsearch") {
    $ok = $false
    for ($i = 0; $i -lt 120; $i++) {
        $s = "$(docker inspect -f '{{.State.Health.Status}}' $c 2>$null)".Trim()
        if ($s -eq "healthy") { $ok = $true; break }
        if ($i % 6 -eq 0) { Write-Host "  cho $c ... ($s)" }
        Start-Sleep 5
    }
    if (-not $ok) { Fail "$c khong healthy sau 10 phut." }
    Write-Host "  $c healthy"
}
$ok = $false
for ($i = 0; $i -lt 60; $i++) {
    try { $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 http://localhost:8085/clock; Write-Host "App: $($r.Content)"; $ok = $true; break } catch { Start-Sleep 3 }
}
if (-not $ok) { Fail "App cong 8085 khong tra loi." }
if (docker ps -q -f name=la-redis) { docker stop la-redis | Out-Null }

Step "Tao topic Kafka va cau hinh Elasticsearch"
docker exec la-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic logs --partitions 2 --replication-factor 1 2>&1 | Out-Host
$d = "$(docker exec la-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic logs 2>&1)"
if ($d -notmatch "PartitionCount:\s*2") { Fail "Topic logs khong co 2 partition: $d" }
Write-Host "Topic logs: 2 partition."
python (Join-Path $root "spark-jobs\setup_es.py") 2>&1 | Out-Host
if ($LASTEXITCODE -ne 0) { Fail "setup_es.py loi." }

Step "Bat job Spark"
function SparkRunning {
    try {
        $sp = Invoke-RestMethod -TimeoutSec 5 http://localhost:8081/json/
        $a = @($sp.activeapps | Where-Object { $_.name -eq "logs-kafka-to-elasticsearch" -and $_.state -eq "RUNNING" })
        $w = @($sp.workers | Where-Object { $_.state -eq "ALIVE" })
        return ($a.Count -ge 1 -and $w.Count -ge 2)
    } catch { return $false }
}
if (-not (SparkRunning)) {
    $sparkArgs = @("exec", "la-spark-master", "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
        "--deploy-mode", "client", "--conf", "spark.driver.host=spark-master", "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.jars.ivy=/tmp/spark-ivy", "--conf", "spark.executor.memoryOverhead=128m",
        "--driver-memory", "512m", "--executor-memory", "512m", "--total-executor-cores", "2",
        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1", "/opt/spark-jobs/logs_to_es.py")
    Start-Process -FilePath "docker" -ArgumentList $sparkArgs -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $root "ket-qua\pipeline\spark-job.out.log") `
        -RedirectStandardError (Join-Path $root "ket-qua\pipeline\spark-job.err.log") | Out-Null
    $ok = $false
    for ($i = 0; $i -lt 60; $i++) { Start-Sleep 5; if (SparkRunning) { $ok = $true; break } }
    if (-not $ok) { Fail "Job Spark khong RUNNING sau 5 phut. Xem ket-qua\pipeline\spark-job.err.log" }
    Write-Host "Cho Spark doc Kafka on dinh 30 giay..."; Start-Sleep 30
}
Write-Host "Job Spark RUNNING, 2 worker ALIVE."

if ($Phase -eq "thu") {
    Step "Chay thu 1 lan o 1000 log/s"
    & (Join-Path $here "chay-pipeline.ps1") -Rates "1000" -Repeats 1 -Tag thu
} else {
    Step "Lam nong he thong 1 lan (khong tinh vao ket qua)"
    & (Join-Path $here "chay-pipeline.ps1") -Rates "1000" -Repeats 1 -Tag khoidong
    Step "Do chinh thuc 6 muc x 5 lan (khoang 2 gio)"
    & (Join-Path $here "chay-pipeline.ps1")
    Step "Do 5 cau truy van tren Elasticsearch"
    docker stop la-spark-master la-spark-worker-1 la-spark-worker-2 la-kafka la-app 2>&1 | Out-Host
    & (Join-Path $here "chay-truy-van-es.ps1")
}
"XONG $Phase $(Get-Date -Format s)" | Out-File -Encoding utf8 $done
Step "XONG. Claude se doc ket qua."
Stop-Transcript | Out-Null
