# Do he thong B (Spring Boot -> Kafka -> Spark -> Elasticsearch) tu dong, theo Quy-uoc-do-chung.
#   Moi muc tai x moi lan: ban 90 giay (30 khoi dong + 60 do) vao /logs-kafka,
#   trong luc ban ghi CPU/RAM cua tung container moi 5 giay,
#   roi chay metrics_pipeline.py --wait-drain (cho 60 giay cho pipeline xa het) de tinh so do.
# Truoc khi chay (xem HUONG-DAN.md): docker compose --profile streaming --profile app up -d --build,
#   .\spark-jobs\setup_topic.ps1, python .\spark-jobs\setup_es.py, va job Spark dang RUNNING.
# Cach chay (PowerShell, thu muc DO_AN_BIGDATA):
#   powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-pipeline.ps1
#   Chay thu 1 lan:  powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-pipeline.ps1 -Rates "1000" -Repeats 1 -Tag thu
# Mat khoang 4 phut moi lan chay (90 giay ban + 60 giay cho + nghi), 30 lan = khoang 2 gio.
# Cam sac, che do Best performance, tat app nang.

param(
    [string]$Rates = "1000,2000,3000,3500,4000,5000",
    [int]$Repeats = 5,
    [string]$Tag = "",
    [int]$Rest = 30,
    [switch]$KeepIndex
)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Step($msg) { Write-Host ""; Write-Host "==> $msg" -ForegroundColor Cyan }
function Fail($msg) { Write-Host ""; Write-Host "LOI: $msg" -ForegroundColor Red; exit 1 }

$root = (Split-Path -Parent $PSScriptRoot)
$out = Join-Path $root "ket-qua\pipeline"
New-Item -ItemType Directory -Force -Path $out | Out-Null
$summaryStats = Join-Path $out "docker-stats-tong-hop.csv"
if (-not (Test-Path $summaryStats)) { "run_id,container,cpu_tb_pct,cpu_max_pct,mem_max_mib,so_mau" | Out-File -Encoding ascii $summaryStats }

Step "Kiem tra app, Elasticsearch, Kafka va Spark"
try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 http://localhost:8085/clock | Out-Null }
catch { Fail "App (cong 8085) chua chay. Xem HUONG-DAN.md muc pipeline." }
try { $h = Invoke-RestMethod -TimeoutSec 5 http://localhost:9200/_cluster/health }
catch { Fail "Elasticsearch (cong 9200) chua chay." }
if ($h.status -eq "red") { Fail "Elasticsearch dang o trang thai red." }
try { $tpl = Invoke-RestMethod -TimeoutSec 5 http://localhost:9200/_index_template/logs-benchmark-template }
catch { Fail "Chua co index template. Chay: python .\spark-jobs\setup_es.py" }
$topic = docker exec la-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic logs 2>&1
if ($LASTEXITCODE -ne 0) { Fail "Chua co topic logs. Chay: .\spark-jobs\setup_topic.ps1" }
try { $sp = Invoke-RestMethod -TimeoutSec 5 http://localhost:8081/json/ }
catch { Fail "Spark master (cong 8081) chua chay." }
$app = @($sp.activeapps | Where-Object { $_.name -eq "logs-kafka-to-elasticsearch" -and $_.state -eq "RUNNING" })
if ($app.Count -eq 0) { Fail "Job Spark logs-kafka-to-elasticsearch chua RUNNING. Chay lenh spark-submit trong HUONG-DAN.md o cua so khac." }
$alive = @($sp.workers | Where-Object { $_.state -eq "ALIVE" })
if ($alive.Count -lt 2) { Fail "Can 2 Spark worker ALIVE, hien co $($alive.Count)." }
$redisUp = docker ps --format "{{.Names}}" | Select-String -SimpleMatch "la-redis"
if ($redisUp) { Write-Host "Canh bao: la-redis dang chay nhung khong dung khi do. Tat bang: docker stop la-redis" -ForegroundColor Yellow }
Write-Host "Moi thu san sang."

$Suffix = ""
if ($Tag -ne "") { $Suffix = "-$Tag" }
$rateList = $Rates.Split(",") | ForEach-Object { [int]$_.Trim() }
$runs = @()
Set-Location (Join-Path $root "loadgen")

foreach ($rate in $rateList) {
    for ($k = 1; $k -le $Repeats; $k++) {
        $run = "kf-$rate$Suffix-r$k"
        $runs += $run
        Step "$run : ban $rate log/s trong 90 giay vao /logs-kafka"
        $logFile = Join-Path $out "$run-loadgen.txt"
        $statsFile = Join-Path $out "$run-docker-stats.csv"
        "giay,container,cpu_pct,mem_mib" | Out-File -Encoding ascii $statsFile
        $p = Start-Process -FilePath "java" -NoNewWindow -PassThru -RedirectStandardOutput $logFile `
             -ArgumentList @("LoadGen.java", "--file", "apache_500k.jsonl.gz", "--rate", "$rate", "--run-id", $run, "--path", "/logs-kafka")
        $start = Get-Date
        $samples = @{}
        while (-not $p.HasExited) {
            $t = [int]((Get-Date) - $start).TotalSeconds
            foreach ($l in (docker stats --no-stream --format "{{.Name}};{{.CPUPerc}};{{.MemUsage}}")) {
                $f = "$l".Split(";")
                if ($f.Count -lt 3 -or -not $f[0].StartsWith("la-")) { continue }
                $cpu = [double]($f[1].Trim().TrimEnd("%"))
                $memTxt = $f[2].Split("/")[0].Trim()
                $mem = 0.0
                if ($memTxt -match "^([\d\.]+)\s*([KMG]i?B)$") {
                    $mem = [double]$Matches[1]
                    if ($Matches[2] -like "G*") { $mem *= 1024 } elseif ($Matches[2] -like "K*") { $mem /= 1024 }
                }
                "$t,$($f[0]),$cpu,$([math]::Round($mem,1))" | Out-File -Encoding ascii -Append $statsFile
                if ($t -ge 30 -and $t -le 90) {
                    if (-not $samples.ContainsKey($f[0])) { $samples[$f[0]] = New-Object System.Collections.ArrayList }
                    [void]$samples[$f[0]].Add(@($cpu, $mem))
                }
            }
            Start-Sleep -Seconds 5
        }
        Get-Content $logFile | Select-Object -Last 6
        foreach ($c in ($samples.Keys | Sort-Object)) {
            $cpus = $samples[$c] | ForEach-Object { $_[0] }
            $mems = $samples[$c] | ForEach-Object { $_[1] }
            $avg = ($cpus | Measure-Object -Average).Average
            $max = ($cpus | Measure-Object -Maximum).Maximum
            $mmax = ($mems | Measure-Object -Maximum).Maximum
            "$run,$c,$([math]::Round($avg,1)),$([math]::Round($max,1)),$([math]::Round($mmax,1)),$($cpus.Count)" | Out-File -Encoding ascii -Append $summaryStats
            Write-Host ("  CPU trung binh {0,-22} {1,6:N1}%" -f $c, $avg)
        }

        Write-Host "Cho pipeline xa het (60 giay) roi tinh so do..."
        python metrics_pipeline.py --run-id $run --rate $rate --wait-drain 2>&1 | Tee-Object -FilePath (Join-Path $out "$run-metrics.txt")
        if ($LASTEXITCODE -ne 0) { Write-Host "Canh bao: tinh so do cho $run bi loi, xem $run-metrics.txt" -ForegroundColor Yellow }

        if (-not $KeepIndex) {
            try { Invoke-RestMethod -Method Delete -TimeoutSec 30 ("http://localhost:9200/app-logs-" + $run.ToLower()) | Out-Null } catch { }
        }
        Write-Host "Nghi $Rest giay..."
        Start-Sleep -Seconds $Rest
    }
}

Set-Location $root
Step "Tong hop"
$csv = Join-Path $root "ket-qua\tong-hop-pipeline.csv"
if (Test-Path $csv) {
    Import-Csv $csv | Where-Object { $runs -contains $_.run_id } | Format-Table -AutoSize
}
Write-Host "XONG. Gui file ket-qua\tong-hop-pipeline.csv va ket-qua\pipeline\docker-stats-tong-hop.csv cho Claude." -ForegroundColor Green
