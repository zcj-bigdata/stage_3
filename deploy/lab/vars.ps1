# Loads the lab configuration into this PowerShell tab, with helper commands.
# In EVERY new terminal tab, from the stage_3 folder:
#   Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1
# Then:
#   $MI_IP                      IP of this computer (found among LAB_IPS)
#   Rep 1                       one repetition of the three measurements (PC1 only), also Rep 2, Rep 3
#   Watch-Routing               routing changes for the whole session (PC1 only, own tab)
#   Fault-Search 1 / Fault-Ingest 1 / Fault-Check 1     fault test 1 (one node); 2 = two nodes
#   Now                         UTC time to write down in fault.txt
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..\..')
if (-not (Test-Path 'deploy\lab\cluster.env')) { throw 'First: .\deploy\lab\lab-env.ps1 -Design A -Nodes 4 -Ips <IP1>,<IP2>,<IP3>,<IP4>' }
foreach ($line in Get-Content 'deploy\lab\cluster.env') {
    if ($line -match '^\s*([A-Z_]+)=(.*)$') { Set-Variable -Scope Global -Name $matches[1] -Value $matches[2].Trim().Trim('"') }
}
$global:LAB = @($LAB_IPS -split ',' | Where-Object { $_ })
$global:IPS = @($MEMBERS -split ',' | ForEach-Object { ($_ -split ':')[0] })     # computers of this configuration
$local = @(Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue | ForEach-Object { $_.IPAddress })
$global:MI_IP = $LAB | Where-Object { $local -contains $_ } | Select-Object -First 1
$global:PC = if ($MI_IP) { 'PC' + ([array]::IndexOf($LAB, $MI_IP) + 1) } else { '?' }
$global:INDEXERS = ($IPS | ForEach-Object { "http://${_}:7002" }) -join ','
$global:WORKERS = ($IPS | ForEach-Object { "http://${_}:7001" }) -join ','
$global:SEARCH = ($IPS | ForEach-Object { "http://${_}:7003/search?q={q}&limit=5" }) -join ','
$global:GATEWAY = "http://${GATEWAY_IP}:8080"
$global:IJ = 'indexing-service\target\indexing-service-1.0.0.jar'
$global:GJ = 'ingestion-service\target\ingestion-service-1.0.0.jar'
$global:SJ = 'search-service\target\search-service-1.0.0.jar'
$global:OUT = 'docs\benchmarks\stage3'
$global:N = "$($IPS.Count)n"
$ErrorActionPreference = 'Continue'

function global:Now { (Get-Date).ToUniversalTime().ToString('HH:mm:ss') }

function global:Watch-Routing {
    java -cp $SJ com.zcj.search.tools.RoutingWatch --run-id $CLUSTER --consul $CONSUL_URL `
        --gateway-ops "http://${GATEWAY_IP}:8081" --out "$OUT\routing"
}

# One repetition: indexing (Zayra) -> search through the gateway (Claudia) -> ingestion (Javier).
# Always in this order, so the index has the same content in design A and design B.
function global:Rep([int]$K) {
    $F = 100000 + 1000 * ($K - 1)            # controlled corpus of this repetition (prepared in step 3)
    $G = 200000 + 1000 * $K                  # books downloaded by the ingestion workers
    $RUN = "$DESIGN-$N-r$K"
    $corpus = "$OUT\corpus-$F-200.csv"
    $back = if ($DESIGN -eq 'B') { "memory,$SEARCH" } else { $SEARCH }
    Write-Host "===== $(Now) $RUN : indexing" -ForegroundColor Cyan
    java -cp $IJ com.zcj.indexing.tools.IndexBenchmark --run-id $RUN --design $DESIGN --corpus $corpus `
        --cluster $CLUSTER --members $MEMBERS --indexers $INDEXERS --backends $back --freshness-sample 20 `
        --out $OUT --note "lab, $N"
    java -cp $IJ com.zcj.indexing.tools.IntegrityCheck --design $DESIGN --corpus $corpus `
        --expected "$OUT\$RUN\books.csv" --cluster $CLUSTER --members $MEMBERS --out "$OUT\$RUN\integrity.csv"
    java -cp $IJ com.zcj.indexing.tools.NodeTaskMatrix --indexers $INDEXERS --run $RUN `
        --out "$OUT\$RUN\node-task-matrix-indexing.csv"
    if ($DESIGN -eq 'B') { curl.exe -s "http://$($IPS[0]):7002/index/placement" > "$OUT\$RUN\placement.json" }

    Write-Host "===== $(Now) $RUN : search (60 s at 40 req/s through the gateway)" -ForegroundColor Cyan
    New-Item -ItemType Directory -Force "$OUT\search" | Out-Null
    $exp = "$OUT\search\expected-$N-r$K.csv"
    $check = if ($DESIGN -eq 'A') { @('--write-expected', $exp) } elseif (Test-Path $exp) { @('--expected', $exp) } else { @() }
    java -cp $SJ com.zcj.search.tools.GatewayLoad --run-id "$RUN-search" --design $DESIGN --gateway $GATEWAY `
        --rate 40 --duration 60 --warmup 10 --out "$OUT\search" @check

    Write-Host "===== $(Now) $RUN : ingestion of 200 books, until indexed" -ForegroundColor Cyan
    java -cp $GJ com.zcj.ingestion.tools.IngestBenchmark --run-id "$RUN-ing" --cluster $CLUSTER --members $MEMBERS `
        --first-id $G --books 200 --workers $WORKERS --until indexed --out $OUT
    java -cp $GJ com.zcj.ingestion.tools.IngestCheck --cluster $CLUSTER --members $MEMBERS --first-id $G --books 200 `
        --out "$OUT\$RUN-ing\ingest-integrity.csv"
    java -cp $GJ com.zcj.ingestion.tools.IngestMatrix --workers $WORKERS --run "$RUN-ing" `
        --out "$OUT\$RUN-ing\node-task-matrix-ingestion.csv"
    Write-Host "===== $(Now) $RUN finished. Results in $OUT\$RUN, $OUT\$RUN-ing, $OUT\search" -ForegroundColor Green
}

# Fault tests: the search load and the ingestion run in two tabs of PC1 at the same time.
function global:Fault-Search([int]$F) {
    New-Item -ItemType Directory -Force "$OUT\search" | Out-Null
    java -cp $SJ com.zcj.search.tools.GatewayLoad --run-id "$DESIGN-fault$F-$CLUSTER-search" --design $DESIGN `
        --gateway $GATEWAY --rate 40 --duration 150 --warmup 0 --out "$OUT\search"
}
function global:Fault-Ingest([int]$F) {
    java -cp $GJ com.zcj.ingestion.tools.IngestBenchmark --run-id "$DESIGN-fault$F-$CLUSTER-ing" --cluster $CLUSTER `
        --members $MEMBERS --first-id (200000 + 10000 * $F) --books 1000 --workers $WORKERS --until indexed --out $OUT
}
function global:Fault-Check([int]$F) {
    java -cp $GJ com.zcj.ingestion.tools.IngestCheck --cluster $CLUSTER --members $MEMBERS `
        --first-id (200000 + 10000 * $F) --books 1000 --out "$OUT\$DESIGN-fault$F-$CLUSTER-ing\ingest-integrity-after.csv"
}

Write-Host "== $PC ($MI_IP) | design $DESIGN | cluster $CLUSTER | members: $($IPS -join ', ') | gateway $GATEWAY_IP" -ForegroundColor Green
if (-not $MI_IP) { Write-Host "!! This computer's IP is not in LAB_IPS ($LAB_IPS): check the lab-env.ps1 line" -ForegroundColor Red }
