# Windows / PowerShell version of deploy/lab/*.sh (same cluster.env, same environment variables).
# Run from the IntelliJ terminal (PowerShell), one terminal tab per role:
#   Set-ExecutionPolicy -Scope Process Bypass -Force      # once per terminal tab
#   .\deploy\lab\lab.ps1 corpus                           # prepare the controlled corpus
#   .\deploy\lab\lab.ps1 index  <ip-of-this-computer>     # indexer   (start it first)
#   .\deploy\lab\lab.ps1 ingest <ip-of-this-computer>     # ingestion worker
#   .\deploy\lab\lab.ps1 search <ip-of-this-computer>     # search replica
# Optional 3rd argument: worker id (default idx-/ing-/search-<computer name>).
# Stop a role with Ctrl+C. Fault test (whole node): taskkill /F /IM java.exe
param(
    [Parameter(Mandatory = $true, Position = 0)][ValidateSet('corpus', 'index', 'ingest', 'search')][string]$Role,
    [Parameter(Position = 1)][string]$Ip,
    [Parameter(Position = 2)][string]$Id
)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..\..')

$envFile = 'deploy\lab\cluster.env'
if (-not (Test-Path $envFile)) {
    throw 'Copy deploy\lab\cluster.env.example to deploy\lab\cluster.env and edit it first.'
}
$cfg = @{}
foreach ($line in Get-Content $envFile) {
    $l = $line.Trim()
    if ($l -and -not $l.StartsWith('#') -and $l -match '^([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
        $cfg[$matches[1]] = $matches[2].Trim().Trim('"')
    }
}
function C([string]$key, [string]$default = '') {
    if ($cfg.ContainsKey($key) -and $cfg[$key] -ne '') { return $cfg[$key] }
    return $default
}
function Set-Envs([hashtable]$vars) {
    foreach ($k in $vars.Keys) { Set-Item -Path "env:$k" -Value ([string]$vars[$k]) }
}
function Start-Role([string]$heap, [string]$jar, [string]$workerId, [string]$statusUrl) {
    if (-not (Test-Path $jar)) { throw 'Build first: .\mvnw.cmd -q package -DskipTests' }
    Write-Host "== $((Get-Date).ToUniversalTime().ToString('s'))Z $Role $workerId on $Ip, design $(C 'DESIGN'), cluster $(C 'CLUSTER')"
    Write-Host "== log: data\lab\$workerId.log   status: curl.exe $statusUrl"
    $ErrorActionPreference = 'Continue'
    & cmd /c "java -Xmx$heap -jar `"$jar`" 2>&1" | Tee-Object -FilePath "data\lab\$workerId.log" -Append
}

$computer = $env:COMPUTERNAME.ToLower()
New-Item -ItemType Directory -Force -Path 'data\lab\evidence' | Out-Null

if ($Role -ne 'corpus' -and -not $Ip) { throw "Usage: .\deploy\lab\lab.ps1 $Role <ip-of-this-computer> [worker-id]" }

switch ($Role) {
    'corpus' {
        $first = C 'CORPUS_FIRST_ID' '100000'; $books = C 'CORPUS_BOOKS' '200'
        $datalake = C 'DATALAKE_PATH' 'data/lab/datalake'
        $corpus = "docs\benchmarks\stage3\corpus-$first-$books.csv"
        if (Test-Path $datalake) { Remove-Item -Recurse -Force $datalake }
        & java -cp indexing-service\target\indexing-service-1.0.0.jar com.zcj.indexing.tools.PrepareCorpus `
            --datalake $datalake --books $books --first-id $first --corpus $corpus
        Write-Host "== corpus file: $corpus (sha256, must be equal on every computer):"
        (Get-FileHash $corpus -Algorithm SHA256).Hash
    }
    'index' {
        if (-not $Id) { $Id = "idx-$computer" }
        $datalake = C 'DATALAKE_PATH' 'data/lab/datalake'
        if (-not (Test-Path $datalake)) { throw "No corpus in ${datalake}: run .\deploy\lab\lab.ps1 corpus first" }
        if (Test-Path "data\lab\$Id\shards") { Remove-Item -Recurse -Force "data\lab\$Id\shards" }
        New-Item -ItemType Directory -Force -Path "data\lab\$Id" | Out-Null
        $port = C 'INDEXER_PORT' '7002'
        Set-Envs @{
            INDEXING_MODE = 'cluster'; INDEXING_DESIGN = (C 'DESIGN'); WORKER_ID = $Id
            PORT = $port; HZ_PORT = (C 'HZ_PORT' '5701'); HZ_CLUSTER_NAME = (C 'CLUSTER'); HZ_MEMBERS = (C 'MEMBERS')
            HZ_PUBLIC_ADDRESS = $Ip; ADVERTISED_URL = "http://${Ip}:$port"
            INDEX_SHARDS = (C 'SHARDS' '4'); OWNER_TTL_SECONDS = (C 'OWNER_TTL_SECONDS' '10')
            TASK_LEASE_SECONDS = (C 'TASK_LEASE_SECONDS' '60'); PUBLISH_BATCH = (C 'PUBLISH_BATCH' '20')
            DATALAKE_PATH = $datalake; SHARD_DIR = "data/lab/$Id/shards"; EVIDENCE_DIR = 'data/lab/evidence'
        }
        Start-Role (C 'HEAP' '2g') 'indexing-service\target\indexing-service-1.0.0.jar' $Id "http://${Ip}:$port/index/cluster/status"
    }
    'ingest' {
        if (-not $Id) { $Id = "ing-$computer" }
        if (Test-Path "data\lab\$Id\datalake") { Remove-Item -Recurse -Force "data\lab\$Id\datalake" }
        New-Item -ItemType Directory -Force -Path "data\lab\$Id" | Out-Null
        $port = C 'INGESTION_PORT' '7001'
        Set-Envs @{
            INGESTION_MODE = 'cluster'; WORKER_ID = $Id
            PORT = $port; HZ_PORT = (C 'INGEST_HZ_PORT' '5711'); HZ_CLUSTER_NAME = (C 'CLUSTER'); HZ_MEMBERS = (C 'MEMBERS')
            HZ_PUBLIC_ADDRESS = $Ip; ADVERTISED_URL = "http://${Ip}:$port"
            INDEX_SHARDS = (C 'SHARDS' '4'); INGEST_REPLICAS = (C 'INGEST_REPLICAS' '2'); INGEST_THREADS = (C 'INGEST_THREADS' '4')
            INGEST_LEASE_SECONDS = (C 'INGEST_LEASE_SECONDS' '60'); WORKER_TTL_SECONDS = (C 'WORKER_TTL_SECONDS' '10')
            BOOK_SOURCE = (C 'BOOK_SOURCE' 'corpus'); CORPUS_FIRST_ID = (C 'INGEST_FIRST_ID' '200000'); SAMPLE_DATA = 'sample_data'
            DATALAKE_PATH = "data/lab/$Id/datalake"; EVIDENCE_DIR = 'data/lab/evidence'
        }
        Start-Role (C 'INGEST_HEAP' '1g') 'ingestion-service\target\ingestion-service-1.0.0.jar' $Id "http://${Ip}:$port/ingest/cluster/status"
    }
    'search' {
        if (-not $Id) { $Id = "search-$computer" }
        New-Item -ItemType Directory -Force -Path "data\lab\$Id" | Out-Null
        $port = C 'SEARCH_PORT' '7003'
        Set-Envs @{
            SEARCH_DESIGN = (C 'DESIGN'); WORKER_ID = $Id
            PORT = $port; HZ_PORT = (C 'HZ_PORT' '5701'); HZ_CLUSTER_NAME = (C 'CLUSTER'); HZ_MEMBERS = (C 'MEMBERS')
            HZ_PUBLIC_ADDRESS = $Ip; ADVERTISED_URL = "http://${Ip}:$port"
            INDEX_SHARDS = (C 'SHARDS' '4'); SEARCH_MAX_STALENESS_SECONDS = (C 'SEARCH_MAX_STALENESS_SECONDS' '30')
            SEARCH_DATA_DIR = "data/lab/$Id/search"; EVIDENCE_DIR = 'data/lab/evidence'; CONSUL_URL = (C 'CONSUL_URL')
        }
        Start-Role (C 'SEARCH_HEAP' '1g') 'search-service\target\search-service-1.0.0.jar' $Id "http://${Ip}:$port/ready"
    }
}
