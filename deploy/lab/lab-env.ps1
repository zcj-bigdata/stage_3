# Writes deploy\lab\cluster.env for one configuration, from the IPs of the lab computers.
# Run THE SAME LINE on every computer (same IPs, same order: PC1 first):
#   .\deploy\lab\lab-env.ps1 -Design A -Nodes 4 -Ips 10.0.0.11,10.0.0.12,10.0.0.13,10.0.0.14
#   .\deploy\lab\lab-env.ps1 -Design B -Nodes 4 -Ips ... -Tag b      # a new clean cluster (after a fault test)
#   .\deploy\lab\lab-env.ps1 -Design A -Nodes 2 -Ips ...             # scaling: only PC1 and PC2 take part
# PC1 (the first IP) is also the gateway. -Nodes n uses the first n IPs as cluster members.
param(
    [Parameter(Mandatory = $true)][ValidateSet('A', 'B')][string]$Design,
    [Parameter(Mandatory = $true)][ValidateRange(1, 4)][int]$Nodes,
    [Parameter(Mandatory = $true)][string[]]$Ips,
    [string]$Tag = ''
)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..\..')
$Ips = @($Ips | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
if ($Ips.Count -lt $Nodes) { throw "Need at least $Nodes IPs, got $($Ips.Count)" }

$cluster = "zcj-$Design-${Nodes}n" + $(if ($Tag) { "-$Tag" } else { '' })
$members = ($Ips[0..($Nodes - 1)] | ForEach-Object { "${_}:5701" }) -join ','
$values = @{
    DESIGN     = $Design
    CLUSTER    = $cluster
    MEMBERS    = $members
    GATEWAY_IP = $Ips[0]
    CONSUL_URL = "http://$($Ips[0]):8500"
}
$lines = foreach ($line in Get-Content 'deploy\lab\cluster.env.example') {
    if ($line -match '^([A-Z_]+)=' -and $values.ContainsKey($matches[1])) { "$($matches[1])=$($values[$matches[1]])" }
    else { $line }
}
$lines += ''
$lines += '# Lab computers in order (PC1 = gateway), written by lab-env.ps1'
$lines += "LAB_IPS=$($Ips -join ',')"
$lines += "LAB_NODES=$Nodes"
Set-Content -Encoding ascii 'deploy\lab\cluster.env' $lines
Write-Host "== deploy\lab\cluster.env: design $Design, cluster $cluster, members $members, gateway $($Ips[0])"
