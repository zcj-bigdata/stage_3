# Checks, BEFORE starting the cluster, that the lab computers can reach each other on every
# port the system uses. Run from the IntelliJ terminal (PowerShell) on every computer.
#
#   Set-ExecutionPolicy -Scope Process Bypass -Force
#   .\deploy\lab\check-network.ps1 listen                     # 1. on EVERY computer: opens the ports for 10 minutes
#   .\deploy\lab\check-network.ps1 test 10.0.0.11 10.0.0.12   # 2. on every computer: the IPs of the OTHER computers
#   .\deploy\lab\check-network.ps1 firewall                   # only if "test" fails and you are administrator
#
# Every line of "test" must say OK. A BLOCKED port means the network or the Windows firewall
# blocks it: try "firewall" (administrator), or move to a lab where the computers can talk.
param(
    [Parameter(Mandatory = $true, Position = 0)][ValidateSet('listen', 'test', 'firewall')][string]$Mode,
    [Parameter(Position = 1, ValueFromRemainingArguments = $true)][string[]]$Ips
)
# 5701-5702 Hazelcast of indexer and search replica, 5711 Hazelcast of ingestion,
# 7001-7003 HTTP of ingestion, indexing and search, 8080/8081/8500 gateway (Nginx and Consul)
$ports = 5701, 5702, 5711, 7001, 7002, 7003, 8080, 8081, 8500

switch ($Mode) {
    'listen' {
        $listeners = @()
        foreach ($p in $ports) {
            try {
                $l = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Any, $p)
                $l.Start(); $listeners += $l
                Write-Host "listening on $p"
            } catch {
                Write-Host "port $p is busy on this computer (something is already running there)" -ForegroundColor Yellow
            }
        }
        $ip = (Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.IPAddress -notlike '127.*' -and $_.IPAddress -notlike '169.254.*' }).IPAddress
        Write-Host "This computer: $env:COMPUTERNAME  IP(s): $($ip -join ', ')"
        Write-Host 'Leave this window open while the others run "test" (10 minutes, or Ctrl+C).'
        $end = (Get-Date).AddMinutes(10)
        try {
            while ((Get-Date) -lt $end) {
                foreach ($l in $listeners) {
                    while ($l.Pending()) { $c = $l.AcceptTcpClient(); $c.Close() }
                }
                Start-Sleep -Milliseconds 200
            }
        } finally {
            $listeners | ForEach-Object { $_.Stop() }
        }
    }
    'test' {
        if (-not $Ips) { throw 'Give the IP addresses of the other computers' }
        $bad = 0
        foreach ($ip in $Ips) {
            foreach ($p in $ports) {
                $client = [System.Net.Sockets.TcpClient]::new()
                $ok = $client.ConnectAsync($ip, $p).Wait(2000) -and $client.Connected
                $client.Close()
                if ($ok) { Write-Host "OK       $ip`:$p" -ForegroundColor Green }
                else { Write-Host "BLOCKED  $ip`:$p" -ForegroundColor Red; $bad++ }
            }
        }
        if ($bad -eq 0) { Write-Host 'Every port reachable: this lab works.' -ForegroundColor Green }
        else { Write-Host "$bad blocked: the cluster will not form. See the PDF, section 'If something fails'." -ForegroundColor Red }
    }
    'firewall' {
        New-NetFirewallRule -DisplayName 'ZCJ search engine (Stage 3)' -Direction Inbound -Protocol TCP `
            -LocalPort ($ports -join ',') -Action Allow -Profile Any | Out-Null
        Write-Host "Inbound TCP allowed on $($ports -join ', ')"
    }
}
