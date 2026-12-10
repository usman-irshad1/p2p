$ErrorActionPreference = 'Stop'
$launcher = Join-Path $PSScriptRoot 'run_lan_test.ps1'
$build = Join-Path $PSScriptRoot '../cpp/build'
if (-not (Test-Path -LiteralPath (Join-Path $build 'p2p_peer.exe') -PathType Leaf)) {
    throw 'Run build.ps1 before the local test'
}
$logs = Join-Path $build ('localhost-' + [guid]::NewGuid().ToString('N'))
$null = New-Item -ItemType Directory -Path $logs
$shell = (Get-Process -Id $PID).Path
$ports = @()
$sockets = @()
try {
    foreach ($index in 0..2) {
        $endpoint = [System.Net.IPEndPoint]::new([System.Net.IPAddress]::Loopback, 0)
        $socket = [System.Net.Sockets.UdpClient]::new($endpoint)
        $sockets += $socket
        $ports += $socket.Client.LocalEndPoint.Port
    }
} finally {
    foreach ($socket in $sockets) { $socket.Dispose() }
}

$processes = @()
try {
    foreach ($index in 0..2) {
        $role = if ($index -eq 0) { 'bootstrap' } else { 'peer' }
        $arguments = @('-NoProfile', '-File', ('"' + $launcher + '"'), '-Role', $role, '-Name',
                       "cpp$index", '-IP', '127.0.0.1', '-Port', $ports[$index], '-TestId',
                       'standalone', '-ExpectedPeers', 3, '-CheckFiles', '-Timeout', 55)
        if ($index -gt 0) {
            $arguments += @('-Bootstrap', "127.0.0.1:$($ports[0])")
        }
        $start = @{
            FilePath = $shell
            ArgumentList = $arguments
            WindowStyle = 'Hidden'
            PassThru = $true
            RedirectStandardOutput = Join-Path $logs "peer-$index.log"
            RedirectStandardError = Join-Path $logs "peer-$index.err"
        }
        $processes += Start-Process @start
    }
    $deadline = [DateTime]::UtcNow.AddSeconds(65)
    $success = $true
    foreach ($index in 0..2) {
        $remaining = [Math]::Max(0, [int]($deadline - [DateTime]::UtcNow).TotalMilliseconds)
        $process = $processes[$index]
        if (-not $process.WaitForExit($remaining)) { throw "Peer $index timed out" }
        $log = Get-Content -LiteralPath (Join-Path $logs "peer-$index.log")
        $diagnostics = Get-Content -LiteralPath (Join-Path $logs "peer-$index.err")
        $log
        $diagnostics
        if ($process.ExitCode -ne 0 -or $log -notcontains 'C++ LAN FILE TEST PASSED') {
            $success = $false
        }
    }
    if (-not $success) { throw 'Standalone C++ check failed' }
    Write-Host "All three C++ peers passed. Logs: $logs"
} finally {
    foreach ($process in $processes) {
        if (-not $process.HasExited) { $process.Kill() }
        $process.Dispose()
    }
}
