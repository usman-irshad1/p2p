param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('bootstrap', 'peer')]
    [string]$Role,

    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[A-Za-z0-9_-]{1,32}$')]
    [string]$Name,

    [Parameter(Mandatory = $true)]
    [string]$IP,

    [ValidateRange(1, 65535)]
    [int]$Port = 5000,

    [string]$Bootstrap,

    [ValidateRange(2, 32)]
    [int]$ExpectedPeers = 3,

    [ValidatePattern('^[A-Za-z0-9_-]{1,32}$')]
    [string]$TestId = 'cpp-lan',

    [ValidateRange(15, 3600)]
    [int]$Timeout = 120,

    [string]$Exe = (Join-Path $PSScriptRoot '../cpp/build/p2p_peer.exe'),

    [switch]$CheckFiles
)

$ErrorActionPreference = 'Stop'
$ipAddress = $null
if (-not [System.Net.IPAddress]::TryParse($IP, [ref]$ipAddress) -or
    $ipAddress.AddressFamily -ne [System.Net.Sockets.AddressFamily]::InterNetwork) {
    throw '-IP must be an IPv4 address'
}
if ($Role -eq 'peer' -and ($Bootstrap -notmatch '^[A-Za-z0-9.-]+:([0-9]{1,5})$' -or
                            [int]$Matches[1] -lt 1 -or [int]$Matches[1] -gt 65535)) {
    throw 'Peer mode requires -Bootstrap HOST:PORT'
}
if ($Role -eq 'bootstrap' -and $Bootstrap) {
    throw 'Omit -Bootstrap on the first peer'
}
if ($CheckFiles -and $ExpectedPeers -lt 3) {
    throw '-CheckFiles requires at least three peers'
}
$exePath = (Resolve-Path -LiteralPath $Exe).Path

function Send-PeerLine($Peer, [string]$Line) {
    $bytes = [System.Text.Encoding]::UTF8.GetBytes($Line + [Environment]::NewLine)
    $stream = $Peer.StandardInput.BaseStream
    $stream.Write($bytes, 0, $bytes.Length)
    $stream.Flush()
}

function Read-PeerLines($Reader, [ref]$Pending) {
    while ($null -ne $Pending.Value -and $Pending.Value.IsCompleted) {
        $line = $Pending.Value.GetAwaiter().GetResult()
        if ($null -eq $line) {
            $Pending.Value = $null
            break
        }
        $Pending.Value = $Reader.ReadLineAsync()
        $line
    }
}

$temp = [System.IO.Path]::GetFullPath([System.IO.Path]::GetTempPath())
$folderName = 'p2p-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
$scratch = Join-Path $temp $folderName
$null = New-Item -ItemType Directory -Path $scratch
$peer = $null
try {
    $processInfo = [System.Diagnostics.ProcessStartInfo]::new()
    $processInfo.FileName = $exePath
    $arguments = @("$Port")
    if ($Role -eq 'peer') {
        $arguments += $Bootstrap
    }
    $arguments += @('--ip', $ipAddress.ToString())
    $processInfo.Arguments = $arguments -join ' '
    $processInfo.WorkingDirectory = $scratch
    $processInfo.UseShellExecute = $false
    $processInfo.CreateNoWindow = $true
    $processInfo.RedirectStandardInput = $true
    $processInfo.RedirectStandardOutput = $true
    $processInfo.RedirectStandardError = $true
    $processInfo.StandardOutputEncoding = [System.Text.Encoding]::UTF8
    $processInfo.StandardErrorEncoding = [System.Text.Encoding]::UTF8
    $processInfo.EnvironmentVariables['P2P_STORE_DIR'] = Join-Path $scratch 's'
    $peer = [System.Diagnostics.Process]::Start($processInfo)
    $stdout = $peer.StandardOutput.ReadLineAsync()
    $stderr = $peer.StandardError.ReadLineAsync()

    $fixturePath = Join-Path $scratch 'lan-fixture.bin'
    $resultPath = Join-Path $scratch 'lan-download.bin'
    if ($CheckFiles) {
        $fixture = [byte[]]::new((4 * 262144) + 173)
        # Use a fixed byte stream so participants agree across .NET versions.
        $seed = [System.Text.Encoding]::UTF8.GetBytes("p2p-cpp-lan:$TestId")
        $sha256 = [System.Security.Cryptography.SHA256]::Create()
        try {
            $state = $sha256.ComputeHash($seed)
            for ($offset = 0; $offset -lt $fixture.Length; $offset += $state.Length) {
                $size = [Math]::Min($state.Length, $fixture.Length - $offset)
                [Array]::Copy($state, 0, $fixture, $offset, $size)
                $state = $sha256.ComputeHash($state)
            }
            $digest = [BitConverter]::ToString($sha256.ComputeHash($fixture)).Replace('-', '').ToLowerInvariant()
        } finally {
            $sha256.Dispose()
        }
        if ($Role -eq 'bootstrap') {
            [System.IO.File]::WriteAllBytes($fixturePath, $fixture)
        }
    }

    $known = @{}
    $complete = @{}
    $source = $null
    $indexed = $false
    $verified = $false
    $pendingDownload = $false
    $nextDownload = 0
    $nextSend = 0
    $readyAt = $null
    $finishAt = $null
    $clock = [System.Diagnostics.Stopwatch]::StartNew()
    Write-Host "C++ LAN check '$TestId' on ${Name} (${IP}:$Port), expecting $ExpectedPeers total peers."

    while ($clock.Elapsed.TotalSeconds -lt $Timeout) {
        $now = $clock.Elapsed.TotalSeconds
        foreach ($line in @(Read-PeerLines $peer.StandardOutput ([ref]$stdout))) {
            if ($line -match '^Chat from peer (\d+) \(sequence \d+\): CPPLAN:([\w-]+):([\w-]+)$') {
                if ($Matches[2] -ceq $TestId -and $Matches[3] -cne $Name -and -not $known.ContainsKey($Matches[3])) {
                    $known[$Matches[3]] = [int]$Matches[1]
                    Write-Host "PASS: received chat from $($Matches[3])."
                }
            } elseif ($line -match '^Chat from peer (\d+) \(sequence \d+\): CPPFILE:([\w-]+):([\w-]+):(SOURCE|DONE):([a-f0-9]{64})$') {
                $sender = $Matches[3]
                if ($CheckFiles -and $Matches[2] -ceq $TestId -and $Matches[5] -ceq $digest -and
                    $known[$sender] -eq [int]$Matches[1]) {
                    if ($Matches[4] -eq 'SOURCE' -and $null -eq $source) {
                        $source = $sender
                        $nextDownload = $now + 4
                    }
                    if (-not $complete.ContainsKey($sender)) {
                        $complete[$sender] = $true
                        Write-Host "PASS: $sender reported fixture $($Matches[4].ToLowerInvariant())."
                    }
                }
            } else {
                Write-Host $line
                if ($CheckFiles -and $Role -eq 'bootstrap' -and $indexed -and -not $verified -and
                    $line.Contains("(file ID $digest)")) {
                    $verified = $true
                    Write-Host "PASS: indexed fixture with SHA-256 $digest."
                } elseif ($CheckFiles -and $pendingDownload -and $line.StartsWith('Downloaded and verified file:')) {
                    $actual = (Get-FileHash -LiteralPath $resultPath -Algorithm SHA256).Hash
                    if ($actual -ine $digest) {
                        throw 'Downloaded fixture SHA-256 did not match'
                    }
                    $verified = $true
                    $pendingDownload = $false
                    Write-Host "PASS: downloaded fixture with SHA-256 $digest."
                }
            }
        }
        foreach ($line in @(Read-PeerLines $peer.StandardError ([ref]$stderr))) {
            Write-Host $line
            if ($Role -eq 'bootstrap' -and $indexed -and -not $verified -and
                $line.StartsWith('Cannot process input:')) {
                throw 'The bootstrap could not index the generated test file'
            }
            if ($pendingDownload -and $line -match '^(Download failed:|Cannot process input:)') {
                $pendingDownload = $false
                $nextDownload = $now + 3
            }
        }
        if ($peer.HasExited) {
            throw "Peer exited with code $($peer.ExitCode)"
        }
        if ($null -eq $readyAt -and $known.Count -ge ($ExpectedPeers - 1)) {
            $readyAt = $now + 6
        }
        if ($null -ne $readyAt -and $now -ge $readyAt) {
            if (-not $CheckFiles) {
                Write-Host 'C++ LAN CHAT TEST PASSED'
                return
            }
            if ($Role -eq 'bootstrap' -and -not $indexed) {
                Send-PeerLine $peer ('/index "' + $fixturePath + '"')
                $indexed = $true
            } elseif ($Role -eq 'peer' -and $source -and -not $verified -and
                      -not $pendingDownload -and $now -ge $nextDownload) {
                Send-PeerLine $peer ('/download ' + $digest + ' "' + $resultPath + '"')
                $pendingDownload = $true
            }
            if ($verified -and $complete.Count -ge ($ExpectedPeers - 1)) {
                if ($null -eq $finishAt) {
                    $finishAt = $now + 6
                } elseif ($now -ge $finishAt) {
                    Write-Host 'C++ LAN FILE TEST PASSED'
                    return
                }
            }
        }
        if ($now -ge $nextSend) {
            Send-PeerLine $peer "CPPLAN:${TestId}:$Name"
            if ($verified) {
                $status = if ($Role -eq 'bootstrap') { 'SOURCE' } else { 'DONE' }
                Send-PeerLine $peer "CPPFILE:${TestId}:${Name}:${status}:$digest"
            }
            $nextSend = $now + 2
        }
        Start-Sleep -Milliseconds 80
    }
    throw "LAN check timed out with $($known.Count) peer chat markers and $($complete.Count) file reports"
} finally {
    if ($null -ne $peer) {
        try {
            if (-not $peer.HasExited) {
                try { Send-PeerLine $peer '/quit' } catch { }
                if (-not $peer.WaitForExit(3000)) {
                    $peer.Kill()
                    $peer.WaitForExit()
                }
            }
        } finally {
            $peer.Dispose()
        }
    }
    $resolved = (Resolve-Path -LiteralPath $scratch).Path
    $tempRoot = (Resolve-Path -LiteralPath $temp).Path.TrimEnd('\', '/')
    if ((Split-Path -Parent $resolved) -ieq $tempRoot -and
        (Split-Path -Leaf $resolved) -ceq $folderName) {
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
