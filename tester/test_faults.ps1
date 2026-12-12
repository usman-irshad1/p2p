param([string]$Exe = (Join-Path $PSScriptRoot '../cpp/build/p2p_peer.exe'))

$ErrorActionPreference = 'Stop'
$exePath = (Resolve-Path -LiteralPath $Exe).Path
$root = Join-Path (Split-Path -Parent $exePath) ('faults-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
$null = New-Item -ItemType Directory -Path $root

function Start-Node($Port, $BootstrapPort, [string]$Drop = '', [switch]$UploadFaults) {
    $info = [Diagnostics.ProcessStartInfo]::new()
    $info.FileName = $exePath
    $info.Arguments = "$Port"
    if ($BootstrapPort) { $info.Arguments += " 127.0.0.1:$BootstrapPort" }
    $info.WorkingDirectory = $root
    $info.EnvironmentVariables['P2P_STORE_DIR'] = Join-Path $root 's'
    $info.EnvironmentVariables['P2P_TEST_TRACE'] = '1'
    $info.EnvironmentVariables['P2P_TEST_DROP_ONCE'] = $Drop
    if ($UploadFaults) {
        $info.EnvironmentVariables['P2P_TEST_DROP_FIRST_CHUNK_DATA'] = '1'
        $info.EnvironmentVariables['P2P_TEST_BUSY_FIRST_CHUNK_REQUEST'] = '1'
        $info.EnvironmentVariables['P2P_TEST_HOLD_FIRST_CHUNK_SEND_SECONDS'] = '1'
    }
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardInput = $true
    $info.RedirectStandardOutput = $true
    $proc = [Diagnostics.Process]::Start($info)
    @{ Proc = $proc; Port = $Port; Read = $proc.StandardOutput.ReadLineAsync(); Lines = [Collections.Generic.List[string]]::new() }
}

function Read-Nodes($Nodes) {
    foreach ($node in $Nodes) {
        while ($node.Read -and $node.Read.IsCompleted) {
            $line = $node.Read.GetAwaiter().GetResult()
            if ($null -eq $line) {
                $node.Read = $null
                break
            }
            $node.Lines.Add($line)
            $node.Read = $node.Proc.StandardOutput.ReadLineAsync()
        }
    }
}

function Send-Node($Node, [string]$Command) {
    $bytes = [Text.Encoding]::UTF8.GetBytes($Command + [Environment]::NewLine)
    $Node.Proc.StandardInput.BaseStream.Write($bytes, 0, $bytes.Length)
    $Node.Proc.StandardInput.BaseStream.Flush()
}

function Wait-Condition($Nodes, [scriptblock]$Condition, [int]$Timeout, $Reason) {
    $watch = [Diagnostics.Stopwatch]::StartNew()
    while ($watch.Elapsed.TotalSeconds -lt $Timeout) {
        Read-Nodes $Nodes
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 100
    }
    foreach ($node in $Nodes) { $node.Lines | Select-Object -Last 15 | Write-Host }
    throw $Reason
}

function Test-Placement($Group, $Digest) {
    $totals = [int[]]::new(6)
    foreach ($node in $Group) {
        $directory = Join-Path $root "s/$($node.Port)/$Digest"
        $chunks = @(Get-ChildItem -LiteralPath $directory -Filter '*.chunk' -ErrorAction SilentlyContinue)
        if ($chunks.Count -ge 6) { return $false }
        foreach ($file in $chunks) {
            $totals[[Convert]::ToInt32($file.BaseName, 16)]++
        }
    }
    return ($totals -notcontains 0 -and $totals -notcontains 1)
}

function Find-Chunk($Node, $Digest, $Index) {
    Join-Path $root ('s/{0}/{1}/{2:x8}.chunk' -f $Node.Port, $Digest, $Index)
}

function Test-Trace($Group, [string]$Pattern) {
    foreach ($node in $Group) {
        if ($node.Lines -match $Pattern) { return $true }
    }
    return $false
}

$nodes = @()
$ports = @()
$sockets = @()
try {
    try {
        foreach ($index in 0..4) {
            $socket = [Net.Sockets.UdpClient]::new([Net.IPEndPoint]::new([Net.IPAddress]::Loopback, 0))
            $sockets += $socket
            $ports += $socket.Client.LocalEndPoint.Port
        }
    } finally {
        foreach ($socket in $sockets) { $socket.Dispose() }
    }
    $nodes += Start-Node $ports[0] 0 'JOIN_ACK,HEARTBEAT' -UploadFaults
    $nodes += Start-Node $ports[1] $ports[0] 'JOIN,CHAT,CHUNK_REQUEST,FILE_LIST_ACK,CHUNK_HASH_ACK,CHUNK_HAVE_ACK'
    $nodes += Start-Node $ports[2] $ports[0] 'CHAT_ACK_SEND,CHUNK_ACK'
    $nodes += Start-Node $ports[3] $ports[0]
    Wait-Condition $nodes {
        $added = @($nodes[0].Lines | Where-Object { $_ -like 'Added peer *' })
        $added.Count -ge 3
    } 12 'Peers failed to join'
    Wait-Condition $nodes {
        $nodes[2].Lines -match '^P2P_TEST_ASSIGNED_ID:\d+$'
    } 10 'Private message recipient did not join'
    $privateRecipient = ($nodes[2].Lines | Where-Object {
        $_ -match '^P2P_TEST_ASSIGNED_ID:\d+$'
    } | Select-Object -First 1).Split(':')[-1]
    Send-Node $nodes[0] '/peers'
    Wait-Condition $nodes {
        $nodes[0].Lines -match "^Peer $privateRecipient \(UDP port "
    } 5 'Peer list did not show the private message recipient'
    Send-Node $nodes[0] "/msg $privateRecipient fault-direct-message"
    Send-Node $nodes[0] 'fault-chat-first'
    Send-Node $nodes[0] 'fault-chat-second'
    Wait-Condition $nodes {
        @($nodes | Select-Object -Skip 1 | Where-Object {
            $_.Lines -match 'Chat from peer .*\): fault-chat-second$'
        }).Count -eq 3
    } 15 'Ordered chat did not survive a lost CHAT and ACK'
    foreach ($node in ($nodes | Select-Object -Skip 1)) {
        $delivered = @($node.Lines -match 'Chat from peer .*\): fault-chat-(first|second)$')
        if ($delivered.Count -ne 2 -or $delivered[0] -notlike '*fault-chat-first') {
            throw 'Ordered chat contained a duplicate or gap'
        }
    }
    Wait-Condition $nodes {
        $nodes[2].Lines.Contains('P2P_TEST_CHAT_DUPLICATE_ACK')
    } 8 'Private CHAT retry did not get a duplicate ACK'
    $direct = @($nodes[2].Lines -match 'Chat from peer .*\): \[private\] fault-direct-message$')
    if ($direct.Count -ne 1 -or ($nodes[1].Lines -match '\[private\] fault-direct-message$') -or
        ($nodes[3].Lines -match '\[private\] fault-direct-message$')) {
        throw 'Private chat must be displayed exactly once and only by its recipient'
    }
    Write-Host 'PASS: only the chosen peer received the private message, even after a dropped ACK.'
    $groupRecipient = ($nodes[1].Lines | Where-Object {
        $_ -match '^P2P_TEST_ASSIGNED_ID:\d+$'
    } | Select-Object -First 1).Split(':')[-1]
    Send-Node $nodes[0] '/group create lab'
    Send-Node $nodes[0] "/group add lab $groupRecipient"
    Send-Node $nodes[0] "/group add lab $privateRecipient"
    Send-Node $nodes[0] '/groups'
    Send-Node $nodes[0] '/g lab group-first'
    Send-Node $nodes[0] '/g lab group-second'
    Send-Node $nodes[0] "/group remove lab $groupRecipient"
    Send-Node $nodes[0] '/g lab group-after-removal'
    Send-Node $nodes[0] '/group delete lab'
    Send-Node $nodes[0] '/groups'
    Send-Node $nodes[0] 'group-test-barrier'
    Wait-Condition $nodes {
        @($nodes | Select-Object -Skip 1 | Where-Object {
            $_.Lines -match '\): group-test-barrier$'
        }).Count -eq 3
    } 15 'Group test did not complete'
    $groupPattern = '\): \[lab\] group-(first|second|after-removal)$'
    $firstMember = @($nodes[1].Lines -match $groupPattern)
    $secondMember = @($nodes[2].Lines -match $groupPattern)
    if ($firstMember.Count -ne 2 -or $firstMember[0] -notlike '*group-first' -or
        $firstMember[1] -notlike '*group-second' -or $secondMember.Count -ne 3 -or
        $secondMember[0] -notlike '*group-first' -or $secondMember[1] -notlike '*group-second' -or
        $secondMember[2] -notlike '*group-after-removal' -or ($nodes[3].Lines -match $groupPattern)) {
        throw 'Group chat delivery, order, or isolation was incorrect'
    }
    if (!($nodes[0].Lines -match '^Group lab: \d+ \d+$') -or
        !$nodes[0].Lines.Contains('No chat groups.')) {
        throw 'Group listing or deletion was incorrect'
    }
    Write-Host 'PASS: named group messages arrived in order only at the selected recipients.'
    foreach ($kind in @('JOIN', 'JOIN_ACK', 'HEARTBEAT')) {
        Wait-Condition $nodes { Test-Trace $nodes "^P2P_TEST_RETRANSMIT:$kind$" } 8 "Missing recovery after dropped $kind"
    }
    Write-Host 'PASS: membership and ordered chat recovered from dropped datagrams.'
    $fixture = Join-Path $root 'fixture.bin'
    $bytes = [byte[]]::new((5 * 262144) + 173)
    [Random]::new(804).NextBytes($bytes)
    [IO.File]::WriteAllBytes($fixture, $bytes)
    $digest = (Get-FileHash -LiteralPath $fixture).Hash.ToLowerInvariant()
    Send-Node $nodes[0] ('/index "' + $fixture + '"')
    Wait-Condition $nodes { Test-Placement $nodes $digest } 40 'Initial two-copy placement did not converge'
    Write-Host 'PASS: four C++ peers placed two copies per chunk with no complete copy on any peer.'
    foreach ($kind in @('FILE_LIST', 'CHUNK_HASH', 'CHUNK_HAVE')) {
        Wait-Condition $nodes {
            (Test-Trace $nodes "^P2P_TEST_DROPPED_ONCE:${kind}_ACK$") -and
            (Test-Trace $nodes "^P2P_TEST_RETRANSMIT:$kind$")
        } 15 "Missing catalog retry for $kind"
    }
    Wait-Condition $nodes {
        (Test-Trace $nodes '^P2P_TEST_DROPPED_CHUNK_DATA:') -and
        (Test-Trace $nodes '^P2P_TEST_CHUNK_RETRANSMIT:') -and
        (Test-Trace $nodes '^P2P_TEST_CHUNK_RTT:') -and
        (Test-Trace $nodes '^P2P_TEST_FORCED_BUSY:') -and
        (Test-Trace $nodes '^P2P_TEST_REAL_BUSY:')
    } 15 'Transfer loss, timing, or BUSY checks did not run'
    foreach ($kind in @('CHUNK_REQUEST', 'CHUNK_ACK')) {
        Wait-Condition $nodes {
            (Test-Trace $nodes "^P2P_TEST_DROPPED_ONCE:$kind$") -and
            (Test-Trace $nodes "^P2P_TEST_RETRANSMIT:$kind$")
        } 15 "Missing data plane retry for $kind"
    }
    Write-Host 'PASS: catalog ACK retries, selective fragment retry, adaptive chunk RTT, and BUSY handling.'

    $receiver = $nodes[3]
    # Index the same single-chunk fixture on two peers. Automatic replica fetches
    # then cannot race the deliberate corruption in the download test.
    $corruptPeer = $nodes[0]
    $alternate = $nodes[1]
    $corruptIndex = 0
    $fallbackFixture = Join-Path $root 'fallback-fixture.bin'
    $fallbackData = [byte[]]::new(32013)
    [Random]::new(53).NextBytes($fallbackData)
    [IO.File]::WriteAllBytes($fallbackFixture, $fallbackData)
    $fallbackDigest = (Get-FileHash -LiteralPath $fallbackFixture).Hash.ToLowerInvariant()
    $assigned = $corruptPeer.Lines | Where-Object { $_ -match '^P2P_TEST_ASSIGNED_ID:\d+$' } | Select-Object -First 1
    $corruptId = $assigned.Split(':')[-1]
    $alternateAssigned = $alternate.Lines | Where-Object { $_ -match '^P2P_TEST_ASSIGNED_ID:\d+$' } | Select-Object -First 1
    $alternateId = $alternateAssigned.Split(':')[-1]
    Send-Node $corruptPeer ('/index "' + $fallbackFixture + '"')
    Send-Node $alternate ('/index "' + $fallbackFixture + '"')
    $filePrefix = $fallbackDigest.Substring(0, 8)
    Wait-Condition $nodes {
        ($receiver.Lines -match "^Learned chunk 0 of $filePrefix from peer $corruptId$") -and
        ($receiver.Lines -match "^Learned chunk 0 of $filePrefix from peer $alternateId$")
    } 15 'Receiver did not learn both sources for the corruption test'
    $corruptPath = Find-Chunk $corruptPeer $fallbackDigest $corruptIndex
    $original = [IO.File]::ReadAllBytes($corruptPath)
    $damaged = [byte[]]$original.Clone()
    $damaged[0] = $damaged[0] -bxor 1
    try {
        [IO.File]::WriteAllBytes($corruptPath, $damaged)
        Send-Node $receiver "/test-prefer-owner $corruptId $corruptIndex"
        $fallback = Join-Path $root 'fallback.bin'
        Send-Node $receiver ('/download ' + $fallbackDigest + ' "' + $fallback + '"')
        Wait-Condition $nodes {
            $receiver.Lines -match "^P2P_TEST_HASH_MISMATCH:${fallbackDigest}:${corruptIndex}:$corruptId$"
        } 30 'Download did not reject the damaged replica'
        Wait-Condition $nodes {
            $receiver.Lines -match '^Downloaded and verified file:'
        } 40 'Download did not recover from a damaged replica'
        if ((Get-FileHash -LiteralPath $fallback).Hash -ine $fallbackDigest) { throw 'Fallback SHA-256 differs' }
    } finally {
        [IO.File]::WriteAllBytes($corruptPath, $original)
    }
    Write-Host 'PASS: the downloader rejected a corrupt chunk and verified the alternate copy.'
    $victim = $null
    foreach ($index in 0..5) {
        if (Test-Path -LiteralPath (Find-Chunk $receiver $digest $index)) { continue }
        $victim = $nodes | Select-Object -Skip 1 | Where-Object {
            $_.Port -ne $receiver.Port -and (Test-Path -LiteralPath (Find-Chunk $_ $digest $index))
        } | Select-Object -First 1
        if ($victim) { $crashIndex = $index; break }
    }
    if (-not $victim) { throw 'No remote source for the in-progress crash test' }
    Read-Nodes $nodes
    $join = $victim.Lines | Where-Object { $_ -match '^Joined as peer \d+$' } | Select-Object -First 1
    $victimId = $join.Split(' ')[-1]
    $receiverTrace = $receiver.Lines | Where-Object { $_ -match '^P2P_TEST_ASSIGNED_ID:\d+$' } | Select-Object -First 1
    $receiverId = $receiverTrace.Split(':')[-1]
    $receiverStart = $receiver.Lines.Count
    $sourceStart = $victim.Lines.Count
    $crashOutput = Join-Path $root 'source-crash.bin'
    Send-Node $receiver "/test-prefer-owner $victimId $crashIndex"
    Send-Node $receiver ('/download ' + $digest + ' "' + $crashOutput + '"')
    Wait-Condition $nodes {
        @($victim.Lines | Select-Object -Skip $sourceStart) -match "^P2P_TEST_SERVE_REQUEST:${receiverId}:${digest}:"
    } 15 'Selected C++ source did not start serving'
    if (Test-Path -LiteralPath $crashOutput) { throw 'Download finished before the source was stopped' }
    $victim.Proc.Kill()
    $victim.Proc.WaitForExit()
    $survivors = @($nodes | Where-Object { $_.Port -ne $victim.Port })
    Wait-Condition $survivors {
        $nodes[0].Lines.Contains("Peer $victimId timed out and was removed")
    } 15 'Bootstrap did not time out the crashed peer'
    Wait-Condition $survivors {
        @($receiver.Lines | Select-Object -Skip $receiverStart) -match '^Downloaded and verified file:'
    } 40 'The receiver did not finish after its source crashed'
    if ((Get-FileHash -LiteralPath $crashOutput).Hash -ine $digest) { throw 'Source-crash SHA-256 differs' }
    Write-Host 'PASS: a download finished with the correct SHA-256 after an active source crashed.'
    Wait-Condition $survivors { Test-Placement $survivors $digest } 40 'Repair did not restore two copies'
    Write-Host 'PASS: the C++ survivors restored two copies per chunk after a crash.'
    $entryPeer = $survivors | Where-Object { $_.Port -ne $ports[0] } | Select-Object -First 1
    $late = Start-Node $ports[4] $entryPeer.Port
    $nodes += $late
    Wait-Condition (@($survivors) + @($late)) {
        $late.Lines -match '^Received FILE_LIST .*: 1 file record'
    } 15 'Late peer did not receive the catalog'
    $download = Join-Path $root 'late-download.bin'
    Send-Node $late ('/download ' + $digest + ' "' + $download + '"')
    Wait-Condition (@($survivors) + @($late)) {
        $late.Lines -match '^Downloaded and verified file:'
    } 40 'Late peer did not finish downloading'
    if ((Get-FileHash -LiteralPath $download).Hash -ine $digest) { throw 'Downloaded SHA-256 differs' }
    Write-Host 'PASS: a late C++ peer joined through a regular peer, received the catalog, and downloaded the verified file.'
    Write-Host "C++ FAULT TESTS PASSED. Test data: $root"
} finally {
    foreach ($node in $nodes) {
        if (-not $node.Proc.HasExited) {
            try { Send-Node $node '/quit' } catch { }
            if (-not $node.Proc.WaitForExit(3000)) { $node.Proc.Kill(); $node.Proc.WaitForExit() }
        }
        $node.Proc.Dispose()
    }
}
