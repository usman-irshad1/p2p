param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("bootstrap", "peer")]
    [string]$Role,

    [Parameter(Mandatory = $true)]
    [string]$Name,

    [Parameter(Mandatory = $true)]
    [string]$IP,

    [Parameter(Mandatory = $true)]
    [int]$Port,

    [string]$Bootstrap,

    [ValidateRange(2, 256)]
    [int]$ExpectedPeers = 4,

    [string]$TestId = "demo1"
)

Set-Location $PSScriptRoot

$argsList = @(
    "integration_test.py",
    "--lan",
    "--port", "$Port",
    "--name", $Name,
    "--test-id", $TestId,
    "--expected-peers", "$ExpectedPeers",
    "--ip", $IP
)

if ($Role -eq "peer") {
    if (-not $Bootstrap) {
        throw "Peer mode requires -Bootstrap, for example 172.19.148.193:5000"
    }
    $argsList += @("--bootstrap", $Bootstrap)
}

python @argsList
exit $LASTEXITCODE
