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

    [ValidateRange(2, 32)]
    [int]$ExpectedPeers = 4,

    [string]$TestId = "demo1",

    [string]$CppExe,

    [switch]$CheckFiles,

    [ValidateRange(10, 3600)]
    [int]$Timeout = 120
)

if ($CppExe) {
    $CppExe = (Resolve-Path -LiteralPath $CppExe -ErrorAction Stop).Path
}
Set-Location $PSScriptRoot

$argsList = @(
    "-B",
    "integration_test.py",
    "--lan",
    "--port", "$Port",
    "--name", $Name,
    "--test-id", $TestId,
    "--expected-peers", "$ExpectedPeers",
    "--ip", $IP,
    "--timeout", "$Timeout"
)

if ($CppExe) {
    $argsList += @("--cpp-exe", $CppExe)
}
if ($CheckFiles) {
    $argsList += "--check-files"
}

if ($Role -eq "peer") {
    if (-not $Bootstrap) {
        throw "Peer mode requires -Bootstrap, for example 172.19.148.193:5000"
    }
    $argsList += @("--bootstrap", $Bootstrap)
}

python @argsList
exit $LASTEXITCODE
