param(
    [string]$PeerExecutable = (Join-Path $PSScriptRoot 'build\p2p_peer.exe'),
    [switch]$SmokeTest
)

$ErrorActionPreference = 'Stop'
if ([Threading.Thread]::CurrentThread.GetApartmentState() -ne 'STA') {
    throw 'Run with Windows PowerShell in STA mode: powershell.exe -STA -File .\run_gui.ps1'
}
$exe = (Resolve-Path -LiteralPath $PeerExecutable).Path
if (-not ('P2pDesktop.PeerWindow' -as [type])) {
    Add-Type -Path (Join-Path $PSScriptRoot 'PeerWindow.cs') -ReferencedAssemblies @(
        'System.dll', 'System.Core.dll', 'System.Windows.Forms.dll', 'System.Drawing.dll'
    )
}
if ($SmokeTest) {
    [P2pDesktop.PeerWindow]::SmokeTest($exe)
} else {
    [P2pDesktop.PeerWindow]::Run($exe)
}
