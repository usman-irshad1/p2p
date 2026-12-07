param([string]$Compiler = 'g++')

$ErrorActionPreference = 'Stop'
$compilerPath = (Get-Command -Name $Compiler -CommandType Application -TotalCount 1 -ErrorAction Stop).Source
$build = Join-Path $PSScriptRoot 'build'
$null = New-Item -ItemType Directory -Path $build -Force
$sources = @('p2p_file.cpp', 'peer_files.cpp', 'protocol_design.cpp',
             'file_catalog.cpp', 'chunk_store.cpp', 'chunk_transfer.cpp',
             'replica_placement.cpp') | ForEach-Object { Join-Path $PSScriptRoot $_ }
$exe = Join-Path $build 'p2p_peer.exe'
& $compilerPath -std=c++17 -O2 -static -Wall -Wextra -Wpedantic -Werror @sources -lws2_32 -lbcrypt -o $exe
if ($LASTEXITCODE -ne 0) {
    throw "C++ build failed with exit code $LASTEXITCODE"
}
Write-Host "Built $exe"
