# C++ peer tests

These tests give us a repeatable way to check the C++ peer after a code change and catch regressions before merging. Run the relevant checks while developing and the full local suite before merging changes that affect packet handling, chat, or file transfer.

Use Windows PowerShell from the repository root. Build the peer once. Replace the example compiler path with your own MinGW-w64 C++17 compiler.

```powershell
$compiler = 'C:\Strawberry\c\bin\g++.exe'
.\cpp\build.ps1 -Compiler $compiler
```

| Test | Checks | Success message |
| --- | --- | --- |
| [protocol_vectors.cpp](protocol_vectors.cpp) | All 19 protocol v2 packet types round-trip. Malformed packets are rejected. | `Passed 19 packet round trips and all malformed-packet checks.` |
| [test_local.ps1](test_local.ps1) | Three localhost peers discover each other, exchange group chat, and transfer a generated file with SHA-256 verification. | `All three C++ peers passed.` |
| [test_faults.ps1](test_faults.ps1) | Four localhost peers recover from selected packet drops, lost ACKs, busy sources, corrupted replicas, and a source crash. Also checks direct-message delivery, replica repair, and late joining. | `C++ FAULT TESTS PASSED` |
| [run_lan_test.ps1](run_lan_test.ps1) | One peer per Windows computer exchanges chat with the others. With `-CheckFiles`, it also verifies a generated file. | `C++ LAN CHAT TEST PASSED` or `C++ LAN FILE TEST PASSED` |

## Run locally

```powershell
.\cpp\build\p2p_peer.exe --selftest
& $compiler -std=c++17 -Wall -Wextra -Wpedantic -Werror .\tester\protocol_vectors.cpp .\cpp\protocol_design.cpp -o .\cpp\build\protocol_vectors.exe
if ($LASTEXITCODE -eq 0) { .\cpp\build\protocol_vectors.exe }
.\tester\test_local.ps1
.\tester\test_faults.ps1
```

The executable's built-in self-test checks peer helpers and prints `Peer helper tests passed.` The localhost scripts write test data and logs under `cpp\build`.

## Run on a LAN

Run `ipconfig` on every computer and use its connected adapter's IPv4 address. Start the bootstrap first. The [four-computer LAN walkthrough](../cpp/Instructions%20to%20Use.md#automated-four-computer-lan-test) has one command per machine. If you copy the script and executable separately, pass `-Exe 'C:\path\to\p2p_peer.exe'`.
