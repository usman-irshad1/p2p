# Standalone C++17 peer for Windows

You can copy this folder by itself. The executable implements membership, reliable chat, catalog exchange, replication and repair, chunk transfer, and verified downloads. It uses Winsock, BCrypt, and the Windows C runtime. The build and verification scripts use PowerShell.

## Build and test

In PowerShell, run:

```powershell
.\build.ps1
.\build\p2p_peer.exe --selftest
.\test_local.ps1
.\test_faults.ps1
```

The build uses a Windows C++17 toolchain such as MinGW-w64. If needed, specify its path with `.\build.ps1 -Compiler 'C:\Strawberry\c\bin\g++.exe'`. The executable is written to `build\p2p_peer.exe`. The self-test checks peer routing, duplicate IDs, and exact ACK handling. Use `PORT --selftest` to run the checks before starting a peer.

`test_local.ps1` starts three C++ peers on localhost and verifies chat and SHA-256 file transfer. `test_faults.ps1` exercises loss, retries, BUSY replies, corruption, replica repair, source crashes, and late joining with C++ peers on localhost.

## Run peers manually

Start the bootstrap in one terminal, then start a second peer in another terminal opened in this folder.

```powershell
.\build\p2p_peer.exe 5000
.\build\p2p_peer.exe 5001 127.0.0.1:5000
```

Type a line to send chat. Use `/files` to list the catalog, `/index "path"` to share a file, `/download FILE_ID_HEX "output_path"` to download it, and `/quit` to leave. Distributed placement requires at least three peers. Each peer stores its chunks by port under `peer_chunks`. Set `P2P_STORE_DIR` to choose another storage root.

## Test across computers

Copy the built executable and `run_lan_test.ps1` to each computer. Run from the build folder's parent, or pass the executable path with `-Exe`. Use each computer's LAN IPv4 address for `-IP`, the same `-TestId` and `-ExpectedPeers` everywhere, and a unique `-Name` for each participant.

```powershell
# Bootstrap
.\run_lan_test.ps1 -Role bootstrap -Name first -IP 192.168.1.10 -Port 5000 -ExpectedPeers 3 -TestId cpp-demo -CheckFiles

# Joiner. Run this on both joiners with their own -Name and -IP.
.\run_lan_test.ps1 -Role peer -Name second -IP 192.168.1.11 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 3 -TestId cpp-demo -CheckFiles
```

Look for `C++ LAN FILE TEST PASSED` on each participant. Omit `-CheckFiles` on every participant for a chat-only check.

## Diagnostics

Set `P2P_TEST_TRACE=1` in the peer's environment to enable test diagnostics. `P2P_TEST_DROP_ONCE` accepts a comma-separated list of supported packet names, including JOIN, JOIN_ACK, HEARTBEAT, CHAT, CHAT_ACK_SEND, ACK, FILE_LIST_ACK, CHUNK_HASH_ACK, CHUNK_HAVE_ACK, CHUNK_REQUEST, and CHUNK_ACK. Separate upload controls are `P2P_TEST_DROP_FIRST_CHUNK_DATA`, `P2P_TEST_BUSY_FIRST_CHUNK_REQUEST`, and `P2P_TEST_HOLD_FIRST_CHUNK_SEND_SECONDS`. In test mode, `/test-prefer-owner PEER_ID [CHUNK_INDEX]` selects the source to try first for a download.

Chunk uploads use 32-fragment selective ACK windows and send up to four fragments per burst, with 5 ms between bursts. Chat and chunk ACK samples feed the same per-peer retransmission estimator. Retransmitted packets are excluded from RTT sampling.
