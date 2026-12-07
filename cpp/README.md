# P2P UDP | C++17

A decentralized group chat and file-sharing application for Windows. A bootstrap peer introduces new members. Once connected, peers exchange messages and distribute file chunks directly over UDP.

**Platform** Windows · **Toolchain** MinGW-w64, C++17 · **Protocol** P2P v2 over IPv4 UDP

The C++ peer builds and runs independently and can communicate with Python peers using the same version 2 wire format.

[Quick start](#quick-start) · [File sharing](#share-and-verify-a-file) · [LAN setup](#run-across-computers-on-a-lan) · [Protocol](#protocol-version-2) · [Verification](#verification)

## Quick start

### Build

Install Git and a Windows MinGW-w64 compiler with C++17 support. In the commands below, replace the example compiler path with the full path to your compatible `g++.exe` if it differs. Open PowerShell and run:

```powershell
Set-Location -LiteralPath $env:USERPROFILE
git clone https://github.com/usman-irshad1/p2p.git
Set-Location -LiteralPath '.\p2p\cpp'
$compiler = 'C:\Strawberry\c\bin\g++.exe'
.\build.ps1 -Compiler $compiler
if ($?) { .\build\p2p_peer.exe --selftest }
```

`$env:USERPROFILE` points to your own Windows profile, regardless of your username. If you already cloned the repository or saved it elsewhere, skip the clone and use `Set-Location -LiteralPath 'D:\Projects\p2p\cpp'` with your actual checkout path. Run the build and test commands from that `cpp` folder.

The build uses the first `g++` on PATH. If compilation reports a missing `string_view` or `filesystem` header, select a newer MinGW-w64 compiler with C++17 library support. The example below uses the tested Strawberry Perl compiler path. Replace it with the full path to your compatible `g++.exe`. After a failed build, an executable from an earlier build may still be present. Run the self-test only after the build prints `Built`.

```powershell
.\build.ps1 -Compiler 'C:\Strawberry\c\bin\g++.exe'
.\build\p2p_peer.exe --selftest
```

The output is `cpp\build\p2p_peer.exe`. If PowerShell blocks a script under the current execution policy, run that script in a new PowerShell process with a process-only policy, for example `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\build.ps1`.

### Start four peers

In each new PowerShell window, enter the C++ folder before running a peer command.

```powershell
Set-Location -LiteralPath (Join-Path $env:USERPROFILE 'p2p\cpp')
```

If you cloned elsewhere, use the full path to your checkout's `cpp` folder.

Start the bootstrap in terminal 1. Run one join command in each remaining terminal.

| Terminal | Command |
| --- | --- |
| 1 | `.\build\p2p_peer.exe 5000` |
| 2 | `.\build\p2p_peer.exe 5001 127.0.0.1:5000` |
| 3 | `.\build\p2p_peer.exe 5002 127.0.0.1:5000` |
| 4 | `.\build\p2p_peer.exe 5003 127.0.0.1:5000` |

![Bootstrap starts on port 5000 and discovers the three joiners](images/bootstrap-chat.png)

### Send a group message

In the running peer on port 5003, type the message and press Enter.

```text
Hello everyone
```

![Peer on port 5003 sends the group message](images/peer-5003-send.png)

<details>
<summary>Compare the group message in the receiving terminals</summary>

![Peer on port 5001 receives the message](images/peer-5001-chat.png)

![Peer on port 5002 receives the message](images/peer-5002-chat.png)

![Peer on port 5002 still displays the same group message](images/peer-5002-chat-followup.png)

</details>

### List peers and send a direct message

In the sender's peer terminal, list the active peer IDs.

```text
/peers
```

![The sender lists three active peers and their IDs](images/peer-list.png)

Replace `PEER_ID` with the recipient's current ID from the list.

```text
/msg PEER_ID Hello
```

![The sender enters a direct message using the bootstrap peer ID](images/direct-message-sent.png)

![The recipient sees the message with the private label](images/direct-message-received.png)

Direct messages travel as plaintext over UDP. Enter `/quit` when you want a peer to leave and close.

## Share and verify a file

### Check the starting catalog

Enter `/files` in a peer terminal. A fresh session reports an empty catalog until a file is indexed.

![The peer shows an empty file catalog](images/empty-file-catalog.png)

### Index a file

With at least three peers running, pick a file of at least 2 MiB to see placement across several chunks. Replace the example path with your file's full path and enter the command in one peer.

```text
/index "C:\path\to\sample.bin"
```

![The sharing peer indexes the PowerPoint into 22 chunks](images/file-indexing.png)

### Find the file ID on another peer

In a different peer, enter `/files`. Wait for the catalog update if needed, then copy the full hexadecimal file ID.

![The receiving peer lists the file ID and chunk owners](images/chunk-replica-catalog.png)

### Download the file

In that same peer, replace `FILE_ID_HEX` with the copied ID. The output can be a filename or a full path ending in a filename. Choose a new filename to keep the original.

```text
/download FILE_ID_HEX "received.bin"
```

A folder-only destination causes the save error shown below. The retry uses a complete path and prints `Downloaded and verified file`.

![The terminal shows the folder-only error and the successful retry with a filename](images/download-verified-terminal.png)

![File Explorer shows the received PowerPoint alongside the original](images/downloaded-file-explorer.png)

### Compare file hashes

In PowerShell, run the following with the actual paths to the original and received files. Both SHA-256 hashes should match.

```powershell
Get-FileHash -Algorithm SHA256 'C:\path\to\sample.bin'
Get-FileHash -Algorithm SHA256 '.\received.bin'
```

The peer stores shared chunks under `peer_chunks\<port>` relative to its working directory by default. Set `$env:P2P_STORE_DIR` before starting the executable to choose a different storage root.

## Run across computers on a LAN

### Manual four-computer LAN walkthrough

On each Windows computer, run `ipconfig` and find **IPv4 Address** under the connected Wi-Fi or Ethernet adapter. Use the same LAN on all four computers. Replace the example IPs below with the current addresses. Every joiner uses computer 1's IP and port in its bootstrap argument.

Build the executable on each computer and run the matching command from its `cpp` folder. Start computer 1 first. If Windows Firewall blocks incoming traffic, allow the peer on the network in use or ask the computer's administrator to permit inbound UDP on that computer's selected port.

```powershell
# Computer 1
.\build\p2p_peer.exe 5000 --ip 192.168.18.127

# Computer 2
.\build\p2p_peer.exe 5001 192.168.18.127:5000 --ip 192.168.18.145

# Computer 3
.\build\p2p_peer.exe 5002 192.168.18.127:5000 --ip 192.168.18.146

# Computer 4
.\build\p2p_peer.exe 5003 192.168.18.127:5000 --ip 192.168.18.147
```

1. **Check membership and chat.** Enter `/peers` in each running peer and confirm it lists the other three. Type a different group message from each computer and check that all three recipients see it.
2. **Share files.** On each peer, run `/index "C:\path\to\file1.bin"` and `/index "C:\path\to\file2.bin"` with two distinct files of at least 2 MiB each. Run `/files` on another peer to see the catalog and chunk owners.
3. **Download.** Copy the full file ID and enter `/download FILE_ID_HEX "received.bin"` in another peer. Wait for `Downloaded and verified file`.
4. **Check failover.** Choose a sufficiently large replicated file. Start a new download with a different output filename, then stop one peer that is serving chunks while the download is still active. Close its window to simulate an abrupt exit, or enter `/quit` to test a graceful departure. If the download finishes before the source stops, repeat with a larger file. Check that the download finishes while another copy of each needed chunk remains available.
5. **Verify the result.** Run `Get-FileHash -Algorithm SHA256 'C:\path\to\original.bin'` on the source computer and `Get-FileHash -Algorithm SHA256 '.\received.bin'` on the receiving computer, using the actual paths and filenames. The hashes should match.

### Automated four-computer LAN test

Connect the four computers to the same LAN. On each computer, run:

```powershell
ipconfig
```

Find **IPv4 Address** under the connected Wi-Fi or Ethernet adapter. Substitute each computer's address for its example `-IP`. In all three join commands, replace the example `-Bootstrap` address with computer 1's IPv4 address. Allow inbound UDP on port 5000.

After building, run one command per computer from its `cpp` folder. Start computer 1 first.

```powershell
# Computer 1
.\run_lan_test.ps1 -Role bootstrap -Name peer1 -IP 192.168.1.10 -Port 5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 2
.\run_lan_test.ps1 -Role peer -Name peer2 -IP 192.168.1.11 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 3
.\run_lan_test.ps1 -Role peer -Name peer3 -IP 192.168.1.12 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 4
.\run_lan_test.ps1 -Role peer -Name peer4 -IP 192.168.1.13 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles
```

Look for `C++ LAN FILE TEST PASSED` on all four computers. Omit `-CheckFiles` on all four for a chat-only run.

## Architecture

- **Membership.** A joining peer sends `JOIN` and receives a list of known peers in `JOIN_ACK`. Peers announce membership changes and send heartbeats. `LEAVE` handles a graceful exit, and heartbeat timeouts remove peers that disappear.
- **Reliable chat.** The sender tracks exact ACKs from recipients and retries missing deliveries. A session ID and per-sender chat sequence let receivers buffer out-of-order messages and suppress duplicates.
- **Catalog and placement.** Indexing calculates the file's SHA-256 ID and splits the file into 256 KiB chunks. Peers announce file metadata, chunk hashes, and ownership. Placement assigns two owners per chunk and spreads multi-chunk files across peers. A late joiner receives the catalog and can take assigned chunks.
- **Download and recovery.** A download can fetch different chunks from several owners concurrently. Chunks travel as small UDP fragments with selective ACKs. The downloader checks each chunk hash, can switch owners after loss of progress or corruption, and verifies the rebuilt file against its SHA-256 ID. Surviving peers can repair missing replicas when enough peers and a valid copy remain.

## Protocol version 2

Each IPv4 UDP datagram carries one protocol packet. The maximum datagram payload is **1,024 bytes**, including the **20-byte** application header. Multibyte integers use network byte order (big-endian). The checksum is the 16-bit one's-complement Internet checksum over the complete packet with the checksum field zeroed during calculation.

| Byte offset | Field | Bytes |
| ---: | --- | ---: |
| 0 | Source peer ID | 2 |
| 2 | Destination peer ID | 2 |
| 4 | Packet type | 1 |
| 5 | Protocol version | 1 |
| 6 | Flags | 2 |
| 8 | Group ID, reserved as zero | 4 |
| 12 | Sequence number | 2 |
| 14 | ACK number | 2 |
| 16 | Payload length | 2 |
| 18 | Checksum | 2 |

Peer ID `0` is reserved for joining before assignment. Destination ID `65535` represents a group broadcast at the protocol level. The executable sends group chat to known peer addresses using individual UDP datagrams.

| Purpose | Packet types |
| --- | --- |
| Membership | `JOIN` (0), `LEAVE` (3), `HEARTBEAT` (4), `JOIN_ACK` (6), `NEW_PEER` (11), `PEER_LIST_REQ` (18) |
| Chat | `CHAT` (1), `ACK` (5) |
| Catalog and replication | `FILE_LIST` (8), `CHUNK_HAVE` (9), `REPLICATE_REQ` (10), `CHUNK_HASH` (14), `CHUNK_HASH_ACK` (15), `FILE_LIST_ACK` (16), `CHUNK_HAVE_ACK` (17) |
| Chunk transfer | `CHUNK_REQUEST` (2), `CHUNK_DATA` (7), `CHUNK_NAK` (12), `CHUNK_ACK` (13) |

See the [full protocol specification](../protocol.md) for exact payload layouts and message sequences. [protocol_design.hpp](protocol_design.hpp) and [protocol_design.cpp](protocol_design.cpp) define and implement the C++ wire codec.

## Verification

Run these from `cpp` after building.

```powershell
.\build\p2p_peer.exe --selftest
.\test_local.ps1
.\test_faults.ps1
```

| Check | Coverage |
| --- | --- |
| Executable self-test | Peer routing, duplicate IDs, and exact ACK handling |
| Local integration | Chat and SHA-256-verified file transfer with three C++ peers |
| Fault integration | Retries, BUSY replies, corrupt chunks, source crashes, replica repair, and late joining |

To demonstrate failover manually, run four peers and stop a peer serving chunks during an active download. Confirm that the download finishes and the SHA-256 matches the original.

Set `$env:P2P_TEST_TRACE = '1'` before launching a peer to enable diagnostic output.

The fault suite also checks private-message isolation after ACK loss, two replicas per chunk, catalog recovery, and a late peer downloading an existing file. A complete run ends with `C++ FAULT TESTS PASSED`.

For a manual direct-message check, get the recipient's ID with `/peers` and send `/msg PEER_ID Hello`. Verify the intended recipient sees the message once and the other peers do not display it.

### Manual feature checks

Start the four localhost peers from the quick start. Use a fresh storage directory for each test run so old replicas cannot affect the result.

| Feature | What to do | Expected result |
| --- | --- | --- |
| Membership and ordered chat | Send three numbered lines from one peer, then send a reply from another. | Each recipient sees the numbered lines once and in order. |
| Distributed storage | Index a file of at least 2 MiB. Run `/files` after replication settles. | Other peers learn the file ID. The integration suite checks two stored copies per chunk and distributed ownership. |
| Download and integrity | Run `/download FILE_ID_HEX "received.bin"` on another peer. Compare the source and destination SHA-256 hashes. | The hashes match. In PowerShell use `Get-FileHash`; on Linux use `sha256sum`. |
| Late join | With the file already shared, start a fifth peer on port 5004 using the original bootstrap address. Run `/files` and download from the new peer. | The new peer discovers the existing catalog and retrieves a verified copy. |
| Graceful exit and crash | Exit one peer normally. In a separate run, terminate a peer serving chunks during a download. | The group removes the departed peer. The download can switch sources when a valid replica remains. Use the automated fault scenario to reliably time the crash. |

### Mixed Python and C++ interoperability

On Windows, build the C++ executable first and run the following commands from the repository's `python` folder in separate PowerShell terminals. The Python helper starts Python by default and starts C++ when passed `-CppExe`. Use a different name and port for each terminal.

```powershell
.\run_lan_test.ps1 -Role bootstrap -Name py1 -IP 127.0.0.1 -Port 5100 -ExpectedPeers 3 -TestId mixed -CheckFiles
.\run_lan_test.ps1 -Role peer -Name cpp1 -IP 127.0.0.1 -Port 5101 -Bootstrap 127.0.0.1:5100 -ExpectedPeers 3 -TestId mixed -CheckFiles -CppExe ..\cpp\build\p2p_peer.exe
.\run_lan_test.ps1 -Role peer -Name py2 -IP 127.0.0.1 -Port 5102 -Bootstrap 127.0.0.1:5100 -ExpectedPeers 3 -TestId mixed -CheckFiles
```

Each participant checks group chat and the bootstrap's generated file. To exercise file sharing in the opposite direction, add `-CppExe ..\cpp\build\p2p_peer.exe` to the bootstrap command and start the joiner named `cpp1` in Python by removing that argument.

## Source layout

| Source | Responsibility |
| --- | --- |
| `p2p_file.cpp` | Console, UDP socket, membership, and chat |
| `protocol_design.*` | Packet encoding, decoding, and validation |
| `peer_files.cpp` | File commands, catalog exchange, and file packet dispatch |
| `file_catalog.*` | File metadata, chunk hashes, and ownership |
| `chunk_store.*` | Disk storage, reassembly, and hashing |
| `chunk_transfer.cpp`, `replica_placement.cpp` | Transfer and replica placement in the split implementation. Earlier revisions keep this logic in `peer_files.cpp`. |
