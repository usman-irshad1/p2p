<div align="center">

# P2P · UDP Chat & Distributed File Sharing

**Reliable chat. Replicated chunks. Multi-source downloads.**

A Computer Networks project built with Python sockets and an application-layer reliability protocol over UDP.

[Quick start](#quick-start) · [Commands](#terminal-commands) · [How it works](#how-it-works) · [Tests](#verification) · [Evidence](#project-documents)

</div>

---

## At a glance

| Component | Current implementation |
|---|---|
| Network | Peer-to-peer IPv4 UDP; bootstrap-assisted discovery |
| Protocol | Version 2 · 20-byte binary header · maximum 1,024-byte datagram |
| Chat | Per-recipient sessions, exact ACKs, retransmission, duplicate suppression and ordered delivery |
| Storage | 256 KiB chunks, two assigned owners per chunk, bounded HRW placement |
| Downloads | Up to four parallel chunk workers, alternate-source recovery and SHA-256 verification |
| Dependencies | Python 3 and its standard library; no third-party packages required |

**Latest recorded integration result:** passed on **29 November 2026**, covering 20 unit tests and a four-peer localhost workflow with a fifth late joiner. CHAT, JOIN, JOIN_ACK, HEARTBEAT, chunk requests/ACKs, catalog ACKs, and CHUNK_DATA loss were injected and recovered. A three-run localhost measurement summary is in [PROJECT_REPORT.md](../PROJECT_REPORT.md).

**Latest LAN smoke test:** passed on three separate computers (bootstrap plus two peers), confirming bidirectional UDP/chat through the active Wi-Fi/firewall setup. The assignment's four-peer minimum still needs a fourth physical computer on the LAN; the localhost integration test covers four peers and a fifth late joiner.

## Quick start

### 1. Get the project

```bash
git clone https://github.com/usman-irshad1/p2p.git
cd p2p/python
```

In Windows PowerShell, run `Set-Location -LiteralPath $env:USERPROFILE` before the clone. In Bash, run `cd ~`. If the repository already exists, open its `python` folder directly. Replace example profile names, file paths, and LAN addresses with your own values.

The examples use `python`. On systems where Python 3 is named `python3`, substitute that command.

### 2. Start four peers

Open four terminals in the repository's python folder. Start the bootstrap peer first:

```bash
python p2p_file.py 5000
```

Then run one additional peer per terminal:

```bash
python p2p_file.py 5001 127.0.0.1:5000
python p2p_file.py 5002 127.0.0.1:5000
python p2p_file.py 5003 127.0.0.1:5000
```

Wait for membership to settle before indexing files. Type ordinary text into a peer terminal to send a group chat message. Press **Ctrl+C** to leave gracefully.

### 3. Share and download a file

On a sharing peer:

```text
/index "/absolute/path/to/shared-file.bin"
/files
```

On Windows, a path such as `/index "C:\Users\YourName\Documents\shared-file.bin"` also works.

Copy the 64-character file ID from the catalog, then use another peer:

```text
/download FILE_ID_HEX
```

The reconstructed file is saved to `downloads/<catalog-filename>` unless an output path is supplied. Downloads use private temporary staging; downloading a complete file does not advertise every chunk as a stored replica.

For the assignment demonstration, use **at least four peers** and files large enough to contain several chunks. Placement requires at least three joined peers; with only three peers, a two-chunk file cannot satisfy both two replicas per chunk and the rule that no peer stores the complete file.

### Running on separate computers

All participants must use the same current code and protocol version. Replace the loopback address with the bootstrap machine's reachable LAN IPv4 address:

```bash
# Bootstrap machine — example LAN address
python p2p_file.py 5000 --ip 192.168.1.10

# Another machine — example LAN address
python p2p_file.py 5001 192.168.1.10:5000 --ip 192.168.1.11
```

Use your machines' actual addresses. Permit inbound UDP on each peer's chosen port in the host firewall. The program binds to `0.0.0.0` and can detect its advertised address; `--ip` overrides that choice. Loopback (`127.0.0.1`) connects only peers on the same computer. NAT traversal is not implemented.

### Automated LAN/firewall smoke test

Run this mode simultaneously on every computer. Give each computer a different `--name`, and use the same `--test-id` and `--expected-peers` on all of them. `--expected-peers` includes the local peer. On the bootstrap computer, omit `--bootstrap`; on the other computers, use the bootstrap computer's reachable LAN address. Example for four computers (replace addresses and names):

```bash
# Bootstrap computer
python integration_test.py --lan --port 5000 --name peer1 --test-id demo1 --expected-peers 4 --ip 192.168.1.10

# Run on each of the other three computers
python integration_test.py --lan --port 5001 --name peer2 --test-id demo1 --expected-peers 4 --bootstrap 192.168.1.10:5000 --ip 192.168.1.11
```

Use distinct ports and names for the remaining computers. The mode starts a real peer, repeatedly sends a uniquely labelled group-chat message, and passes only after receiving messages from the expected other peers. This checks the actual UDP paths needed for peer joining and chat through the machines' current network/firewall setup. A timeout indicates that at least one peer could not complete the check; confirm all machines are on a mutually reachable LAN and that their firewalls allow inbound and outbound UDP on the selected ports. The test reports connectivity only and does not edit firewall settings. It does not test internet/NAT traversal.

For PowerShell, `run_lan_test.ps1` wraps the same mode. Run it from the `python` folder. For mixed testing, use `-CppExe ..\cpp\build\p2p_peer.exe` on C++ nodes and `-CheckFiles` on every node to verify a generated file as well as chat. Use `-ExpectedPeers 3` for three computers or `-ExpectedPeers 4` for the assignment's four-computer check, with the same value on every machine. Example:

```powershell
.\run_lan_test.ps1 -Role bootstrap -Name usman -IP 192.168.1.10 -Port 5000 -ExpectedPeers 4 -TestId demo1
.\run_lan_test.ps1 -Role peer -Name peer2 -IP 192.168.1.11 -Port 5001 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId demo1
```

## Terminal commands

| Input | Action |
|---|---|
| Any ordinary text | Queue a CHAT for every currently active recipient |
| `/files` | Show known files and chunk ownership |
| `/index "PATH"` | Hash a file, split it into chunks and request distributed replicas |
| `/download FILE_ID_HEX` | Fetch and reconstruct a catalog file in `downloads/` |
| `/download FILE_ID_HEX "OUTPUT_PATH"` | Reconstruct the file at a chosen destination |
| Ctrl+C | Send LEAVE and stop the peer |

Each peer stores chunks separately under `peer_chunks/<port>/`. Set the `P2P_STORE_DIR` environment variable before startup to choose a different base directory. Peer lists, catalog metadata and transfer queues are maintained in memory.

## How it works

```mermaid
flowchart TD
    A[Join through a bootstrap peer] --> B[Discover active peers]
    B --> C{Operation}
    C --> D[Reliable group chat]
    C --> E[Index and distribute chunks]
    D --> F[Validate, deliver in order and ACK]
    E --> G[Two assigned owners per chunk]
    G --> H[Download from multiple peers]
    H --> I[Verify chunk hashes and full-file SHA-256]
    B --> J[Heartbeat or LEAVE updates membership]
    J --> K[Repair missing replicas and rebalance on join]
    K --> G
```

### Reliable chat

- Each recipient has an independent stream and an eight-packet sending window.
- Version 2 CHAT payloads contain a session ID, a chat sequence and UTF-8 text, with a **996-byte text limit**.
- Receivers validate the version, checksum, lengths, sequence fields and UTF-8 before acknowledging a CHAT.
- Expected messages display once. Recognized duplicates are ACKed again; future messages are discarded without an ACK and recovered by retransmission.
- RTO begins at 1 second, adapts from unambiguous ACK timings and is clamped to 0.2–3 seconds. Heartbeats run every 2 seconds; a peer times out after 6 seconds.

See [Reliable Ordered Chat Rules](../RELIABLE_CHAT_RULES.md) for session resets, ordering and retry semantics.

### Distributed file transfer

- Bounded highest-random-weight (HRW) placement selects two distinct owners per chunk while avoiding a complete-file replica on one peer.
- FILE_LIST, CHUNK_HASH and CHUNK_HAVE messages have matching acknowledgements and bounded retries.
- Chunk receivers verify SHA-256 before storing or advertising a chunk. The completed download is checked against the full-file SHA-256 ID.
- Downloads prefer rare chunks, use a sliding pool of up to four workers and cap planned source concurrency at two per source.
- Ranged CHUNK_REQUEST packets support resume offsets. CHUNK_ACK tracks selective fragment receipt; CHUNK_NAK reports missing, busy or corrupt sources.
- On departure or timeout, surviving owners coordinate replica repair. Late joiners fetch their assigned chunks, retrying with refreshed owner lists; older replicas are retained.

<details>
<summary><strong>Current transfer settings</strong></summary>

| Setting | Value in code |
|---|---:|
| Chunk size | 256 KiB |
| Selective fragment window | 32 fragments |
| Maximum fragment send rounds | 8 |
| Burst pacing | 4 fragments, then 5 ms pause |
| Minimum chunk RTO | 0.5 seconds |
| Simultaneous outgoing chunk transfers per peer | 1; additional requests receive BUSY |
| Requested UDP receive buffer | 4 MiB; the operating system may clamp it |
| FILE_LIST / CHUNK_HASH / CHUNK_HAVE retry timeout | 1 second |
| Retries for each of those control messages | 5 |

These are implementation settings, not measured throughput guarantees.

</details>

### Protocol v2 on the wire

A UDP datagram contains one application packet, up to 1,024 bytes including its 20-byte header. Integers are big-endian. The header holds source and destination peer IDs (2 bytes each), type and version (1 each), flags (2), group ID (4), sequence number, ACK number, payload length, and checksum (2 each). Flags and group ID are reserved as zero. The 16-bit Internet checksum covers the header and payload with the checksum field cleared before calculation.

- **Discovery.** `JOIN` goes to the bootstrap address. `JOIN_ACK` assigns the peer ID and provides a peer snapshot. `HEARTBEAT`, `LEAVE`, and `PEER_LIST_REQ` maintain and repair membership.
- **Chat.** `CHAT` carries a session ID, a per-stream message sequence, and UTF-8 text. `ACK` names the exact packet sequence. A duplicate gets another ACK without a second display.
- **Files.** `FILE_LIST`, `CHUNK_HASH`, and `CHUNK_HAVE` advertise metadata, expected digests and replica locations. Each has its own acknowledgment. `CHUNK_REQUEST` requests a byte range, `CHUNK_DATA` supplies fragments, and `CHUNK_ACK` combines the contiguous offset with a 32-bit selective acknowledgment bitmap. `CHUNK_NAK` reports a request failure such as a busy sender. The receiver verifies chunk hashes and the final file SHA-256.

See the [protocol specification](../protocol.md) for packet IDs, field offsets, payloads, and message sequences.

## Verification

Run the unit suite:

```bash
python -m unittest discover -s tests -v
```

Run the protocol's built-in checks:

```bash
python protocol_design.py
```

Run the complete localhost checker:

```bash
python integration_test.py
```

The top-level checker runs the unit suite, chooses free consecutive UDP ports and launches `tests/integration_test.py`. Set `P2P_TEST_PORT` if a specific base port is required. Test files and peer stores are temporary; timing results are written to `output/integration_metrics.csv`.

| Recorded coverage | Result |
|---|---|
| Protocol, chat-session, placement, failover and membership-boundary unit suite | 20 tests passed |
| Four-peer membership and ordered chat | Passed |
| Rapid concurrent joins and unique peer IDs | Passed |
| Duplicate peer ID rejection and JOIN_ACK datagram-size boundary | Passed in unit tests; JOIN_ACK capped at 125 records |
| Two 2.5 MB files indexed by each of five peers | Passed |
| Replica placement without a complete-file owner | Passed |
| Fifth-peer late-join rebalancing | Passed |
| Deliberately dropped CHAT and CHAT ACK | Passed; ordered delivery and duplicate suppression held |
| Deliberately dropped FILE_LIST_ACK, CHUNK_HASH_ACK and CHUNK_HAVE_ACK | Passed; sender retries recovered |
| Deliberately dropped JOIN, JOIN_ACK and HEARTBEAT | Passed; JOIN retry and next heartbeat recovered |
| Deliberately dropped CHUNK_REQUEST and CHUNK_ACK | Passed; request retry and data retransmission recovered |
| Deliberately dropped CHUNK_DATA fragment and retransmission | Passed |
| Simulated BUSY response | Passed |
| Real outgoing chunk-send slot saturation and BUSY recovery | Passed |
| Corrupt stored chunk and fallback to a valid replica | Passed |
| Multi-source download and full-file SHA-256 | Passed |
| Source crash, download recovery, timeout removal and replica repair | Passed |

The table summarizes successful localhost test runs. It does not establish reliability across every loss pattern or real LAN deployment.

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

### Saved localhost measurements

The latest values are in [integration_metrics.csv](output/integration_metrics.csv). Three scenario runs and the comparison graphs are in [performance_runs.csv](output/performance_runs.csv), [performance_runs.svg](output/performance_runs.svg), and [performance_runs.png](output/performance_runs.png). All scenario assertions passed; the first run's final CSV write was blocked by sandbox permissions, while the next two runs completed with `INTEGRATION TEST PASSED`. These are controlled localhost test runs, not general benchmarks.

| Measurement | Recorded value |
|---|---:|
| Chat broadcast delivery (mean of 3) | 1.105 seconds |
| 2.5 MB multi-source download (mean of 3) | 1.540 seconds |
| Download throughput (mean of 3) | 1.554 MiB/s |
| Corrupt-replica fallback (mean of 3) | 1.388 seconds |
| Source-crash download recovery (mean of 3) | 9.866 seconds |

All runs used localhost, selected packet drops, and a one-second upload-slot hold to exercise BUSY recovery. They are demonstration measurements, not a performance benchmark.

## Project documents

| File | Purpose |
|---|---|
| [p2p_file.py](p2p_file.py) | Live peer, membership, chat, transfer scheduling and repair |
| [protocol_design.py](protocol_design.py) | Active binary protocol encoder, validators and self-tests |
| [file_catalog.py](file_catalog.py) | File metadata, chunk hashes and ownership tracking |
| [chunk_store.py](chunk_store.py) | Chunk storage and file assembly |
| [protocol.md](../protocol.md) | Protocol design reference |
| [RELIABLE_CHAT_RULES.md](../RELIABLE_CHAT_RULES.md) | Reliable ordered chat specification |
| [FIXES.md](FIXES.md) | Fix history and known implementation limitations |
| [tests/test_fixes.py](tests/test_fixes.py) | Unit regression tests |
| [tests/integration_test.py](tests/integration_test.py) | Live multi-peer integration scenarios |
| [tests/lan_smoke_test.py](tests/lan_smoke_test.py) | Opt-in multi-computer LAN/firewall smoke test |
| [Debugging evidence](../evidence/p2p_debug_outputs.pdf) | Terminal screenshots; successful integration evidence on pages 34–37 and three-computer LAN smoke test on page 38 |
| [Protocol design report](output/pdf/CN_A-3_P2P_Protocol_Design_Project_Aligned_v2.pdf) | Project-aligned protocol report |
| [Project report](../PROJECT_REPORT.md) | Design, verification results, measurements, limitations and submission status |
| [Demo guide](DEMO_GUIDE.md) | Repeatable local demo steps and final checklist |

Use `protocol_design.py` for the active implementation; the similarly named file containing a space is a separate legacy copy.

## Remaining work and limitations

- [x] Three-computer LAN smoke test passed for the bootstrap plus two peers; the fourth physical peer remains to be tested.
- [ ] Run the LAN smoke test on four separate computers; localhost tests cannot verify firewall or Wi-Fi reachability.
- [ ] Extend large-group end-to-end testing beyond five peers; the suite checks placement with five IDs and the JOIN_ACK size cap as a unit boundary.
- [ ] Capture fresh screenshots from the current successful integration run and append them to the evidence PDF.
- [ ] Confirm the required report format and export the project report if the instructor requires PDF/Word.

Join rebalancing retains surplus replicas, so extra stored chunks can accumulate and safe replica removal remains future work. Chat streams now rotate to a fresh session after the 16-bit packet sequence drains at 65,535 messages. Catalog and membership state are not persistent. Checksums and SHA-256 detect corruption; they do not provide encryption or authenticate peers.
