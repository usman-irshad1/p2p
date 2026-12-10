# C++ P2P UDP Group Communication and File Sharing

## Summary

The Windows C++17 peer supports group chat, direct messages, and distributed file sharing over IPv4 UDP. A bootstrap peer introduces new members. Peers then exchange membership, chat, catalog, and file-transfer messages directly, with file chunks stored across the group.

## Design and implementation

| Subsystem | C++ behavior |
| --- | --- |
| Protocol v2 | The codec parses typed packets with a 20-byte network-byte-order header, a 1,024-byte datagram limit, and a checksum. See the [wire specification](protocol.md). |
| Membership | A joiner retries JOIN, receives its peer ID and a membership snapshot in JOIN_ACK, and discovers the group. Heartbeats detect silent peers. LEAVE announces graceful departure. |
| Chat | One ordered stream per recipient uses session IDs, packet sequences, exact ACKs, and retries. Receivers suppress duplicates. The same exchange supports group and direct messages. |
| File placement | Files use SHA-256 IDs and 256 KiB chunks. Eligible files are distributed with a target of two owners per chunk while avoiding a complete-file replica on one peer. |
| Downloads | The scheduler can fetch chunks concurrently from multiple owners. Selective ACKs drive fragment retransmissions. The downloader checks each chunk digest and verifies the final file before saving it. |
| Recovery | A transfer can switch owners after a stalled source or a corrupt chunk. Surviving peers can restore replicas when verified copies remain, and late joiners learn the catalog. |

The build uses Winsock 2 for UDP, Windows BCrypt for SHA-256, and the C++17 standard library. The [project README](Readme.md) maps classes and source files to their responsibilities.

## C++ verification

| Check | Recorded result |
| --- | --- |
| Windows build and executable self-test | The build and peer helper checks passed. |
| Protocol codec | All 19 packet types passed round-trip tests. All 14 malformed datagrams were rejected, including bad checksums, invalid header fields, invalid UTF-8, and invalid chunk bounds. |
| Three-peer localhost smoke test | Peers discovered one another, exchanged chat, and verified a transferred file by SHA-256. |
| Four-peer localhost fault test | Peers passed ordered chat and private-message delivery with packet loss, two-copy placement, catalog ACK retries, selective fragment retry, adaptive retry timing, BUSY handling, corrupt replica fallback, source-crash recovery, replica repair, and late joining. |
| Manual four-peer localhost demo | Screenshots show all four peers joining, group and direct chat, a 22-chunk file in the catalog, and a verified download. |

The [tester guide](tester/README.md) lists the exact build and test commands. The [illustrated instructions](cpp/Instructions%20to%20Use.md) show the manual localhost and LAN walkthroughs.

## Performance and LAN status

The project owner reported a successful four-computer C++ LAN test. The automated verification results above are from localhost runs.

### Measured C++ localhost run

The four-peer fault suite used a 1,310,893-byte file split into six chunks. Timings are elapsed wall-clock time from issuing the download command until the test confirmed the completed file's SHA-256. These figures come from one instrumented run on a single Windows machine.

| Scenario | Verified bytes | Elapsed | Effective rate |
| --- | ---: | ---: | ---: |
| Download by the late-joining peer | 1,310,893 | 3.265 s | 0.383 MiB/s |
| Download with an active source terminated mid-transfer | 1,310,893 | 6.271 s | 0.199 MiB/s |

The rate divides verified bytes by elapsed time and includes retry and verification overhead. The four-computer LAN run establishes connectivity and operation as reported by the project owner. The table measures localhost only.

## Limitations

- The C++ implementation targets Windows and uses IPv4 UDP. The manual LAN test requires the participating addresses and UDP ports to be reachable.
- JOIN_ACK fits in a single datagram and can carry at most 125 IPv4 peer records.
- Peer and catalog state are kept in memory. Authentication, encryption, and NAT traversal are outside the current implementation.
- Replica repair requires a surviving verified copy. The four-peer localhost fault tests cover selected failures and packet-loss scenarios.
