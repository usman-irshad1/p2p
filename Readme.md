# P2P UDP group chat and file sharing

A Windows C++17 peer application for discovering peers, exchanging reliable chat, and sharing files across multiple computers. Peers use a bootstrap address to discover the group, then send chat and file data directly to one another.

**To build and run the application, follow the [illustrated Instructions to Use](cpp/Instructions%20to%20Use.md).** It covers localhost and LAN setup, chat, file sharing, and download verification.

## Protocol version 2

Each message is an IPv4 UDP datagram of up to 1,024 bytes, including a 20-byte header. The header carries the source and destination IDs, packet type, version, flags, group ID, sequence and acknowledgment numbers, payload length, and a 16-bit Internet checksum. Multibyte fields use network byte order.

| Operation | Packets | How it works |
| --- | --- | --- |
| Join and discover | `JOIN`, `JOIN_ACK`, `NEW_PEER` | A new peer contacts the bootstrap, receives an ID and a membership snapshot, and becomes known to the group. |
| Maintain membership | `HEARTBEAT`, `PEER_LIST_REQ`, `LEAVE` | Heartbeats report liveness and the current membership view. A peer can request a fresh snapshot. Graceful exits send LEAVE, and silent peers expire. |
| Group and direct chat | `CHAT`, `ACK` | The sender tracks each recipient separately. Exact acknowledgments drive retries. Session and message sequences let recipients deliver messages in order and ignore duplicates. |
| Advertise files and replicas | `FILE_LIST`, `CHUNK_HASH`, `CHUNK_HAVE` and their ACKs | Peers exchange file metadata, expected chunk digests, and the IDs of peers storing each chunk. Missing acknowledgments trigger retries. |
| Place and repair replicas | `REPLICATE_REQ` | Peers coordinate who should store chunks. Placement targets two owners per chunk, and surviving peers can repair missing replicas when a verified copy remains. |
| Fetch chunks | `CHUNK_REQUEST`, `CHUNK_DATA`, `CHUNK_ACK`, `CHUNK_NAK` | A downloader requests data from available owners. Selective ACKs identify missing fragments. A timeout, a negative reply, or a failed hash check can trigger another attempt. |

See the [wire protocol specification](protocol.md) for packet IDs, exact field layouts, payloads, and message sequences.

## Implementation and layout

| File or folder | Responsibility |
| --- | --- |
| [cpp/p2p_file.cpp](cpp/p2p_file.cpp) | Program entry point, UDP I/O, peer discovery, terminal commands, and chat |
| [cpp/protocol_design.cpp](cpp/protocol_design.cpp) | Packet encoding, decoding, header and payload validation, and checksum |
| [cpp/peer_files.cpp](cpp/peer_files.cpp) | File-sharing state, catalog announcements, and packet dispatch |
| [cpp/chunk_transfer.cpp](cpp/chunk_transfer.cpp) | Fragment transfer, scheduling, retries, source failover, and download assembly |
| [cpp/replica_placement.cpp](cpp/replica_placement.cpp) | Replica assignment and repair |
| [cpp/file_catalog.cpp](cpp/file_catalog.cpp) and [cpp/chunk_store.cpp](cpp/chunk_store.cpp) | Track file metadata and ownership, store chunks, and verify hashes |
| [tester/](tester/README.md) | Packet vectors and automated localhost, fault, and LAN checks |

A peer indexes large files into 256 KiB chunks. Downloads can fetch several chunks concurrently from different owners. The receiver checks each chunk against its advertised SHA-256 digest and verifies the assembled file before publishing it to the requested destination.

### Main classes

| Class | Responsibility |
| --- | --- |
| `Winsock`, `UdpSocket` | Manage Windows socket initialization and the UDP socket lifetime. |
| `TerminalInput` | Reads interactive commands and messages. |
| `OutgoingChat`, `IncomingChat` | Track unacknowledged outgoing messages and handle ordering and duplicate suppression on receipt. |
| `FileSharing` | Owns file-sharing state and routes file operations and packet events. |
| `PacketReader` | Reads network-order fields with bounds checks. |
| `StagedFile`, `Sha256` | Manage temporary file writes and Windows hash resources. |

### Libraries and build tools

| Dependency | Use |
| --- | --- |
| Winsock 2 (`ws2_32`) | UDP sockets and IPv4 address handling |
| Windows BCrypt (`bcrypt`) | SHA-256 for chunks and completed files |
| C++17 standard library | Containers, filesystem operations, streams, timing, and threads |

Build with MinGW-w64 and PowerShell. The peer has no third-party library dependencies. The project implements the protocol, checksum, retries, and file placement itself.

[Instructions to Use](cpp/Instructions%20to%20Use.md) · [Test guide](tester/README.md) · [Project report](PROJECT_REPORT.md) · [Debugging evidence](evidence/p2p_debug_outputs.pdf)
