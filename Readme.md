# P2P UDP group chat and file sharing

A Windows C++17 peer application for discovering peers, exchanging reliable group and direct chat, and sharing files across multiple computers. New peers can join through any active member whose reachable IPv4 address and UDP port they know. The contacted peer provides the membership list, and peers send chat and file data directly to one another. See [Join through any running peer](cpp/Instructions%20to%20Use.md#join-through-any-running-peer) for the command.

- [Instructions to Run](cpp/Instructions%20to%20Use.md) — build the peer and follow the illustrated localhost and LAN walkthroughs.
- [Launch Peer Pressure](cpp/Instructions%20to%20Use.md#build-and-launch-the-gui) — run the Windows desktop app from a fresh clone.
- [Windows GUI and CLI Walkthroughs (PDF)](evidence/Peer%20Pressure%20-%20Windows%20GUI%20and%20CLI%20Walkthroughs.pdf) — follow either illustrated guide from setup through download verification.
- [C++ Project Report](PROJECT_REPORT.md) — read the design, verification results, and measured download and failover timings.

![Peer Pressure GUI showing connected peers and their endpoints](cpp/images/gui/peer-list.png)

[See the illustrated GUI walkthrough](cpp/Instructions%20to%20Use.md#start-or-join-a-gui-network)

## Four-computer manual LAN test

**Passed.** The project team completed the manual LAN test with four separate computers running the C++ peer. The recorded performance measurements and source-crash recovery checks come from the separate localhost suite.

[Repeat the manual LAN test in the GUI](cpp/Instructions%20to%20Use.md#test-the-gui-across-computers) or [follow the four-computer CLI walkthrough](cpp/Instructions%20to%20Use.md#manual-four-computer-lan-walkthrough).

[Final engineering report (PDF)](evidence/Peer%20Pressure%20-%20Final%20Engineering%20Report.pdf)

## Messaging features

- **Network-wide chat** delivers messages to the active peers in the network.
- **Direct messages** send to a single peer selected by ID.
- **Named group messaging** lets a sender create a reusable recipient list, add or remove active peers, and send with `/g NAME MESSAGE`. Group messages use the same per-recipient ordering, acknowledgments, and retries as regular chat. Lists are kept for the current session. [Group commands](cpp/Instructions%20to%20Use.md#send-messages-to-a-named-group)
- **Group messaging changes** were delivered in three commits covering implementation, regression tests, and documentation. [View the three commits](https://github.com/usman-irshad1/p2p/compare/1ce4b64...3eac367)

## Protocol version 2

Each message is an IPv4 UDP datagram of up to 1,024 bytes, including a 20-byte header. The header carries the source and destination IDs, packet type, version, flags, group ID, sequence and acknowledgment numbers, payload length, and a 16-bit Internet checksum. Multibyte fields use network byte order.

| Operation | Packets | How it works |
| --- | --- | --- |
| Join and discover | `JOIN`, `JOIN_ACK`, `NEW_PEER` | A new peer contacts any active member, receives an ID and a membership snapshot, and becomes known to the group. |
| Maintain membership | `HEARTBEAT`, `PEER_LIST_REQ`, `LEAVE` | Heartbeats report liveness and the current membership view. A peer can request a fresh snapshot. Graceful exits send LEAVE, and silent peers expire. |
| Group and direct chat | `CHAT`, `ACK` | The sender tracks each recipient separately. Exact acknowledgments drive retries. Session and message sequences let recipients deliver messages in order and ignore duplicates. |
| Advertise files and replicas | `FILE_LIST`, `CHUNK_HASH`, `CHUNK_HAVE` and their ACKs | Peers exchange file metadata, expected chunk digests, and the IDs of peers storing each chunk. Missing acknowledgments trigger retries. |
| Place and repair replicas | `REPLICATE_REQ` | Peers coordinate who should store chunks. Placement targets two owners per chunk, and surviving peers can repair missing replicas when a verified copy remains. |
| Fetch chunks | `CHUNK_REQUEST`, `CHUNK_DATA`, `CHUNK_ACK`, `CHUNK_NAK` | A downloader requests data from available owners. Selective ACKs identify missing fragments. A timeout, a negative reply, or a failed hash check can trigger another attempt. |

See the [wire protocol specification](protocol.md) for packet IDs, exact field layouts, payloads, and message sequences.

## Packet and recovery flows

### How an incoming packet is handled

The receive loop reads a UDP datagram and sends it through the wire codec before any live handler sees it. The codec checks the header and datagram sizes, the advertised payload length, the checksum, and type-specific fields. The dispatcher then applies peer ID and endpoint checks where required by the packet type.

```mermaid
flowchart TD
    A["Receive a UDP datagram"] --> B["Read the 20-byte header"]
    B --> C{"Valid size, version, length, checksum, and payload?"}
    C -->|No| D["Discard the datagram"]
    C -->|Yes| E{"Packet purpose"}
    E --> F["Membership: join, heartbeat, or leave"]
    E --> G["Chat: deliver in order or process an ACK"]
    E --> H["Catalog: update metadata or ownership"]
    E --> I["Chunks: request, receive, or acknowledge data"]
```

The Internet checksum detects corruption in individual datagrams. SHA-256 verifies reconstructed chunks and files.

### How peers join and keep membership current

The contacted peer assigns the new peer an ID and supplies the current peer list. After joining, the peers exchange heartbeats directly. A peer that detects repeated membership-view mismatches can request a fresh snapshot.

```mermaid
sequenceDiagram
    participant J as Joining peer
    participant B as Contacted peer
    participant P as Existing peer
    J->>B: JOIN
    B-->>J: JOIN_ACK with assigned ID and peer list
    B->>P: NEW_PEER announcement
    J->>P: HEARTBEAT with membership view
    P-->>J: HEARTBEAT with membership view
    opt Repeated view mismatch
        J->>P: PEER_LIST_REQ
        P-->>J: JOIN_ACK with current peer list
    end
```

A graceful exit sends `LEAVE`. When a peer stops sending heartbeats, the remaining peers eventually expire its membership entry and can repair affected replicas.

### How chat recovers when an ACK is lost

Each recipient acknowledges the exact packet sequence. Incoming chat uses the session and message sequence to deliver messages in order and suppress duplicates. The sender retries the packet if its ACK does not arrive by the retry deadline.

```mermaid
sequenceDiagram
    participant S as Sender
    participant R as Recipient
    S->>R: CHAT with session and sequence
    Note over R: Display once when in order
    R--xS: ACK lost
    Note over S: Retry timer expires
    S->>R: Retransmit the same CHAT
    Note over R: Recognize the duplicate
    R-->>S: Repeat the exact ACK
    Note over S: Remove the acknowledged packet
```

Group chat repeats this exchange per recipient. Direct chat uses the same reliable exchange with one recipient.

### How file downloads recover from a failed source

The catalog tells the downloader which peers own a chunk and gives its expected digest. Chunk requests can cover a byte range. Selective ACKs report contiguous progress along with later received fragments so the source can resend gaps.

```mermaid
flowchart TD
    A["Find owners and the expected chunk hash"] --> B["Request data from an available owner"]
    B --> C["Receive fragments and send selective ACKs"]
    C --> D{"Chunk complete?"}
    D -->|No| E{"Still making progress?"}
    E -->|Yes| C
    E -->|No| F["Try another owner and resume at the first gap"]
    F --> B
    D -->|Yes| G{"Chunk SHA-256 matches?"}
    G -->|No| H["Discard the chunk data and try another owner"]
    H --> B
    G -->|Yes| I["Stage the verified chunk"]
    I --> J["After all chunks are ready, verify and save the file"]
```

Different chunks can download concurrently. Chunks with fewer available owners enter the queue first. If retries are exhausted or no owner can supply required data before the download deadline, the peer reports failure.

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
