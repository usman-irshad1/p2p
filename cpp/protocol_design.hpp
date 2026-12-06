#ifndef P2P_PROTOCOL_DESIGN_HPP
#define P2P_PROTOCOL_DESIGN_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace p2p::protocol {

inline constexpr std::uint8_t protocol_version = 2;
inline constexpr std::size_t header_size = 20;
inline constexpr std::size_t checksum_offset = 18;
inline constexpr std::size_t max_datagram_size = 1024;
inline constexpr std::size_t max_chat_text_bytes = max_datagram_size - header_size - 8;

using Bytes = std::vector<std::uint8_t>;
using PeerId = std::uint16_t;
using ChunkIndex = std::uint32_t;
using Digest = std::array<std::uint8_t, 32>;
using Ipv4Address = std::array<std::uint8_t, 4>;

enum class PacketType : std::uint8_t {
    join = 0, chat = 1, chunk_request = 2, leave = 3, heartbeat = 4,
    ack = 5, join_ack = 6, chunk_data = 7, file_list = 8, chunk_have = 9,
    replicate_req = 10, new_peer = 11, chunk_nak = 12, chunk_ack = 13,
    chunk_hash = 14, chunk_hash_ack = 15, file_list_ack = 16,
    chunk_have_ack = 17, peer_list_req = 18
};

enum class ChunkNakReason : std::uint8_t {
    not_stored = 1, busy = 2, hash_mismatch = 3
};

struct Header {
    PeerId source_id = 0;
    PeerId destination_id = 0;
    PacketType type = PacketType::join;
    std::uint8_t version = protocol_version;
    std::uint16_t flags = 0;
    std::uint32_t group_id = 0;
    std::uint16_t seq_no = 0;
    std::uint16_t ack_no = 0;
    std::uint16_t payload_length = 0;
    std::uint16_t checksum = 0;
};

struct Chat {
    std::uint32_t session_id;
    std::uint32_t chat_sequence;
    std::string text;
};

struct PeerRecord {
    PeerId peer_id;
    Ipv4Address ip;
    std::uint16_t port;
};

struct Heartbeat {
    std::uint16_t peer_count;
    std::uint32_t view_hash;
};

struct ChunkRef {
    Digest file_id;
    ChunkIndex chunk_index;
};

struct ChunkRequest {
    ChunkRef chunk;
    std::uint32_t start_offset;
    std::uint32_t length;
};

struct ChunkData {
    ChunkRef chunk;
    std::uint32_t fragment_offset;
    std::uint32_t total_chunk_size;
    Bytes fragment_data;
};

struct FileRecord {
    Digest file_id;
    std::uint64_t file_size;
    std::uint32_t chunk_size;
    std::string filename;
};

struct ChunkNak {
    ChunkRef chunk;
    ChunkNakReason reason;
};

struct ChunkAck {
    ChunkRef chunk;
    std::uint32_t cumulative_offset;
    std::uint32_t bitmap;
};

struct ChunkHash {
    ChunkRef chunk;
    Digest hash;
};

using PeerList = std::vector<PeerRecord>;
using FileList = std::vector<FileRecord>;
// std::monostate represents the four empty payloads. ACK's sequence is in Header.
// ChunkRef is shared by CHUNK_HAVE, REPLICATE_REQ, CHUNK_HASH_ACK and CHUNK_HAVE_ACK.
using Payload = std::variant<std::monostate, Chat, ChunkRequest, Heartbeat,
                             PeerList, ChunkData, FileList, ChunkRef, PeerRecord,
                             ChunkNak, ChunkAck, ChunkHash, Digest>;

struct Datagram {
    Header header;
    Payload payload;
};

PacketType get_packet_type(std::string_view name);
std::uint16_t checksum(const Bytes& bytes);
std::uint16_t compute_checksum(const Bytes& datagram);

// Codecs throw std::invalid_argument for invalid input. Text strings use UTF-8 bytes.
Bytes encode_payload(PacketType type, const Payload& payload);
Payload decode_payload(PacketType type, const Bytes& payload);
// The encoder derives payload_length and checksum from the encoded bytes.
Bytes make_datagram(Header header, const Payload& payload = {});
Datagram check_datagram(const Bytes& datagram);

Bytes make_ack_datagram(std::uint16_t receiver_id, std::uint16_t sender_id,
                        std::uint16_t acknowledged_seq_no);
Bytes make_ack_for_chat(const Bytes& chat_datagram, std::uint16_t receiver_id);
Bytes reassemble_chunk(std::vector<ChunkData> fragments);

} // namespace p2p::protocol

#endif
