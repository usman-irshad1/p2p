#include "protocol_design.hpp"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <stdexcept>
#include <utility>

namespace p2p::protocol {

using namespace std;

namespace {

constexpr size_t max_payload_size = max_datagram_size - header_size;
constexpr size_t peer_record_size = 8; // ID, IPv4 address, port.
constexpr size_t file_record_prefix_size = 46; // Digest, file size, chunk size, name length.

void require(bool valid, const char* message) {
    if (!valid) {
        throw invalid_argument(message);
    }
}

void write_number(Bytes& out, uint64_t value, size_t width) {
    while (width != 0) {
        --width;
        out.push_back(static_cast<uint8_t>(value >> (8 * width)));
    }
}

// A cursor keeps all reads bounds-checked, including variable-length fields.
class PacketReader {
public:
    explicit PacketReader(const Bytes& bytes) : bytes(bytes) {}

    size_t remaining() const { return bytes.size() - position; }

    template<class Number>
    Number number() {
        require(remaining() >= sizeof(Number), "Truncated integer");
        uint64_t value = 0;
        for (size_t i = 0; i < sizeof(Number); ++i) {
            value = (value << 8) | bytes[position++];
        }
        return static_cast<Number>(value);
    }

    template<size_t Size>
    std::array<uint8_t, Size> array() {
        require(remaining() >= Size, "Truncated binary field");
        std::array<uint8_t, Size> field{};
        std::copy_n(bytes.begin() + position, Size, field.begin());
        position += Size;
        return field;
    }

    Bytes take(size_t length) {
        require(remaining() >= length, "Truncated payload field");
        const auto begin = bytes.begin() + position;
        position += length;
        return Bytes(begin, begin + length);
    }

private:
    const Bytes& bytes;
    size_t position = 0;
};

template<class T>
const T& payload_as(const Payload& payload) {
    const auto* value = std::get_if<T>(&payload);
    require(value != nullptr, "Payload does not match packet type");
    return *value;
}

bool valid_utf8(string_view text) {
    size_t i = 0;
    while (i < text.size()) {
        const auto lead = static_cast<uint8_t>(text[i++]);
        if (lead < 0x80) {
            continue;
        }
        if (lead < 0xc2 || lead > 0xf4) {
            return false;
        }
        unsigned length = 2;
        if (lead >= 0xf0) {
            length = 4;
        } else if (lead >= 0xe0) {
            length = 3;
        }
        if (text.size() - i < length - 1) {
            return false;
        }
        uint32_t codepoint = lead & (0x7f >> length);
        for (unsigned j = 1; j < length; ++j) {
            const auto next = static_cast<uint8_t>(text[i++]);
            if ((next & 0xc0) != 0x80) {
                return false;
            }
            codepoint = (codepoint << 6) | (next & 0x3f);
        }
        // Reject overlong encodings, surrogate code points, and values above Unicode's limit.
        constexpr uint32_t minimum[] = {0, 0, 0x80, 0x800, 0x10000};
        if (codepoint < minimum[length] || codepoint > 0x10ffff ||
            (codepoint >= 0xd800 && codepoint <= 0xdfff)) {
            return false;
        }
    }
    return true;
}

string read_text(PacketReader& in, size_t size) {
    const auto bytes = in.take(size);
    string text(bytes.size(), '\0');
    if (!bytes.empty()) {
        std::memcpy(text.data(), bytes.data(), bytes.size());
    }
    require(valid_utf8(text), "Invalid UTF-8");
    return text;
}

void write_peer(Bytes& out, const PeerRecord& peer) {
    write_number(out, peer.peer_id, 2);
    out.insert(out.end(), peer.ip.begin(), peer.ip.end());
    write_number(out, peer.port, 2);
}

PeerRecord read_peer(PacketReader& in) {
    return {in.number<uint16_t>(), in.array<4>(), in.number<uint16_t>()};
}

void write_chunk(Bytes& out, const ChunkRef& chunk) {
    out.insert(out.end(), chunk.file_id.begin(), chunk.file_id.end());
    write_number(out, chunk.chunk_index, 4);
}

ChunkRef read_chunk(PacketReader& in) {
    return {in.array<32>(), in.number<uint32_t>()};
}

bool valid_fragment(const ChunkData& data) {
    return data.fragment_offset <= data.total_chunk_size &&
           data.fragment_data.size() <= data.total_chunk_size - data.fragment_offset;
}

bool valid_reason(ChunkNakReason reason) {
    return reason == ChunkNakReason::not_stored || reason == ChunkNakReason::busy ||
           reason == ChunkNakReason::hash_mismatch;
}

void validate_header(const Header& header) {
    require(header.version == protocol_version, "Unsupported protocol version");
    require(header.flags == 0 && header.group_id == 0, "Reserved header fields must be zero");

    switch (header.type) {
    case PacketType::chat:
        require(header.seq_no != 0 && header.ack_no == 0, "Invalid CHAT sequence fields");
        return;
    case PacketType::ack:
        require(header.seq_no == 0 && header.ack_no != 0, "Invalid ACK sequence fields");
        break;
    default:
        require(header.seq_no == 0 && header.ack_no == 0, "Unexpected sequence fields");
        break;
    }

    switch (header.type) {
    case PacketType::join:
        require(header.source_id == 0 && header.destination_id == 0, "Invalid JOIN peer IDs");
        break;
    case PacketType::join_ack:
    case PacketType::leave:
    case PacketType::heartbeat:
    case PacketType::new_peer:
    case PacketType::peer_list_req:
        require(header.source_id != 0 && header.destination_id != 0 &&
                header.destination_id != 65535, "Invalid membership peer IDs");
        break;
    default:
        break;
    }
}

uint16_t sum_words(const Bytes& bytes, bool zero_checksum) {
    uint32_t sum = 0;
    for (size_t i = 0; i < bytes.size(); i += 2) {
        if (zero_checksum && i == checksum_offset) {
            continue;
        }
        sum += static_cast<uint32_t>(bytes[i]) << 8;
        if (i + 1 < bytes.size()) {
            sum += bytes[i + 1];
        }
        sum = (sum & 0xffff) + (sum >> 16);
    }
    return static_cast<uint16_t>(~sum);
}

Payload read_payload(PacketType type, PacketReader& in) {
    switch (type) {
    case PacketType::join:
    case PacketType::leave:
    case PacketType::ack:
    case PacketType::peer_list_req:
        return monostate{};
    case PacketType::chat: {
        const auto session = in.number<uint32_t>();
        const auto sequence = in.number<uint32_t>();
        require(session != 0 && sequence != 0, "CHAT session and sequence must be nonzero");
        return Chat{session, sequence, read_text(in, in.remaining())};
    }
    case PacketType::chunk_request:
        return ChunkRequest{read_chunk(in), in.number<uint32_t>(), in.number<uint32_t>()};
    case PacketType::heartbeat:
        return Heartbeat{in.number<uint16_t>(), in.number<uint32_t>()};
    case PacketType::join_ack: {
        const auto count = in.number<uint16_t>();
        require(in.remaining() == peer_record_size * count, "JOIN_ACK length disagrees with peer count");
        PeerList peers;
        peers.reserve(count);
        for (unsigned i = 0; i < count; ++i) {
            peers.push_back(read_peer(in));
        }
        return peers;
    }
    case PacketType::chunk_data: {
        ChunkData data{read_chunk(in), in.number<uint32_t>(),
                       in.number<uint32_t>(), {}};
        data.fragment_data = in.take(in.remaining());
        require(valid_fragment(data), "Fragment extends beyond the chunk");
        return data;
    }
    case PacketType::file_list: {
        const auto count = in.number<uint16_t>();
        require(count <= in.remaining() / file_record_prefix_size, "FILE_LIST has incomplete records");
        FileList files;
        files.reserve(count);
        for (unsigned i = 0; i < count; ++i) {
            FileRecord file{in.array<32>(), in.number<uint64_t>(),
                            in.number<uint32_t>(), {}};
            const auto length = in.number<uint16_t>();
            file.filename = read_text(in, length);
            files.push_back(std::move(file));
        }
        return files;
    }
    case PacketType::chunk_have:
    case PacketType::replicate_req:
    case PacketType::chunk_hash_ack:
    case PacketType::chunk_have_ack:
        return read_chunk(in);
    case PacketType::new_peer:
        return read_peer(in);
    case PacketType::chunk_nak: {
        const auto chunk = read_chunk(in);
        const auto reason = static_cast<ChunkNakReason>(in.number<uint8_t>());
        require(valid_reason(reason), "Unknown CHUNK_NAK reason");
        return ChunkNak{chunk, reason};
    }
    case PacketType::chunk_ack:
        return ChunkAck{read_chunk(in), in.number<uint32_t>(), in.number<uint32_t>()};
    case PacketType::chunk_hash:
        return ChunkHash{read_chunk(in), in.array<32>()};
    case PacketType::file_list_ack:
        return in.array<32>();
    }
    throw invalid_argument("Unknown packet type");
}

} // namespace

PacketType get_packet_type(string_view name) {
    constexpr string_view names[] = {
        "JOIN", "CHAT", "CHUNK_REQUEST", "LEAVE", "HEARTBEAT", "ACK", "JOIN_ACK",
        "CHUNK_DATA", "FILE_LIST", "CHUNK_HAVE", "REPLICATE_REQ", "NEW_PEER",
        "CHUNK_NAK", "CHUNK_ACK", "CHUNK_HASH", "CHUNK_HASH_ACK", "FILE_LIST_ACK",
        "CHUNK_HAVE_ACK", "PEER_LIST_REQ"
    };
    const auto found = std::find_if(std::begin(names), std::end(names), [name](auto known) {
        return std::equal(name.begin(), name.end(), known.begin(), known.end(),
                          [](char input, char upper) {
                              return input == upper ||
                                     (input >= 'a' && input <= 'z' && input - 'a' + 'A' == upper);
                          });
    });
    require(found != std::end(names), "Unknown packet type");
    return static_cast<PacketType>(found - std::begin(names));
}

uint16_t checksum(const Bytes& bytes) {
    return sum_words(bytes, false);
}

uint16_t compute_checksum(const Bytes& datagram) {
    require(datagram.size() >= header_size, "Datagram is shorter than the header");
    return sum_words(datagram, true);
}

Bytes encode_payload(PacketType type, const Payload& payload) {
    Bytes out;
    switch (type) {
    case PacketType::join:
    case PacketType::leave:
    case PacketType::ack:
    case PacketType::peer_list_req:
        payload_as<monostate>(payload);
        break;
    case PacketType::chat: {
        const auto& chat = payload_as<Chat>(payload);
        require(chat.session_id != 0 && chat.chat_sequence != 0,
                "CHAT session and sequence must be nonzero");
        require(chat.text.size() <= max_chat_text_bytes, "CHAT text exceeds its byte limit");
        require(valid_utf8(chat.text), "Invalid CHAT UTF-8");
        write_number(out, chat.session_id, 4);
        write_number(out, chat.chat_sequence, 4);
        out.insert(out.end(), chat.text.begin(), chat.text.end());
        break;
    }
    case PacketType::chunk_request: {
        const auto& request = payload_as<ChunkRequest>(payload);
        require(request.length != 0, "CHUNK_REQUEST length must be positive");
        write_chunk(out, request.chunk);
        write_number(out, request.start_offset, 4);
        write_number(out, request.length, 4);
        break;
    }
    case PacketType::heartbeat: {
        const auto& heartbeat = payload_as<Heartbeat>(payload);
        write_number(out, heartbeat.peer_count, 2);
        write_number(out, heartbeat.view_hash, 4);
        break;
    }
    case PacketType::join_ack: {
        const auto& peers = payload_as<PeerList>(payload);
        require(peers.size() <= (max_payload_size - 2) / peer_record_size, "Too many JOIN_ACK peers");
        write_number(out, peers.size(), 2);
        for (const auto& peer : peers) {
            write_peer(out, peer);
        }
        break;
    }
    case PacketType::chunk_data: {
        const auto& data = payload_as<ChunkData>(payload);
        require(valid_fragment(data), "Fragment extends beyond the chunk");
        require(data.fragment_data.size() <= max_payload_size - 44, "CHUNK_DATA is too large");
        write_chunk(out, data.chunk);
        write_number(out, data.fragment_offset, 4);
        write_number(out, data.total_chunk_size, 4);
        out.insert(out.end(), data.fragment_data.begin(), data.fragment_data.end());
        break;
    }
    case PacketType::file_list: {
        const auto& files = payload_as<FileList>(payload);

        require(files.size() <= (max_payload_size - 2) / file_record_prefix_size, "Too many FILE_LIST records");
        write_number(out, files.size(), 2);
        for (const auto& file : files) {
            require(file.chunk_size != 0, "FILE_LIST chunk size must be positive");
            const auto available = max_payload_size - out.size();
            require(available >= file_record_prefix_size && file.filename.size() <= available - file_record_prefix_size,
                    "FILE_LIST exceeds the datagram limit");
            require(valid_utf8(file.filename), "Invalid filename UTF-8");
            out.insert(out.end(), file.file_id.begin(), file.file_id.end());
            write_number(out, file.file_size, 8);
            write_number(out, file.chunk_size, 4);
            write_number(out, file.filename.size(), 2);
            out.insert(out.end(), file.filename.begin(), file.filename.end());
        }
        break;
    }
    case PacketType::chunk_have:
    case PacketType::replicate_req:
    case PacketType::chunk_hash_ack:
    case PacketType::chunk_have_ack:
        write_chunk(out, payload_as<ChunkRef>(payload));
        break;
    case PacketType::new_peer:
        write_peer(out, payload_as<PeerRecord>(payload));
        break;
    case PacketType::chunk_nak: {
        const auto& nak = payload_as<ChunkNak>(payload);
        require(valid_reason(nak.reason), "Unknown CHUNK_NAK reason");
        write_chunk(out, nak.chunk);
        out.push_back(static_cast<uint8_t>(nak.reason));
        break;
    }
    case PacketType::chunk_ack: {
        const auto& ack = payload_as<ChunkAck>(payload);
        write_chunk(out, ack.chunk);
        write_number(out, ack.cumulative_offset, 4);
        write_number(out, ack.bitmap, 4);
        break;
    }
    case PacketType::chunk_hash: {
        const auto& hash = payload_as<ChunkHash>(payload);
        write_chunk(out, hash.chunk);
        out.insert(out.end(), hash.hash.begin(), hash.hash.end());
        break;
    }
    case PacketType::file_list_ack: {
        const auto& file_id = payload_as<Digest>(payload);
        out.insert(out.end(), file_id.begin(), file_id.end());
        break;
    }
    default:
        throw invalid_argument("Unknown packet type");
    }
    return out;
}

Payload decode_payload(PacketType type, const Bytes& payload) {
    require(payload.size() <= max_payload_size, "Payload exceeds the datagram limit");
    PacketReader reader{payload};
    auto decoded = read_payload(type, reader);
    require(reader.remaining() == 0, "Unexpected trailing payload bytes");
    return decoded;
}

Bytes make_datagram(Header header, const Payload& payload) {
    validate_header(header);
    const auto encoded = encode_payload(header.type, payload);
    Bytes out;
    out.reserve(header_size + encoded.size());
    write_number(out, header.source_id, 2);
    write_number(out, header.destination_id, 2);
    out.push_back(static_cast<uint8_t>(header.type));
    out.push_back(header.version);
    write_number(out, header.flags, 2);
    write_number(out, header.group_id, 4);
    write_number(out, header.seq_no, 2);
    write_number(out, header.ack_no, 2);
    write_number(out, encoded.size(), 2);
    write_number(out, 0, 2);
    out.insert(out.end(), encoded.begin(), encoded.end());
    const auto value = compute_checksum(out);
    out[checksum_offset] = static_cast<uint8_t>(value >> 8);
    out[checksum_offset + 1] = static_cast<uint8_t>(value);
    return out;
}

Datagram check_datagram(const Bytes& datagram) {
    require(datagram.size() >= header_size, "Datagram is shorter than the header");
    require(datagram.size() <= max_datagram_size, "Datagram exceeds 1,024 bytes");
    PacketReader in{datagram};
    Header header{
        in.number<uint16_t>(), in.number<uint16_t>(),
        static_cast<PacketType>(in.number<uint8_t>()), in.number<uint8_t>(),
        in.number<uint16_t>(), in.number<uint32_t>(), in.number<uint16_t>(),
        in.number<uint16_t>(), in.number<uint16_t>(), in.number<uint16_t>()
    };
    validate_header(header);
    require(in.remaining() == header.payload_length, "Payload length disagrees with header");
    require(compute_checksum(datagram) == header.checksum, "Checksum mismatch");
    auto payload = read_payload(header.type, in);
    require(in.remaining() == 0, "Unexpected trailing payload bytes");
    return {header, std::move(payload)};
}

Bytes make_ack_datagram(uint16_t receiver_id, uint16_t sender_id,
                        uint16_t acknowledged_seq_no) {
    Header header{receiver_id, sender_id, PacketType::ack};
    header.ack_no = acknowledged_seq_no;
    return make_datagram(header);
}

Bytes make_ack_for_chat(const Bytes& chat_datagram, uint16_t receiver_id) {
    const auto header = check_datagram(chat_datagram).header;
    require(header.type == PacketType::chat, "Can only ACK a CHAT packet");
    require(header.destination_id == receiver_id, "CHAT is addressed to a different peer");
    return make_ack_datagram(receiver_id, header.source_id, header.seq_no);
}

Bytes reassemble_chunk(vector<ChunkData> fragments) {
    require(!fragments.empty(), "No chunk fragments");
    std::stable_sort(fragments.begin(), fragments.end(), [](const auto& left, const auto& right) {
        return left.fragment_offset < right.fragment_offset;
    });
    const auto total_size = fragments.front().total_chunk_size;
    Bytes chunk;
    for (const auto& part : fragments) {
        require(part.total_chunk_size == total_size, "Inconsistent total chunk size");
        require(part.fragment_offset == chunk.size(), "Fragment is missing or overlaps");
        require(valid_fragment(part), "Fragment extends beyond the chunk");
        chunk.insert(chunk.end(), part.fragment_data.begin(), part.fragment_data.end());
    }
    require(chunk.size() == total_size, "Chunk is incomplete");
    return chunk;
}

} // namespace p2p::protocol
