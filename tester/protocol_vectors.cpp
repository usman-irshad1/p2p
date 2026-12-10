#include "../cpp/protocol_design.hpp"

#include <exception>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <string>

using namespace p2p::protocol;

namespace {

struct Vector {
    const char* name;
    PacketType type;
    Payload payload;
};

Bytes packet_for(const Vector& vector) {
    Header header;
    header.type = vector.type;
    if (vector.type != PacketType::join) {
        header.source_id = 0x1234;
        header.destination_id = 0x5678;
    }
    if (vector.type == PacketType::chat) {
        header.seq_no = 0x123;
    }
    if (vector.type == PacketType::ack) {
        header.ack_no = 0x123;
    }
    return make_datagram(header, vector.payload);
}

void expect_rejected(const char* name, Bytes packet, bool refresh_checksum = true) {
    if (refresh_checksum) {
        const auto checksum = compute_checksum(packet);
        packet[checksum_offset] = static_cast<std::uint8_t>(checksum >> 8);
        packet[checksum_offset + 1] = static_cast<std::uint8_t>(checksum);
    }

    try {
        check_datagram(packet);
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(std::string("Accepted malformed packet: ") + name);
}

} // namespace

int main() {
    try {
        using Type = PacketType;
        const Digest file_id{0x12, 0x34, 0x56};
        const Digest hash{0xfe, 0xdc, 0xba};
        const ChunkRef chunk{file_id, 0x10203};
        const PeerRecord peer{0x2345, {192, 168, 1, 2}, 5001};
        const Vector vectors[] = {
            {"JOIN", Type::join, {}},
            {"CHAT", Type::chat, Chat{0x1020304, 7, "hello \xc3\xa9"}},
            {"CHUNK_REQUEST", Type::chunk_request, ChunkRequest{chunk, 1024, 4096}},
            {"LEAVE", Type::leave, {}},
            {"HEARTBEAT", Type::heartbeat, Heartbeat{3, 0xabcdef01}},
            {"ACK", Type::ack, {}},
            {"JOIN_ACK", Type::join_ack, PeerList{peer, {0x3456, {10, 0, 0, 3}, 5002}}},
            {"CHUNK_DATA", Type::chunk_data, ChunkData{chunk, 2, 5, {0x00, 0x80, 0xff}}},
            {"FILE_LIST", Type::file_list, FileList{{file_id, 0x102030405, 262144, "caf\xc3\xa9.bin"}}},
            {"CHUNK_HAVE", Type::chunk_have, chunk},
            {"REPLICATE_REQ", Type::replicate_req, chunk},
            {"NEW_PEER", Type::new_peer, peer},
            {"CHUNK_NAK", Type::chunk_nak, ChunkNak{chunk, ChunkNakReason::busy}},
            {"CHUNK_ACK", Type::chunk_ack, ChunkAck{chunk, 4096, 0x80000001}},
            {"CHUNK_HASH", Type::chunk_hash, ChunkHash{chunk, hash}},
            {"CHUNK_HASH_ACK", Type::chunk_hash_ack, chunk},
            {"FILE_LIST_ACK", Type::file_list_ack, file_id},
            {"CHUNK_HAVE_ACK", Type::chunk_have_ack, chunk},
            {"PEER_LIST_REQ", Type::peer_list_req, {}},
        };

        for (const auto& vector : vectors) {
            const auto packet = packet_for(vector);
            const auto decoded = check_datagram(packet);
            const auto source = vector.type == Type::join ? 0 : 0x1234;
            const auto destination = vector.type == Type::join ? 0 : 0x5678;
            if (decoded.header.type != vector.type ||
                decoded.header.source_id != source || decoded.header.destination_id != destination ||
                decoded.header.payload_length != packet.size() - header_size ||
                make_datagram(decoded.header, decoded.payload) != packet) {
                throw std::runtime_error(std::string("Round trip failed: ") + vector.name);
            }
        }

        const auto chat = packet_for(vectors[1]);
        auto malformed = chat;
        malformed.pop_back();
        expect_rejected("payload length mismatch", malformed);
        expect_rejected("truncated header", Bytes(header_size - 1), false);
        expect_rejected("oversized datagram", Bytes(max_datagram_size + 1));
        malformed = chat;
        malformed.back() ^= 1;
        expect_rejected("bad checksum", malformed, false);
        malformed = chat;
        malformed[4] = 0xff;
        expect_rejected("unknown packet type", malformed);
        malformed = chat;
        malformed[5] = 1;
        expect_rejected("unsupported version", malformed);
        malformed = chat;
        malformed[7] = 1;
        expect_rejected("reserved flags", malformed);
        malformed = chat;
        malformed[11] = 1;
        expect_rejected("reserved group ID", malformed);
        malformed = chat;
        malformed[12] = malformed[13] = 0;
        expect_rejected("missing CHAT sequence", malformed);
        malformed = chat;
        malformed.back() = 0xff;
        expect_rejected("invalid CHAT UTF-8", malformed);
        malformed = packet_for(vectors[0]);
        malformed[1] = 1;
        expect_rejected("invalid JOIN source ID", malformed);
        malformed = packet_for(vectors[6]);
        malformed[header_size + 1] = 3;
        expect_rejected("JOIN_ACK peer count mismatch", malformed);
        malformed = packet_for(vectors[7]);
        malformed[header_size + 43] = 4;
        expect_rejected("fragment past end of chunk", malformed);
        malformed = packet_for(vectors[12]);
        malformed.back() = 0xff;
        expect_rejected("unknown CHUNK_NAK reason", malformed);

        std::cout << "Passed " << std::size(vectors)
                  << " packet round trips and all malformed-packet checks.\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
