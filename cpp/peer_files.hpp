#ifndef P2P_PEER_FILES_HPP
#define P2P_PEER_FILES_HPP

#include "file_catalog.hpp"
#include "peer_timing.hpp"

#include <chrono>
#include <functional>
#include <optional>
#include <tuple>

namespace p2p::peer_files {

using Clock = std::chrono::steady_clock;
using Send = std::function<void(std::uint16_t, protocol::PacketType, const protocol::Payload&)>;
struct ChunkKey {
    protocol::Digest file_id;
    std::uint32_t index;

    bool operator<(const ChunkKey& other) const {
        return std::tie(file_id, index) < std::tie(other.file_id, other.index);
    }

    bool operator==(const ChunkKey& other) const {
        return file_id == other.file_id && index == other.index;
    }

    bool operator!=(const ChunkKey& other) const {
        return !(*this == other);
    }
};

struct PeerChunk {
    ChunkKey chunk;
    std::uint16_t peer_id;

    bool operator<(const PeerChunk& other) const {
        return std::tie(chunk, peer_id) < std::tie(other.chunk, other.peer_id);
    }
};

struct NoticeKey {
    std::uint16_t peer_id;
    protocol::PacketType expected_ack;
    ChunkKey chunk;

    bool operator<(const NoticeKey& other) const {
        return std::tie(peer_id, expected_ack, chunk) <
               std::tie(other.peer_id, other.expected_ack, other.chunk);
    }
};

struct PendingAnnouncement {
    protocol::PacketType type;
    protocol::Payload payload;
    Clock::time_point deadline;
    unsigned retries = 0;
};

struct Upload {
    struct FragmentTiming {
        Clock::time_point first_sent;
        bool retransmitted = false;
    };
    std::uint16_t destination;
    ChunkKey chunk;
    protocol::Bytes data;
    std::uint64_t begin;
    std::uint64_t end;
    std::set<std::uint32_t> acknowledged;
    std::map<std::uint32_t, FragmentTiming> sent;
    std::uint64_t cursor = 0;
    Clock::time_point deadline = Clock::time_point::min();
    Clock::time_point next_burst = Clock::time_point::min();
    unsigned rounds = 0;
    bool sending = false;
    std::size_t acknowledged_count = 0;
    std::size_t requested_fragments = 0;
};

struct Fetch {
    std::uint16_t source = 0;
    std::set<std::uint16_t> tried;
    std::map<std::uint32_t, protocol::Bytes> fragments;
    std::uint32_t contiguous = 0;
    Clock::time_point deadline;
    Clock::time_point resend;
    unsigned passes = 0;
};

struct Download {
    std::filesystem::path destination;
    std::filesystem::path staging;
    std::set<std::uint32_t> completed;
    Clock::time_point deadline;
};

struct ReplicaRequest {
    Clock::time_point deadline;
    unsigned retries = 0;
};

struct CompletedReceive {
    std::uint32_t chunk_size;
    Clock::time_point expires_at;
};

struct FileSharingState {
    file_catalog::Catalog catalog;
    std::filesystem::path storage;
    std::uint16_t self = 0;
    std::set<std::uint16_t> peers;
    std::map<std::uint16_t, peer_timing::Rtt> peer_rtts;
    std::map<NoticeKey, PendingAnnouncement> pending_announcements;
    std::map<ChunkKey, protocol::Digest> hashes_waiting_for_metadata;
    std::map<ChunkKey, std::set<std::uint16_t>> owners_waiting_for_metadata;
    std::optional<Upload> upload;
    std::map<ChunkKey, Fetch> fetches;
    std::map<ChunkKey, std::uint16_t> replication_sources;
    std::map<protocol::Digest, Download> downloads;
    std::map<PeerChunk, CompletedReceive> completed_receives;
    std::map<ChunkKey, std::set<std::uint16_t>> placement;
    std::map<PeerChunk, ReplicaRequest> pending_replica_requests;
    std::map<protocol::Digest, Clock::time_point> repair_after;
    Clock::time_point next_repair{};
    bool rebalance_needed = false;
    bool dropped_fragment = false;
    bool forced_busy = false;
    bool held_upload = false;
    std::uint16_t preferred_source = 0;
    std::optional<std::uint32_t> preferred_chunk;
};

void peer_added(FileSharingState& state, std::uint16_t id, const Send& send);
void peer_removed(FileSharingState& state, std::uint16_t id);
void handle_file_packet(FileSharingState& state, const protocol::Datagram& packet, const Send& send);
void service_file_transfers(FileSharingState& state, const Send& send, Clock::time_point now);
bool handle_file_command(FileSharingState& state, const std::string& line, const Send& send);

} // namespace p2p::peer_files

#endif
