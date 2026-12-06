#ifndef P2P_PEER_FILES_HPP
#define P2P_PEER_FILES_HPP

#include "file_catalog.hpp"
#include "peer_timing.hpp"

#include <array>
#include <chrono>
#include <functional>
#include <optional>
#include <tuple>

namespace p2p::peer_files {

using Clock = std::chrono::steady_clock;
using protocol::ChunkIndex;
using protocol::PeerId;
using Send = std::function<void(PeerId, protocol::PacketType, const protocol::Payload&)>;
inline constexpr int fragments_per_window = 32;

struct ChunkKey {
    protocol::Digest file_id;
    ChunkIndex index;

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
    PeerId peer_id;

    bool operator<(const PeerChunk& other) const {
        return std::tie(chunk, peer_id) < std::tie(other.chunk, other.peer_id);
    }
};

struct NoticeKey {
    PeerId peer_id;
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
    int retries = 0;
};

struct Upload {
    struct Fragment {
        Clock::time_point first_sent{};
        bool sent = false;
        bool acknowledged = false;
        bool retransmitted = false;
    };
    PeerId destination;
    ChunkKey chunk;
    protocol::Bytes data;
    std::uint64_t window_start;
    std::uint64_t request_end;
    std::array<Fragment, fragments_per_window> window{};
    int next_fragment = 0;
    Clock::time_point deadline = Clock::time_point::min();
    Clock::time_point next_burst = Clock::time_point::min();
    int rounds = 0;
    bool sending = false;
    std::size_t acknowledged_count = 0;
    std::size_t requested_fragments = 0;
};

struct Fetch {
    PeerId source = 0;
    std::set<PeerId> tried;
    std::map<std::uint32_t, protocol::Bytes> fragments;
    std::uint32_t contiguous = 0;
    Clock::time_point deadline;
    Clock::time_point resend;
    int passes = 0;
};

struct Download {
    std::filesystem::path destination;
    std::filesystem::path staging;
    std::set<ChunkIndex> completed;
    Clock::time_point deadline;
};

struct ReplicaRequest {
    Clock::time_point deadline;
    int retries = 0;
};

struct CompletedReceive {
    std::uint32_t chunk_size;
    Clock::time_point expires_at;
};

struct FileSharingState {
    file_catalog::Catalog catalog;
    std::filesystem::path storage;
    PeerId self = 0;
    std::set<PeerId> peers;
    std::map<PeerId, peer_timing::Rtt> peer_rtts;
    std::map<NoticeKey, PendingAnnouncement> pending_announcements;
    std::map<ChunkKey, protocol::Digest> hashes_waiting_for_metadata;
    std::map<ChunkKey, std::set<PeerId>> owners_waiting_for_metadata;
    std::optional<Upload> upload;
    std::map<ChunkKey, Fetch> fetches;
    std::map<ChunkKey, PeerId> replication_sources;
    std::map<protocol::Digest, Download> downloads;
    std::map<PeerChunk, CompletedReceive> completed_receives;
    std::map<ChunkKey, std::set<PeerId>> placement;
    std::map<PeerChunk, ReplicaRequest> pending_replica_requests;
    std::map<protocol::Digest, Clock::time_point> repair_after;
    Clock::time_point next_repair{};
    bool rebalance_needed = false;
    bool dropped_fragment = false;
    bool forced_busy = false;
    bool held_upload = false;
    PeerId preferred_source = 0;
    std::optional<ChunkIndex> preferred_chunk;
};

void peer_added(FileSharingState& state, PeerId id, const Send& send);
void peer_removed(FileSharingState& state, PeerId id);
void handle_file_packet(FileSharingState& state, const protocol::Datagram& packet, const Send& send);
void service_file_transfers(FileSharingState& state, const Send& send, Clock::time_point now);
bool handle_file_command(FileSharingState& state, const std::string& line, const Send& send);

} // namespace p2p::peer_files

#endif
