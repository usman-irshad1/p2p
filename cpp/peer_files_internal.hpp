#ifndef P2P_PEER_FILES_INTERNAL_HPP
#define P2P_PEER_FILES_INTERNAL_HPP

#include "peer_files.hpp"

#include "file_catalog.hpp"

#include <array>
#include <optional>
#include <tuple>

namespace p2p::peer_files::detail {

using protocol::ChunkIndex;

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

std::string hex(const protocol::Digest& id);
ChunkKey chunk_key(const protocol::ChunkRef& chunk);
protocol::ChunkRef chunk_reference(const ChunkKey& chunk);
std::filesystem::path command_path(std::string text);
void announce_file(FileSharingState& state, PeerId peer,
                   const file_catalog::FileMetadata& file, const Send& send);
void advertise_have(FileSharingState& state, const ChunkKey& chunk, const Send& send);

namespace transfer {

void handle_packet(FileSharingState& state, const protocol::Datagram& packet, const Send& send,
                   Clock::time_point now);
void expire_completed_receives(FileSharingState& state, Clock::time_point now);
void advance(FileSharingState& state, const Send& send, Clock::time_point now);
void download_command(FileSharingState& state, const std::string& args);

} // namespace transfer

namespace replication {

void index_file(FileSharingState& state, const std::filesystem::path& path, const Send& send);
bool may_store_replica(const FileSharingState& state, const ChunkKey& chunk,
                       const file_catalog::FileMetadata& file);
void receive_replica_request(FileSharingState& state, PeerId sender, const ChunkKey& chunk,
                             const Send& send);
void release_staged_chunk(FileSharingState& state, const ChunkKey& chunk);
void retry_requests(FileSharingState& state, const Send& send, Clock::time_point now);
void maintain_placement(FileSharingState& state, const Send& send, Clock::time_point now);

} // namespace replication

} // namespace p2p::peer_files::detail

#endif
