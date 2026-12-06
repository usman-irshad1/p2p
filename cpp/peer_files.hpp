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
using ChunkKey = std::pair<protocol::Digest, std::uint32_t>;
using NoticeKey = std::tuple<std::uint16_t, protocol::PacketType, ChunkKey>;

struct Notice {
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
    std::uint16_t target;
    Clock::time_point deadline;
    unsigned retries = 0;
};

struct State {
    file_catalog::Catalog catalog;
    std::filesystem::path storage;
    std::uint16_t self = 0;
    std::set<std::uint16_t> peers;
    std::map<std::uint16_t, peer_timing::Rtt> peer_rtts;
    std::map<NoticeKey, Notice> notices;
    std::map<ChunkKey, protocol::Digest> early_hashes;
    std::map<ChunkKey, std::set<std::uint16_t>> early_owners;
    std::optional<Upload> upload;
    std::map<ChunkKey, Fetch> fetches;
    std::map<ChunkKey, std::uint16_t> replication_sources;
    std::map<protocol::Digest, Download> downloads;
    std::map<std::pair<ChunkKey, std::uint16_t>, std::pair<std::uint32_t, Clock::time_point>> received;
    std::map<ChunkKey, std::set<std::uint16_t>> placement;
    std::map<std::pair<ChunkKey, std::uint16_t>, ReplicaRequest> replicas;
    std::map<protocol::Digest, Clock::time_point> repair_after;
    Clock::time_point next_repair{};
    bool rebalance_needed = false;
    bool dropped_fragment = false;
    bool forced_busy = false;
    bool held_upload = false;
    std::uint16_t preferred_source = 0;
    std::optional<std::uint32_t> preferred_chunk;
};

void peer_added(State& state, std::uint16_t id, const Send& send);
void peer_removed(State& state, std::uint16_t id);
void handle(State& state, const protocol::Datagram& packet, const Send& send);
void tick(State& state, const Send& send, Clock::time_point now);
bool command(State& state, const std::string& line, const Send& send);

} // namespace p2p::peer_files

#endif
