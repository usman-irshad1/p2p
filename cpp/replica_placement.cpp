#include "peer_files_internal.hpp"
#include "chunk_store.hpp"

#include <algorithm>
#include <iostream>
#include <stdexcept>

namespace p2p::peer_files::detail::replication {

using namespace std;
using namespace std::chrono_literals;
namespace wire = protocol;
namespace catalog = file_catalog;
namespace store = chunk_store;
namespace fs = std::filesystem;
using wire::PacketType;

namespace {

constexpr uint32_t chunk_size = 256 * 1024;

using Placement = vector<set<PeerId>>;

Placement plan_owners(const wire::Digest& id, uint64_t count,
                      const set<PeerId>& participants) {
    if (participants.size() < 3 || count < 2) {
        return {};
    }
    // Hash the same file ID, chunk index, and peer ID as the Python peer.
    using Ranking = vector<std::pair<wire::Digest, PeerId>>;
    vector<Ranking> rankings;
    Placement placement;
    map<PeerId, uint64_t> held;
    for (uint64_t index = 0; index < count; ++index) {
        wire::Bytes bytes(id.begin(), id.end());
        for (unsigned shift : {24u, 16u, 8u, 0u}) {
            bytes.push_back(static_cast<uint8_t>(index >> shift));
        }
        bytes.resize(38);
        Ranking ranks;
        for (const auto peer : participants) {
            bytes[36] = static_cast<uint8_t>(peer >> 8);
            bytes[37] = static_cast<uint8_t>(peer);
            ranks.emplace_back(store::hash_bytes(bytes), peer);
        }
        std::sort(ranks.begin(), ranks.end(), [](const auto& a, const auto& b) {
            return a.first == b.first ? a.second < b.second : a.first > b.first;
        });
        placement.push_back({ranks[0].second, ranks[1].second});
        ++held[ranks[0].second];
        ++held[ranks[1].second];
        rankings.push_back(std::move(ranks));
    }
    // Move a peer's weakest assignment if it would otherwise hold the full file.
    for (const auto owner : participants) {
        if (held[owner] != count) {
            continue;
        }
        vector<std::pair<wire::Digest, size_t>> ranked_chunks;
        for (size_t i = 0; i < rankings.size(); ++i) {
            const auto& ranks = rankings[i];
            const auto rank = std::find_if(ranks.begin(), ranks.end(),
                [owner](const auto& entry) { return entry.second == owner; });
            ranked_chunks.emplace_back(rank->first, i);
        }
        std::sort(ranked_chunks.begin(), ranked_chunks.end());
        bool moved = false;
        for (const auto& entry : ranked_chunks) {
            const auto index = entry.second;
            auto& owners = placement[index];
            for (const auto& rank : rankings[index]) {
                const auto replacement = rank.second;
                if (!owners.count(replacement) && held[replacement] + 1 < count) {
                    owners.erase(owner);
                    owners.insert(replacement);
                    --held[owner];
                    ++held[replacement];
                    moved = true;
                    break;
                }
            }
            if (moved) {
                break;
            }
        }
        if (!moved) {
            return {};
        }
    }
    return placement;
}

void request_replica(FileSharingState& state, const ChunkKey& chunk, PeerId target,
                     const Send& send, Clock::time_point now) {
    if (state.pending_replica_requests.try_emplace(PeerChunk{chunk, target},
                                                   ReplicaRequest{now + 2s}).second) {
        send(target, PacketType::replicate_req, chunk_reference(chunk));
    }
}

map<PeerId, uint64_t> owner_counts(const catalog::FileMetadata& file) {
    map<PeerId, uint64_t> counts;
    for (const auto& [index, owners] : file.chunk_owners) {
        for (const auto owner : owners) {
            ++counts[owner];
        }
    }
    return counts;
}

void repair_under_replicated_chunks(FileSharingState& state, const Send& send, Clock::time_point now) {
    if (state.peers.size() < 2 || now < state.next_repair) {
        return;
    }
    state.next_repair = now + 6s;
    for (auto& [id, file] : state.catalog.files) {
        const auto grace = state.repair_after.find(id);
        if (grace != state.repair_after.end() && now < grace->second) {
            continue;
        }
        auto held = owner_counts(file);
        for (const auto& entry : state.pending_replica_requests) {
            if (entry.first.chunk.file_id == id) {
                ++held[entry.first.peer_id];
            }
        }
        for (const auto& [index, hash] : file.chunk_hashes) {
            const ChunkKey chunk{id, index};
            const auto owners = catalog::get_chunk_owners(state.catalog, id, index);
            if (owners.size() >= 2 || (!owners.empty() && owners.front() != state.self) ||
                !store::has_chunk(state.storage, id, index)) {
                continue;
            }
            const auto pending = state.pending_replica_requests.lower_bound({chunk, 0});
            if (pending != state.pending_replica_requests.end() && pending->first.chunk == chunk) {
                continue;
            }
            optional<std::pair<uint64_t, PeerId>> target;
            for (const auto peer : state.peers) {
                const auto chunks_held = held[peer];
                const bool would_hold_entire_file = chunks_held + 1 >= file.chunk_count;
                if (would_hold_entire_file || std::binary_search(owners.begin(), owners.end(), peer)) {
                    continue;
                }
                // Prefer the peer with fewer chunks, then the lower peer ID.
                const auto rank = std::make_pair(chunks_held, peer);
                if (!target || rank < *target) {
                    target = rank;
                }
            }
            if (target) {
                request_replica(state, chunk, target->second, send, now);
                ++held[target->second];
                cout << "Requested replacement replica for chunk " << index
                          << " from peer " << target->second << '\n';
            }
        }
    }
}

void rebalance_local_replicas(FileSharingState& state) {
    auto participants = state.peers;
    participants.insert(state.self);
    if (participants.size() < 3) {
        return;
    }
    for (const auto& [id, file] : state.catalog.files) {
        // The indexer already issued its initial placement requests.
        const auto planned = state.placement.lower_bound({id, 0});
        if (planned != state.placement.end() && planned->first.file_id == id) {
            continue;
        }
        if (file.chunk_hashes.size() != file.chunk_count) {
            continue;
        }
        const auto placement = plan_owners(id, file.chunk_count, participants);
        for (const auto& [index, hash] : file.chunk_hashes) {
            const ChunkKey chunk{id, index};
            if (placement.empty() || !placement[index].count(state.self) ||
                state.replication_sources.count(chunk) || !may_store_replica(state, chunk, file)) {
                continue;
            }
            const auto owners = catalog::get_chunk_owners(state.catalog, id, index);
            if (std::binary_search(owners.begin(), owners.end(), state.self) || owners.empty()) {
                continue;
            }
            for (const auto owner : owners) {
                if (state.peers.count(owner)) {
                    state.replication_sources.emplace(chunk, owner);
                    break;
                }
            }
        }
    }
}

} // namespace

bool may_store_replica(const FileSharingState& state, const ChunkKey& chunk, const catalog::FileMetadata& file) {
    uint64_t held = 0;
    for (const auto& [index, owners] : file.chunk_owners) {
        if (index != chunk.index && owners.count(state.self)) {
            ++held;
        }
    }
    for (const auto& entry : state.replication_sources) {
        if (entry.first.file_id == chunk.file_id && entry.first != chunk) {
            ++held;
        }
    }
    return held + 1 < file.chunk_count;
}

void index_file(FileSharingState& state, const fs::path& path, const Send& send) {
    if (state.self == 0) {
        throw invalid_argument("Wait for membership before indexing a file");
    }
    const auto id = store::get_file_id(path);
    const wire::FileRecord record{id, fs::file_size(path), chunk_size, path.filename().u8string()};
    wire::encode_payload(PacketType::file_list, wire::FileList{record});
    catalog::add_file(state.catalog, record);
    const auto indices = store::split_and_store_file(path, state.storage, id, chunk_size);
    auto participants = state.peers;
    participants.insert(state.self);
    const auto placement = plan_owners(id, indices.size(), participants);
    const auto now = Clock::now();
    state.repair_after[id] = now + 25s;
    for (const auto index : indices) {
        catalog::set_chunk_hash(state.catalog, id, index,
                                store::get_file_id(store::get_chunk_path(state.storage, id, index)));
        if (placement.empty() || placement[index].count(state.self)) {
            catalog::add_chunk_owner(state.catalog, id, index, state.self);
        }
        if (!placement.empty()) {
            state.placement[{id, index}] = placement[index];
        }
    }
    for (const auto peer : state.peers) {
        announce_file(state, peer, state.catalog.files.at(id), send);
    }
    for (size_t index = 0; index < placement.size(); ++index) {
        for (const auto peer : placement[index]) {
            if (peer != state.self) {
                request_replica(state, {id, static_cast<uint32_t>(index)}, peer, send, now);
            }
        }
    }
    cout << "Stored " << indices.size() << " chunks for " << record.filename
              << " (file ID " << hex(id) << ").\n";
}

void receive_replica_request(FileSharingState& state, PeerId sender, const ChunkKey& chunk,
                             const Send& send) {
    const auto file = state.catalog.files.find(chunk.file_id);
    if (file != state.catalog.files.end() && chunk.index >= file->second.chunk_count) {
        return;
    }
    if (store::has_chunk(state.storage, chunk.file_id, chunk.index) &&
        file != state.catalog.files.end() && file->second.chunk_hashes.count(chunk.index) &&
        store::get_file_id(store::get_chunk_path(state.storage, chunk.file_id, chunk.index)) ==
            file->second.chunk_hashes.at(chunk.index)) {
        const auto owners = catalog::get_chunk_owners(state.catalog, chunk.file_id, chunk.index);
        if (std::binary_search(owners.begin(), owners.end(), state.self) ||
            may_store_replica(state, chunk, file->second)) {
            advertise_have(state, chunk, send);
        }
        return;
    }
    if (file == state.catalog.files.end() || may_store_replica(state, chunk, file->second)) {
        state.replication_sources.try_emplace(chunk, sender);
    }
}

void release_staged_chunk(FileSharingState& state, const ChunkKey& chunk) {
    // The indexer keeps a temporary copy until two peers confirm the replicas.
    const auto planned = state.placement.find(chunk);
    if (planned == state.placement.end() || planned->second.count(state.self)) {
        return;
    }
    const auto owners = catalog::get_chunk_owners(state.catalog, chunk.file_id, chunk.index);
    if (owners.size() < 2 || std::binary_search(owners.begin(), owners.end(), state.self)) {
        return;
    }
    const auto& assigned_owners = planned->second;
    const bool assigned_replicas_ready = std::includes(
        owners.begin(), owners.end(), assigned_owners.begin(), assigned_owners.end());
    const bool assigned_peer_departed = std::any_of(
        assigned_owners.begin(), assigned_owners.end(),
        [&state](auto owner) { return state.peers.count(owner) == 0; });
    if (assigned_replicas_ready || assigned_peer_departed) {
        store::delete_chunk(state.storage, chunk.file_id, chunk.index);
    }
}

void retry_requests(FileSharingState& state, const Send& send, Clock::time_point now) {
    for (auto it = state.pending_replica_requests.begin(); it != state.pending_replica_requests.end();) {
        if (now < it->second.deadline) {
            ++it;
        } else if (it->second.retries == 10) {
            it = state.pending_replica_requests.erase(it);
        } else {
            send(it->first.peer_id, PacketType::replicate_req, chunk_reference(it->first.chunk));
            it->second.deadline = now + 2s;
            ++it->second.retries;
            ++it;
        }
    }
}

void maintain_placement(FileSharingState& state, const Send& send, Clock::time_point now) {
    if (state.rebalance_needed) {
        state.rebalance_needed = false;
        rebalance_local_replicas(state);
    }
    repair_under_replicated_chunks(state, send, now);
}

} // namespace p2p::peer_files::detail::replication
