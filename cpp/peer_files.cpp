#include "peer_files.hpp"
#include "chunk_store.hpp"
#include "peer_diagnostics.hpp"

#include <algorithm>
#include <charconv>
#include <iostream>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace p2p::peer_files {

using namespace std;

namespace chrono = std::chrono;

namespace {

namespace wire = p2p::protocol;
namespace catalog = p2p::file_catalog;
namespace store = p2p::chunk_store;
namespace fs = std::filesystem;
namespace diag = p2p::peer_diagnostics;
namespace timing = p2p::peer_timing;
using wire::PacketType;
using namespace std::chrono_literals;

constexpr uint32_t chunk_size = 256 * 1024;
constexpr int notice_retries = 5;
constexpr uint32_t fragment_size = wire::max_datagram_size - wire::header_size - 44;
constexpr size_t max_fetches = 4;
constexpr int max_fetches_per_source = 2;
constexpr int max_window_rounds = 8;
constexpr int burst_size = 4;
constexpr auto burst_interval = 5ms;
constexpr auto min_chunk_rto = 500ms;

chrono::milliseconds peer_rto(const FileSharingState& state, PeerId peer) {
    const auto found = state.peer_rtts.find(peer);
    const auto rto = found == state.peer_rtts.end() ? timing::initial_rto : found->second.timeout;
    return chrono::duration_cast<chrono::milliseconds>(rto);
}

chrono::milliseconds progress_timeout(const FileSharingState& state, PeerId peer) {
    return max_window_rounds * std::max(min_chunk_rto, peer_rto(state, peer)) + 3s;
}

string hex(const wire::Digest& id) {
    constexpr char digits[] = "0123456789abcdef";
    string result;
    result.reserve(64);
    for (const auto byte : id) {
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}

string trace_time(Clock::time_point now) {
    if (!diag::enabled()) {
        return {};
    }
    ostringstream text;
    text << fixed << std::setprecision(9) << timing::Seconds(now.time_since_epoch()).count();
    return text.str();
}

ChunkKey chunk_key(const wire::ChunkRef& chunk) {
    return {chunk.file_id, chunk.chunk_index};
}

wire::ChunkRef chunk_reference(const ChunkKey& chunk) {
    return {chunk.file_id, chunk.index};
}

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

void send_notice(FileSharingState& state, PeerId peer, PacketType type, PacketType ack,
                 const ChunkKey& chunk, wire::Payload payload, const Send& send) {
    const auto inserted = state.pending_announcements.try_emplace(NoticeKey{peer, ack, chunk},
        PendingAnnouncement{type, std::move(payload), Clock::now() + 1s});
    if (inserted.second) {
        send(peer, type, inserted.first->second.payload);
    }
}

void announce_file(FileSharingState& state, PeerId peer, const catalog::FileMetadata& file,
                   const Send& send) {
    const auto& id = file.record.file_id;
    send_notice(state, peer, PacketType::file_list, PacketType::file_list_ack,
                {id, 0}, wire::FileList{file.record}, send);
    for (const auto& [index, hash] : file.chunk_hashes) {
        send_notice(state, peer, PacketType::chunk_hash, PacketType::chunk_hash_ack,
                    {id, index}, wire::ChunkHash{{id, index}, hash}, send);
    }
    for (const auto& [index, owners] : file.chunk_owners) {
        if (owners.count(state.self)) {
            send_notice(state, peer, PacketType::chunk_have, PacketType::chunk_have_ack,
                        {id, index}, wire::ChunkRef{id, index}, send);
        }
    }
}

void learn_owner(FileSharingState& state, const ChunkKey& chunk, PeerId sender) {
    state.pending_replica_requests.erase({chunk, sender});
    if (catalog::add_chunk_owner(state.catalog, chunk.file_id, chunk.index, sender)) {
        state.rebalance_needed = true;
        cout << "Learned chunk " << chunk.index << " of " << hex(chunk.file_id).substr(0, 8)
                  << " from peer " << sender << '\n';
    }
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

void apply_buffered_announcements(FileSharingState& state, const wire::Digest& id) {
    const auto count = state.catalog.files.at(id).chunk_count;
    for (auto it = state.hashes_waiting_for_metadata.lower_bound({id, 0});
         it != state.hashes_waiting_for_metadata.end() && it->first.file_id == id;) {
        if (it->first.index < count) {
            catalog::set_chunk_hash(state.catalog, id, it->first.index, it->second);
        }
        it = state.hashes_waiting_for_metadata.erase(it);
    }
    for (auto it = state.owners_waiting_for_metadata.lower_bound({id, 0});
         it != state.owners_waiting_for_metadata.end() && it->first.file_id == id;) {
        if (it->first.index < count) {
            for (const auto owner : it->second) {
                learn_owner(state, it->first, owner);
            }
        }
        it = state.owners_waiting_for_metadata.erase(it);
    }
}

fs::path command_path(string text) {
    const auto first = text.find_first_not_of(" \t");
    if (first == string::npos) {
        throw invalid_argument("A file path is required");
    }
    text = text.substr(first, text.find_last_not_of(" \t") - first + 1);
    if (text.size() >= 2 && text.front() == '"' && text.back() == '"') {
        text = text.substr(1, text.size() - 2);
    }
    return fs::u8path(text);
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

void send_nak(PeerId peer, const ChunkKey& chunk, wire::ChunkNakReason reason,
              const Send& send) {
    send(peer, PacketType::chunk_nak, wire::ChunkNak{chunk_reference(chunk), reason});
}

void start_upload(FileSharingState& state, PeerId sender, const wire::ChunkRequest& request,
                  const Send& send, Clock::time_point now) {
    const auto chunk = chunk_key(request.chunk);
    if (state.upload && state.upload->destination == sender && state.upload->chunk == chunk) {
        // Repeated requests keep the current send window and its ACK history.
        return;
    }
    wire::Bytes data;
    try {
        data = store::load_chunk(state.storage, chunk.file_id, chunk.index);
    } catch (const runtime_error&) {
        send_nak(sender, chunk, wire::ChunkNakReason::not_stored, send);
        return;
    }
    const auto end = uint64_t{request.start_offset} + request.length;
    if (request.start_offset % fragment_size != 0 || request.length == 0 ||
        end > data.size() || data.size() > numeric_limits<uint32_t>::max()) {
        send_nak(sender, chunk, wire::ChunkNakReason::not_stored, send);
        return;
    }
    if (diag::enabled() && !state.forced_busy &&
        diag::setting("P2P_TEST_BUSY_FIRST_CHUNK_REQUEST") == "1") {
        state.forced_busy = true;
        send_nak(sender, chunk, wire::ChunkNakReason::busy, send);
        diag::trace("P2P_TEST_FORCED_BUSY:", sender, ":", hex(chunk.file_id), ":", chunk.index);
        return;
    }
    if (state.upload) {
        send_nak(sender, chunk, wire::ChunkNakReason::busy, send);
        diag::trace("P2P_TEST_REAL_BUSY:", sender, ":", hex(chunk.file_id), ":", chunk.index);
        return;
    }
    auto begin_at = now;
    if (diag::enabled() && !state.held_upload) {
        const auto value = diag::setting("P2P_TEST_HOLD_FIRST_CHUNK_SEND_SECONDS");
        if (!value.empty()) {
            try {
                size_t consumed = 0;
                const auto delay = std::stod(string(value), &consumed);
                if (consumed == value.size() && std::isfinite(delay)) {
                    begin_at += chrono::duration_cast<Clock::duration>(
                        timing::Seconds(std::clamp(delay, 0.0, 5.0)));
                    state.held_upload = true;
                    diag::trace("P2P_TEST_HOLD_CHUNK_SEND:", sender, ":", hex(chunk.file_id), ":", chunk.index);
                }
            } catch (const invalid_argument&) {
                // Ignore malformed test-only configuration.
            } catch (const std::out_of_range&) {
                // Ignore malformed test-only configuration.
            }
        }
    }
    Upload upload{};
    upload.destination = sender;
    upload.chunk = chunk;
    upload.data = std::move(data);
    upload.window_start = request.start_offset;
    upload.request_end = end;
    upload.requested_fragments = (request.length + uint64_t{fragment_size} - 1) / fragment_size;
    upload.deadline = begin_at;
    state.upload.emplace(std::move(upload));
    diag::trace("P2P_TEST_SERVE_REQUEST:", sender, ":", hex(chunk.file_id), ":", chunk.index);
}

uint64_t upload_window_end(const Upload& upload) {
    return std::min(upload.request_end, upload.window_start + fragment_size * fragments_per_window);
}

int window_fragment_count(const Upload& upload) {
    const auto bytes_in_window = upload_window_end(upload) - upload.window_start;
    return static_cast<int>((bytes_in_window + fragment_size - 1) / fragment_size);
}

void advance_upload(FileSharingState& state, const Send& send, Clock::time_point now) {
    if (!state.upload) {
        return;
    }
    auto& upload = *state.upload;
    const int fragment_count = window_fragment_count(upload);
    const bool window_complete = std::all_of(upload.window.begin(), upload.window.begin() + fragment_count,
        [](const auto& fragment) { return fragment.acknowledged; });
    if (window_complete) {
        upload.window_start = upload_window_end(upload);
        upload.window = {};
        upload.rounds = 0;
        upload.sending = false;
        upload.deadline = now;
    }
    const bool upload_complete = upload.window_start == upload.request_end;
    const bool retry_limit_reached = !upload.sending && now >= upload.deadline &&
                                     upload.rounds == max_window_rounds;
    if (upload_complete || retry_limit_reached) {
        diag::trace("P2P_TEST_SEND_RESULT:", upload.destination, ":", hex(upload.chunk.file_id),
                    ":", upload.chunk.index, ":", upload.acknowledged_count, "/", upload.requested_fragments);
        state.upload.reset();
        return;
    }
    // Start the next round only after an entire window has had time to be ACKed.
    if (!upload.sending) {
        if (now < upload.deadline) {
            return;
        }
        ++upload.rounds;
        upload.next_fragment = 0;
        upload.next_burst = now;
        upload.sending = true;
    }
    if (now < upload.next_burst) {
        return;
    }
    const int fragments_in_window = window_fragment_count(upload);
    int sent_in_burst = 0;
    while (upload.next_fragment < fragments_in_window && sent_in_burst < burst_size) {
        const int index = upload.next_fragment++;
        auto& fragment = upload.window[index];
        if (fragment.acknowledged) {
            continue;
        }
        const auto offset = upload.window_start + index * fragment_size;
        if (fragment.sent) {
            fragment.retransmitted = true;
            diag::trace("P2P_TEST_CHUNK_RETRANSMIT:", upload.destination, ":", hex(upload.chunk.file_id),
                        ":", upload.chunk.index, ":", offset);
        } else {
            fragment.sent = true;
            fragment.first_sent = now;
        }
        ++sent_in_burst;
        if (diag::enabled() && !state.dropped_fragment &&
            diag::setting("P2P_TEST_DROP_FIRST_CHUNK_DATA") == "1") {
            state.dropped_fragment = true;
            diag::trace("P2P_TEST_DROPPED_CHUNK_DATA:", upload.destination, ":", hex(upload.chunk.file_id),
                        ":", upload.chunk.index, ":", offset);
            continue;
        }
        const auto stop = std::min<uint64_t>(upload.data.size(), offset + fragment_size);
        send(upload.destination, PacketType::chunk_data,
            wire::ChunkData{chunk_reference(upload.chunk), static_cast<uint32_t>(offset),
                            static_cast<uint32_t>(upload.data.size()),
                            wire::Bytes(upload.data.begin() + offset, upload.data.begin() + stop)});
    }
    if (upload.next_fragment < fragments_in_window) {
        upload.next_burst = now + burst_interval;
    } else {
        upload.sending = false;
        upload.deadline = now + std::max(min_chunk_rto, peer_rto(state, upload.destination));
    }
}

void accept_chunk_ack(FileSharingState& state, PeerId sender, const wire::ChunkAck& ack,
                      Clock::time_point now) {
    if (!state.upload || state.upload->destination != sender || state.upload->chunk != chunk_key(ack.chunk)) {
        return;
    }
    auto& upload = *state.upload;
    if (ack.cumulative_offset > upload.data.size() || upload.rounds == 0 ||
        (ack.cumulative_offset != upload.data.size() && ack.cumulative_offset % fragment_size != 0)) {
        return;
    }
    // A retransmitted fragment may be ACKed for either send, so skip its RTT sample.
    bool sampled = false;
    const int fragment_count = window_fragment_count(upload);
    for (int index = 0; index < fragment_count; ++index) {
        auto& fragment = upload.window[index];
        if (!fragment.sent || fragment.acknowledged) {
            continue;
        }
        const auto offset = upload.window_start + index * fragment_size;
        bool acknowledged = offset < ack.cumulative_offset;
        if (!acknowledged) {
            const auto bit = (offset - ack.cumulative_offset) / fragment_size;
            acknowledged = bit < fragments_per_window && (ack.bitmap & (uint32_t{1} << bit));
        }
        if (acknowledged) {
            fragment.acknowledged = true;
            ++upload.acknowledged_count;
            if (!sampled && !fragment.retransmitted) {
                timing::observe(state.peer_rtts[sender], timing::Seconds(now - fragment.first_sent));
                sampled = true;
                diag::trace("P2P_TEST_CHUNK_RTT:", sender, ":", peer_rto(state, sender).count());
            }
        }
    }
}

uint32_t expected_size(const catalog::FileMetadata& file, uint32_t index) {
    const auto remaining = file.record.file_size - uint64_t{index} * file.record.chunk_size;
    return static_cast<uint32_t>(std::min<uint64_t>(remaining, file.record.chunk_size));
}

void advertise_have(FileSharingState& state, const ChunkKey& chunk, const Send& send) {
    catalog::add_chunk_owner(state.catalog, chunk.file_id, chunk.index, state.self);
    for (const auto peer : state.peers) {
        send_notice(state, peer, PacketType::chunk_have, PacketType::chunk_have_ack,
                    chunk, chunk_reference(chunk), send);
    }
}

void accept_fragment(FileSharingState& state, PeerId sender, const wire::ChunkData& data,
                     const Send& send, Clock::time_point now) {
    const auto chunk = chunk_key(data.chunk);
    const auto found = state.fetches.find(chunk);
    if (found == state.fetches.end() || found->second.source != sender) {
        // The sender can retry after the final ACK was lost.
        const auto previous = state.completed_receives.find({chunk, sender});
        if (previous != state.completed_receives.end() && data.total_chunk_size == previous->second.chunk_size) {
            send(sender, PacketType::chunk_ack, wire::ChunkAck{data.chunk, data.total_chunk_size, 0});
        }
        return;
    }
    const auto& file = state.catalog.files.at(chunk.file_id);
    const auto size = expected_size(file, chunk.index);
    if (data.total_chunk_size != size || data.fragment_offset >= size ||
        data.fragment_offset % fragment_size != 0 ||
        data.fragment_data.size() != std::min(fragment_size, size - data.fragment_offset)) {
        return;
    }
    auto& fetch = found->second;
    const auto stored = fetch.fragments.emplace(data.fragment_offset, data.fragment_data);
    if (!stored.second && stored.first->second != data.fragment_data) {
        fetch.fragments.clear();
        fetch.contiguous = 0;
        fetch.source = 0;
        return;
    }
    if (stored.second) {
        fetch.deadline = now + progress_timeout(state, sender);
        fetch.resend = now + peer_rto(state, sender);
        const auto download = state.downloads.find(chunk.file_id);
        if (download != state.downloads.end()) {
            download->second.deadline = now + 30s;
        }
    }
    for (auto part = fetch.fragments.find(fetch.contiguous);
         part != fetch.fragments.end(); part = fetch.fragments.find(fetch.contiguous)) {
        fetch.contiguous += static_cast<uint32_t>(part->second.size());
    }
    uint32_t bitmap = 0;
    for (int bit = 0; bit < fragments_per_window; ++bit) {
        const auto offset = uint64_t{fetch.contiguous} + bit * fragment_size;
        if (offset < size && fetch.fragments.count(static_cast<uint32_t>(offset))) {
            bitmap |= uint32_t{1} << bit;
        }
    }
    if (fetch.contiguous != size) {
        send(sender, PacketType::chunk_ack, wire::ChunkAck{data.chunk, fetch.contiguous, bitmap});
        return;
    }
    wire::Bytes bytes;
    bytes.reserve(size);
    for (const auto& part : fetch.fragments) {
        bytes.insert(bytes.end(), part.second.begin(), part.second.end());
    }
    if (store::hash_bytes(bytes) != file.chunk_hashes.at(chunk.index)) {
        send_nak(sender, chunk, wire::ChunkNakReason::hash_mismatch, send);
        fetch.fragments.clear();
        fetch.contiguous = 0;
        fetch.source = 0;
        cout << "Chunk " << chunk.index << " hash mismatch from peer " << sender << '\n';
        diag::trace("P2P_TEST_HASH_MISMATCH:", hex(chunk.file_id), ":", chunk.index, ":", sender);
        return;
    }
    const auto download = state.downloads.find(chunk.file_id);
    const bool is_replica = state.replication_sources.count(chunk) != 0;
    try {
        // Downloads use private storage. Only replica writes update the shared catalog.
        if (download != state.downloads.end()) {
            store::store_chunk(download->second.staging, chunk.file_id, chunk.index, bytes);
            download->second.completed.insert(chunk.index);
            download->second.deadline = now + 30s;
        }
        if (is_replica) {
            store::store_chunk(state.storage, chunk.file_id, chunk.index, bytes);
            advertise_have(state, chunk, send);
            state.replication_sources.erase(chunk);
        }
    } catch (const exception& error) {
        cerr << "Could not store received chunk: " << error.what() << '\n';
        state.fetches.erase(found);
        return;
    }
    state.completed_receives[{chunk, sender}] = {size, now + 10s};
    diag::trace("P2P_TEST_CHUNK_RECEIVED:", sender, ":", hex(chunk.file_id), ":", chunk.index);
    if (download != state.downloads.end()) {
        diag::trace("P2P_TEST_CHUNK_SOURCE:", sender, ":", chunk.index);
        diag::trace("P2P_TEST_CHUNK_WORKER_END:", hex(chunk.file_id), ":", chunk.index, ":",
                    trace_time(now));
    }
    state.fetches.erase(found);
    send(sender, PacketType::chunk_ack, wire::ChunkAck{data.chunk, size, 0});
}

void request_fetch(const FileSharingState& state, const ChunkKey& chunk, Fetch& fetch,
                   uint32_t size, const Send& send, Clock::time_point now) {
    send(fetch.source, PacketType::chunk_request,
         wire::ChunkRequest{chunk_reference(chunk), fetch.contiguous, size - fetch.contiguous});
    fetch.resend = now + peer_rto(state, fetch.source);
}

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

void advance_chunk_fetches(FileSharingState& state, const Send& send, Clock::time_point now) {
    map<PeerId, int> active_fetches_by_source;
    for (auto& [chunk, fetch] : state.fetches) {
        if (fetch.source != 0 && now < fetch.deadline) {
            ++active_fetches_by_source[fetch.source];
        } else {
            // Preserve fragments so the next source can resume from the first gap.
            fetch.source = 0;
        }
    }
    for (auto it = state.fetches.begin(); it != state.fetches.end();) {
        const auto& chunk = it->first;
        auto& fetch = it->second;
        const auto size = expected_size(state.catalog.files.at(chunk.file_id), chunk.index);
        if (fetch.source == 0) {
            auto candidates = catalog::get_chunk_owners(state.catalog, chunk.file_id, chunk.index);
            const auto replica_source = state.replication_sources.find(chunk);
            if (replica_source != state.replication_sources.end()) {
                candidates.insert(candidates.begin(), replica_source->second);
            } else if (!candidates.empty()) {
                const auto first_candidate = chunk.index % candidates.size();
                std::rotate(candidates.begin(), candidates.begin() + first_candidate, candidates.end());
                if (state.preferred_source && (!state.preferred_chunk || *state.preferred_chunk == chunk.index)) {
                    const auto preferred = std::find(candidates.begin(), candidates.end(), state.preferred_source);
                    if (preferred != candidates.end()) {
                        std::rotate(candidates.begin(), preferred, preferred + 1);
                    }
                }
            }
            for (const auto owner : candidates) {
                if (state.peers.count(owner) && active_fetches_by_source[owner] < max_fetches_per_source &&
                    !fetch.tried.count(owner)) {
                    fetch.source = owner;
                    fetch.tried.insert(owner);
                    fetch.deadline = now + progress_timeout(state, owner);
                    fetch.resend = now;
                    ++active_fetches_by_source[owner];
                    break;
                }
            }
            if (fetch.source == 0 && !fetch.tried.empty() && now >= fetch.resend) {
                if (++fetch.passes == 3) {
                    if (replica_source != state.replication_sources.end()) {
                        state.replication_sources.erase(replica_source);
                    }
                    const auto download = state.downloads.find(chunk.file_id);
                    if (download != state.downloads.end()) {
                        download->second.deadline = now;
                    }
                    it = state.fetches.erase(it);
                    continue;
                }
                fetch.tried.clear();
                fetch.resend = now + 500ms;
            }
        }
        if (fetch.source != 0 && now >= fetch.resend) {
            request_fetch(state, chunk, fetch, size, send, now);
        }
        ++it;
    }
}

void finish_download(FileSharingState& state, const wire::Digest& id, const Download& download,
                     const catalog::FileMetadata& file, bool timed_out) {
    try {
        if (timed_out) {
            throw runtime_error("No source made progress before the download timed out");
        }
        store::assemble_file(download.staging, id, file.chunk_count, download.destination);
        cout << "Downloaded and verified file: " << download.destination.u8string() << '\n';
    } catch (const exception& error) {
        cerr << "Download failed: " << error.what() << '\n';
    }
    for (const auto index : download.completed) {
        std::error_code ignored;
        fs::remove(store::get_chunk_path(download.staging, id, index), ignored);
    }
    std::error_code ignored;
    fs::remove(download.staging / hex(id), ignored);
    for (auto it = state.fetches.lower_bound({id, 0});
         it != state.fetches.end() && it->first.file_id == id;) {
        if (state.replication_sources.count(it->first)) {
            ++it;
        } else {
            it = state.fetches.erase(it);
        }
    }
}

void schedule_downloads(FileSharingState& state, Clock::time_point now) {
    for (auto it = state.downloads.begin(); it != state.downloads.end();) {
        const auto& id = it->first;
        auto& download = it->second;
        const auto& file = state.catalog.files.at(id);
        if (download.completed.size() == file.chunk_count || now >= download.deadline) {
            finish_download(state, id, download, file, download.completed.size() != file.chunk_count);
            it = state.downloads.erase(it);
            continue;
        }
        vector<std::pair<size_t, uint32_t>> candidates;
        for (const auto& [index, hash] : file.chunk_hashes) {
            if (state.fetches.size() >= max_fetches) {
                break;
            }
            if (download.completed.count(index) || state.fetches.count({id, index})) {
                continue;
            }
            if (store::has_chunk(state.storage, id, index)) {
                const auto bytes = store::load_chunk(state.storage, id, index);
                if (store::hash_bytes(bytes) == hash) {
                    store::store_chunk(download.staging, id, index, bytes);
                    download.completed.insert(index);
                    download.deadline = now + 30s;
                    continue;
                }
            }
            const auto owners = catalog::get_chunk_owners(state.catalog, id, index);
            const auto count = std::count_if(owners.begin(), owners.end(),
                [&state](auto owner) { return state.peers.count(owner) != 0; });
            if (count > 0) {
                candidates.emplace_back(count, index);
            }
        }
        std::sort(candidates.begin(), candidates.end());
        for (const auto& entry : candidates) {
            if (state.fetches.size() >= max_fetches) {
                break;
            }
            if (state.fetches.try_emplace({id, entry.second}).second) {
                diag::trace("P2P_TEST_CHUNK_WORKER_START:", hex(id), ":", entry.second, ":",
                            trace_time(now));
            }
        }
        ++it;
    }
}

void schedule_replicas(FileSharingState& state) {
    for (auto it = state.replication_sources.begin(); it != state.replication_sources.end();) {
        const auto& chunk = it->first;
        const auto& [id, index] = chunk;
        const auto file = state.catalog.files.find(id);
        if (file == state.catalog.files.end()) {
            ++it;
            continue;
        }
        if (index >= file->second.chunk_count || !may_store_replica(state, chunk, file->second)) {
            state.fetches.erase(chunk);
            it = state.replication_sources.erase(it);
            continue;
        }
        if (!file->second.chunk_hashes.count(index)) {
            ++it;
            continue;
        }
        const auto owners = catalog::get_chunk_owners(state.catalog, id, index);
        if (std::binary_search(owners.begin(), owners.end(), state.self)) {
            it = state.replication_sources.erase(it);
            continue;
        }
        if (state.fetches.size() < max_fetches) {
            state.fetches.try_emplace(chunk);
        }
        ++it;
    }
}

map<PeerId, uint64_t> owner_counts(const catalog::FileMetadata& file) {
    map<PeerId, uint64_t> counts;
    for (const auto& entry : file.chunk_owners) {
        for (const auto owner : entry.second) {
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
                const auto rank = std::make_pair(held[peer], peer);
                if (held[peer] + 1 < file.chunk_count &&
                    !std::binary_search(owners.begin(), owners.end(), peer) &&
                    (!target || rank < *target)) {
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

wire::Digest parse_digest(string_view text) {
    if (text.size() != 64) {
        throw invalid_argument("File ID must contain 64 hexadecimal characters");
    }
    wire::Digest id{};
    const auto digit = [](char c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        throw invalid_argument("File ID must contain 64 hexadecimal characters");
    };
    for (size_t i = 0; i < id.size(); ++i) {
        id[i] = static_cast<uint8_t>(digit(text[2 * i]) * 16 + digit(text[2 * i + 1]));
    }
    return id;
}

void download_command(FileSharingState& state, const string& args) {
    const auto start = args.find_first_not_of(" \t");
    if (start == string::npos) {
        throw invalid_argument("Usage: /download FILE_ID_HEX [output_path]");
    }
    const auto split = args.find_first_of(" \t", start);
    const auto id = parse_digest(string_view(args).substr(start, split - start));
    const auto file = state.catalog.files.find(id);
    if (file == state.catalog.files.end()) {
        throw invalid_argument("File is not in the catalog");
    }
    const auto destination = split == string::npos
        ? fs::path("downloads") / fs::u8path(file->second.record.filename).filename()
        : command_path(args.substr(split));
    if (!state.downloads.try_emplace(id, Download{destination, state.storage / "_download", {},
                                                  Clock::now() + 30s}).second) {
        throw invalid_argument("A download for that file is already in progress");
    }
}

} // namespace

void peer_added(FileSharingState& state, PeerId id, const Send& send) {
    state.peers.insert(id);
    state.rebalance_needed = true;
    for (const auto& [file_id, file] : state.catalog.files) {
        announce_file(state, id, file, send);
    }
}

void peer_removed(FileSharingState& state, PeerId id) {
    state.peers.erase(id);
    state.peer_rtts.erase(id);
    catalog::remove_peer(state.catalog, id);
    state.next_repair = {};
    state.repair_after.clear();
    if (state.upload && state.upload->destination == id) {
        state.upload.reset();
    }
    for (auto& entry : state.fetches) {
        if (entry.second.source == id) {
            entry.second.source = 0;
        }
    }
    for (auto it = state.pending_replica_requests.begin(); it != state.pending_replica_requests.end();) {
        if (it->first.peer_id == id) {
            it = state.pending_replica_requests.erase(it);
        } else {
            ++it;
        }
    }
    for (auto it = state.pending_announcements.begin(); it != state.pending_announcements.end();) {
        if (it->first.peer_id == id) {
            it = state.pending_announcements.erase(it);
        } else {
            ++it;
        }
    }
    for (auto it = state.owners_waiting_for_metadata.begin(); it != state.owners_waiting_for_metadata.end();) {
        it->second.erase(id);
        if (it->second.empty()) {
            it = state.owners_waiting_for_metadata.erase(it);
        } else {
            ++it;
        }
    }
}

void handle_file_packet(FileSharingState& state, const wire::Datagram& packet, const Send& send) {
    const auto sender = packet.header.source_id;
    const auto now = Clock::now();
    switch (packet.header.type) {
    case PacketType::file_list: {
        const auto& files = std::get<wire::FileList>(packet.payload);
        for (const auto& file : files) {
            state.rebalance_needed |= state.catalog.files.count(file.file_id) == 0;
            catalog::add_file(state.catalog, file);
            state.repair_after.try_emplace(file.file_id, now + 25s);
            apply_buffered_announcements(state, file.file_id);
            send(sender, PacketType::file_list_ack, file.file_id);
        }
        cout << "Received FILE_LIST from peer " << sender << ": "
                  << files.size() << " file record(s)\n";
        break;
    }
    case PacketType::chunk_hash: {
        const auto& hash = std::get<wire::ChunkHash>(packet.payload);
        if (state.catalog.files.count(hash.chunk.file_id)) {
            state.rebalance_needed |= catalog::set_chunk_hash(
                state.catalog, hash.chunk.file_id, hash.chunk.chunk_index, hash.hash);
        } else {
            state.hashes_waiting_for_metadata.try_emplace(chunk_key(hash.chunk), hash.hash);
        }
        send(sender, PacketType::chunk_hash_ack, hash.chunk);
        break;
    }
    case PacketType::chunk_have: {
        const auto& chunk = std::get<wire::ChunkRef>(packet.payload);
        if (state.catalog.files.count(chunk.file_id)) {
            learn_owner(state, chunk_key(chunk), sender);
        } else {
            state.owners_waiting_for_metadata[chunk_key(chunk)].insert(sender);
        }
        send(sender, PacketType::chunk_have_ack, chunk);
        break;
    }
    case PacketType::file_list_ack:
        state.pending_announcements.erase({sender, packet.header.type, {std::get<wire::Digest>(packet.payload), 0}});
        break;
    case PacketType::chunk_hash_ack:
    case PacketType::chunk_have_ack:
        state.pending_announcements.erase({sender, packet.header.type, chunk_key(std::get<wire::ChunkRef>(packet.payload))});
        break;
    case PacketType::chunk_request:
        start_upload(state, sender, std::get<wire::ChunkRequest>(packet.payload), send, now);
        break;
    case PacketType::chunk_data:
        accept_fragment(state, sender, std::get<wire::ChunkData>(packet.payload), send, now);
        break;
    case PacketType::chunk_ack:
        accept_chunk_ack(state, sender, std::get<wire::ChunkAck>(packet.payload), now);
        break;
    case PacketType::chunk_nak: {
        const auto& nak = std::get<wire::ChunkNak>(packet.payload);
        const auto chunk = chunk_key(nak.chunk);
        const auto fetch = state.fetches.find(chunk);
        if (fetch != state.fetches.end() && fetch->second.source == sender &&
            nak.reason != wire::ChunkNakReason::busy) {
            fetch->second.source = 0;
        }
        if (state.upload && state.upload->destination == sender && state.upload->chunk == chunk &&
            nak.reason == wire::ChunkNakReason::hash_mismatch) {
            state.upload.reset();
        }
        break;
    }
    case PacketType::replicate_req:
        receive_replica_request(state, sender, chunk_key(std::get<wire::ChunkRef>(packet.payload)), send);
        break;
    default:
        break;
    }
}

void service_file_transfers(FileSharingState& state, const Send& send, Clock::time_point now) {
    for (auto it = state.pending_announcements.begin(); it != state.pending_announcements.end();) {
        auto& notice = it->second;
        if (now < notice.deadline) {
            ++it;
        } else if (notice.retries == notice_retries) {
            it = state.pending_announcements.erase(it);
        } else {
            switch (notice.type) {
            case PacketType::file_list:
                diag::trace("P2P_TEST_RETRANSMIT:FILE_LIST");
                break;
            case PacketType::chunk_hash:
                diag::trace("P2P_TEST_RETRANSMIT:CHUNK_HASH");
                break;
            case PacketType::chunk_have:
                diag::trace("P2P_TEST_RETRANSMIT:CHUNK_HAVE");
                break;
            default:
                break;
            }
            send(it->first.peer_id, notice.type, notice.payload);
            notice.deadline = now + 1s;
            ++notice.retries;
            ++it;
        }
    }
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
    for (auto it = state.completed_receives.begin(); it != state.completed_receives.end();) {
        if (now >= it->second.expires_at) {
            it = state.completed_receives.erase(it);
        } else {
            ++it;
        }
    }
    if (state.rebalance_needed) {
        state.rebalance_needed = false;
        rebalance_local_replicas(state);
    }
    repair_under_replicated_chunks(state, send, now);
    schedule_downloads(state, now);
    schedule_replicas(state);
    advance_chunk_fetches(state, send, now);
    advance_upload(state, send, now);
}

bool handle_file_command(FileSharingState& state, const string& line, const Send& send) {
    constexpr string_view prefer_owner = "/test-prefer-owner ";
    constexpr string_view index_file_command = "/index ";
    constexpr string_view download = "/download";

    if (diag::enabled() && line.compare(0, prefer_owner.size(), prefer_owner) == 0) {
        const auto parse = [](string_view text, auto& value) {
            const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
            return result.ec == std::errc{} && result.ptr == text.data() + text.size();
        };
        const auto args = string_view(line).substr(prefer_owner.size());
        const auto split = args.find(' ');
        PeerId peer = 0;
        uint32_t index = 0;
        if (!parse(args.substr(0, split), peer) || peer == 0 || peer > catalog::max_peer_id ||
            (split != string_view::npos && !parse(args.substr(split + 1), index))) {
            throw invalid_argument("Usage: /test-prefer-owner PEER_ID [CHUNK_INDEX]");
        }
        state.preferred_source = peer;
        state.preferred_chunk = split == string_view::npos ? std::nullopt : optional{index};
        diag::trace("P2P_TEST_PREFERRED_OWNER_SET:", peer,
                    state.preferred_chunk ? ":" + std::to_string(index) : "");
        return true;
    }

    if (line == "/files") {
        const auto& files = state.catalog.files;
        if (files.empty()) {
            cout << "File catalog is empty.\n";
            return true;
        }
        for (const auto& [id, file] : files) {
            cout << file.record.filename << ": " << file.record.file_size << " bytes, "
                      << file.chunk_count << " chunks, file_id=" << hex(id) << '\n';
            for (const auto& [index, owners] : file.chunk_owners) {
                cout << "  chunk " << index << ": peers (";
                for (auto owner = owners.begin(); owner != owners.end(); ++owner) {
                    if (owner != owners.begin()) {
                        cout << ", ";
                    }
                    cout << *owner;
                }
                if (owners.size() == 1) {
                    cout << ',';
                }
                cout << ")\n";
            }
        }
        return true;
    }

    if (line.compare(0, index_file_command.size(), index_file_command) == 0) {
        index_file(state, command_path(line.substr(index_file_command.size())), send);
        return true;
    }

    if (line == download || (line.size() > download.size() && line[download.size()] == ' ' &&
                             line.compare(0, download.size(), download) == 0)) {
        download_command(state, line.substr(download.size()));
        return true;
    }

    return false;
}

} // namespace p2p::peer_files
