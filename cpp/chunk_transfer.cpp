#include "peer_files_internal.hpp"
#include "chunk_store.hpp"
#include "peer_diagnostics.hpp"

#include <algorithm>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace p2p::peer_files::detail::transfer {

using namespace std;
using namespace std::chrono_literals;
namespace wire = protocol;
namespace catalog = file_catalog;
namespace store = chunk_store;
namespace fs = std::filesystem;
namespace diag = peer_diagnostics;
namespace timing = peer_timing;
using wire::PacketType;

namespace {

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

string trace_time(Clock::time_point now) {
    if (!diag::enabled()) {
        return {};
    }
    ostringstream text;
    text << fixed << std::setprecision(9) << timing::Seconds(now.time_since_epoch()).count();
    return text.str();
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

catalog::PeerIds fetch_candidates(const FileSharingState& state, const ChunkKey& chunk) {
    auto candidates = catalog::get_chunk_owners(state.catalog, chunk.file_id, chunk.index);
    const auto replica_source = state.replication_sources.find(chunk);
    if (replica_source != state.replication_sources.end()) {
        candidates.insert(candidates.begin(), replica_source->second);
        return candidates;
    }
    if (candidates.empty()) {
        return candidates;
    }

    // Start different chunks at different owners to spread the requests.
    const auto first = candidates.begin() + chunk.index % candidates.size();
    std::rotate(candidates.begin(), first, candidates.end());
    if (state.preferred_source && (!state.preferred_chunk || *state.preferred_chunk == chunk.index)) {
        const auto preferred = std::find(candidates.begin(), candidates.end(), state.preferred_source);
        if (preferred != candidates.end()) {
            std::rotate(candidates.begin(), preferred, preferred + 1);
        }
    }
    return candidates;
}

using FetchCounts = map<PeerId, int>;

void assign_fetch_source(const FileSharingState& state, const ChunkKey& chunk, Fetch& fetch,
                         FetchCounts& active_fetches, Clock::time_point now) {
    for (const auto owner : fetch_candidates(state, chunk)) {
        if (!state.peers.count(owner) || fetch.tried.count(owner)) {
            continue;
        }
        auto& active = active_fetches[owner];
        if (active >= max_fetches_per_source) {
            continue;
        }

        fetch.source = owner;
        fetch.tried.insert(owner);
        fetch.deadline = now + progress_timeout(state, owner);
        fetch.resend = now;
        ++active;
        return;
    }
}

void advance_chunk_fetches(FileSharingState& state, const Send& send, Clock::time_point now) {
    // Count only sources with a live progress deadline before assigning new work.
    FetchCounts active_fetches_by_source;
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
        if (fetch.source == 0) {
            assign_fetch_source(state, chunk, fetch, active_fetches_by_source, now);
        }

        if (fetch.source != 0) {
            if (now >= fetch.resend) {
                const auto& file = state.catalog.files.at(chunk.file_id);
                request_fetch(state, chunk, fetch, expected_size(file, chunk.index), send, now);
            }
            ++it;
            continue;
        }
        if (fetch.tried.empty() || now < fetch.resend) {
            ++it;
            continue;
        }
        // Let another pass reconsider owners already tried in this pass.
        if (++fetch.passes < 3) {
            fetch.tried.clear();
            fetch.resend = now + 500ms;
            ++it;
            continue;
        }

        state.replication_sources.erase(chunk);
        const auto download = state.downloads.find(chunk.file_id);
        if (download != state.downloads.end()) {
            download->second.deadline = now;
        }
        it = state.fetches.erase(it);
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
        const bool complete = download.completed.size() == file.chunk_count;
        if (complete || now >= download.deadline) {
            finish_download(state, id, download, file, !complete);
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
        // Start with the fewest live owners, using the chunk index to break ties.
        std::sort(candidates.begin(), candidates.end());
        for (const auto& [owner_count, index] : candidates) {
            if (state.fetches.size() >= max_fetches) {
                break;
            }
            if (state.fetches.try_emplace({id, index}).second) {
                diag::trace("P2P_TEST_CHUNK_WORKER_START:", hex(id), ":", index, ":",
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
        if (index >= file->second.chunk_count || !replication::may_store_replica(state, chunk, file->second)) {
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

} // namespace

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

void handle_packet(FileSharingState& state, const wire::Datagram& packet, const Send& send,
                   Clock::time_point now) {
    const auto sender = packet.header.source_id;
    switch (packet.header.type) {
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
    default:
        break;
    }
}

void expire_completed_receives(FileSharingState& state, Clock::time_point now) {
    for (auto it = state.completed_receives.begin(); it != state.completed_receives.end();) {
        if (now >= it->second.expires_at) {
            it = state.completed_receives.erase(it);
        } else {
            ++it;
        }
    }
}

void advance(FileSharingState& state, const Send& send, Clock::time_point now) {
    schedule_downloads(state, now);
    schedule_replicas(state);
    advance_chunk_fetches(state, send, now);
    advance_upload(state, send, now);
}

} // namespace p2p::peer_files::detail::transfer
