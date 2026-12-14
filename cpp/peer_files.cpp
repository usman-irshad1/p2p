#include "peer_files_internal.hpp"
#include "peer_diagnostics.hpp"

#include <charconv>
#include <iostream>
#include <stdexcept>

namespace p2p::peer_files {

using namespace std;
using namespace std::chrono_literals;
using namespace detail;
namespace wire = protocol;
namespace catalog = file_catalog;
namespace fs = std::filesystem;
namespace diag = peer_diagnostics;
using wire::PacketType;

namespace detail {

namespace {

constexpr int notice_retries = 5;

void send_notice(FileSharingState& state, PeerId peer, PacketType type, PacketType ack,
                 const ChunkKey& chunk, wire::Payload payload, const Send& send) {
    const auto inserted = state.pending_announcements.try_emplace(NoticeKey{peer, ack, chunk},
        PendingAnnouncement{type, std::move(payload), Clock::now() + 1s});
    if (inserted.second) {
        send(peer, type, inserted.first->second.payload);
    }
}

} // namespace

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

ChunkKey chunk_key(const wire::ChunkRef& chunk) {
    return {chunk.file_id, chunk.chunk_index};
}

wire::ChunkRef chunk_reference(const ChunkKey& chunk) {
    return {chunk.file_id, chunk.index};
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

void advertise_have(FileSharingState& state, const ChunkKey& chunk, const Send& send) {
    catalog::add_chunk_owner(state.catalog, chunk.file_id, chunk.index, state.self);
    for (const auto peer : state.peers) {
        send_notice(state, peer, PacketType::chunk_have, PacketType::chunk_have_ack,
                    chunk, chunk_reference(chunk), send);
    }
}

} // namespace detail

namespace {

void learn_owner(FileSharingState& state, const ChunkKey& chunk, PeerId sender) {
    state.pending_replica_requests.erase({chunk, sender});
    if (catalog::add_chunk_owner(state.catalog, chunk.file_id, chunk.index, sender)) {
        state.rebalance_needed = true;
        cout << "Learned chunk " << chunk.index << " of " << hex(chunk.file_id).substr(0, 8)
                  << " from peer " << sender << '\n';
    }

    replication::release_staged_chunk(state, chunk);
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

} // namespace

FileSharing::FileSharing(fs::path storage) : state_(make_unique<FileSharingState>()) {
    state_->storage = std::move(storage);
}

FileSharing::~FileSharing() = default;

void FileSharing::set_local_id(PeerId id) {
    state_->self = id;
}

bool FileSharing::upload_active() const {
    return state_->upload.has_value();
}

peer_timing::Seconds FileSharing::peer_timeout(PeerId id) const {
    const auto found = state_->peer_rtts.find(id);
    return found == state_->peer_rtts.end() ? peer_timing::initial_rto : found->second.timeout;
}

void FileSharing::record_round_trip(PeerId id, Clock::duration elapsed) {
    peer_timing::observe(state_->peer_rtts[id], peer_timing::Seconds(elapsed));
}

void FileSharing::peer_added(PeerId id, const Send& send) {
    auto& state = *state_;
    state.peers.insert(id);
    state.rebalance_needed = true;
    for (const auto& [file_id, file] : state.catalog.files) {
        announce_file(state, id, file, send);
    }
}

void FileSharing::peer_removed(PeerId id) {
    auto& state = *state_;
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

void FileSharing::receive(const wire::Datagram& packet, const Send& send) {
    auto& state = *state_;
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
    case PacketType::chunk_have_ack: {
        const auto& chunk = std::get<wire::ChunkRef>(packet.payload);
        state.pending_announcements.erase({sender, packet.header.type, chunk_key(chunk)});
        break;
    }
    case PacketType::chunk_request:
    case PacketType::chunk_data:
    case PacketType::chunk_ack:
    case PacketType::chunk_nak:
        transfer::handle_packet(state, packet, send, now);
        break;
    case PacketType::replicate_req:
        replication::receive_replica_request(state, sender, chunk_key(std::get<wire::ChunkRef>(packet.payload)), send);
        break;
    default:
        break;
    }
}

void FileSharing::tick(const Send& send, Clock::time_point now) {
    auto& state = *state_;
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
    replication::retry_requests(state, send, now);
    transfer::expire_completed_receives(state, now);
    replication::maintain_placement(state, send, now);
    transfer::advance(state, send, now);
}

bool FileSharing::command(const string& line, const Send& send) {
    auto& state = *state_;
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
        replication::index_file(state, command_path(line.substr(index_file_command.size())), send);
        return true;
    }

    if (line == download || (line.size() > download.size() && line[download.size()] == ' ' &&
                             line.compare(0, download.size(), download) == 0)) {
        transfer::download_command(state, line.substr(download.size()));
        return true;
    }

    return false;
}

} // namespace p2p::peer_files
