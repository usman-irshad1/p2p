#include "file_catalog.hpp"
#include "chunk_store.hpp"

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <stdexcept>

namespace p2p::file_catalog {
namespace {

void validate_filename(const std::string& filename) {
    if (filename.empty() || filename.size() > 65535 ||
        MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, filename.data(),
                            static_cast<int>(filename.size()), nullptr, 0) == 0) {
        throw std::invalid_argument("FILE_LIST filename must be nonempty UTF-8 of at most 65535 bytes");
    }
}

void validate_chunk_index(const FileMetadata& file, std::uint32_t chunk_index) {
    if (chunk_index >= file.chunk_count) {
        throw std::invalid_argument("Chunk index is outside this file's chunk range");
    }
}

PeerIds owners_for(const FileMetadata& file, std::uint32_t chunk_index) {
    const auto owners = file.chunk_owners.find(chunk_index);
    if (owners == file.chunk_owners.end()) {
        return {};
    }
    return PeerIds(owners->second.begin(), owners->second.end());
}

} // namespace

Catalog create_catalog() {
    return {};
}

std::uint64_t get_chunk_count(std::uint64_t file_size, std::uint32_t chunk_size) {
    if (chunk_size == 0) {
        throw std::invalid_argument("Chunk size must be positive");
    }
    return file_size / chunk_size + (file_size % chunk_size != 0);
}

protocol::Digest add_file(Catalog& catalog, const protocol::FileRecord& record) {
    validate_filename(record.filename);
    const auto count = get_chunk_count(record.file_size, record.chunk_size);
    if (count > max_chunk_count) {
        throw std::invalid_argument("File has more chunks than the protocol can index");
    }
    const auto existing = catalog.files.find(record.file_id);
    if (existing != catalog.files.end()) {
        const auto& prior = existing->second.record;
        if (prior.file_size != record.file_size || prior.chunk_size != record.chunk_size ||
            prior.filename != record.filename) {
            throw std::invalid_argument("Conflicting metadata for this file ID");
        }
        return record.file_id;
    }
    catalog.insertion_order.push_back(record.file_id);
    try {
        catalog.files.emplace(record.file_id, FileMetadata{record, count, {}, {}});
    } catch (...) {
        catalog.insertion_order.pop_back();
        throw;
    }
    return record.file_id;
}

bool set_chunk_hash(Catalog& catalog, const protocol::Digest& file_id,
                    std::uint32_t chunk_index, const protocol::Digest& chunk_hash) {
    auto& file = catalog.files.at(file_id);
    validate_chunk_index(file, chunk_index);
    const auto [entry, inserted] = file.chunk_hashes.emplace(chunk_index, chunk_hash);
    if (!inserted && entry->second != chunk_hash) {
        throw std::invalid_argument("Conflicting hash for this file chunk");
    }
    return inserted;
}

protocol::Digest register_file(Catalog& catalog, const std::filesystem::path& file_path,
                               std::uint32_t chunk_size) {
    const auto file_id = chunk_store::get_file_id(file_path);
    return add_file(catalog, {file_id, std::filesystem::file_size(file_path), chunk_size,
                              file_path.filename().u8string()});
}

std::vector<protocol::Digest> merge_file_list(Catalog& catalog, const protocol::FileList& records) {
    std::vector<protocol::Digest> merged;
    merged.reserve(records.size());
    for (const auto& record : records) {
        merged.push_back(add_file(catalog, record));
    }
    return merged;
}

protocol::FileList file_list_records(const Catalog& catalog) {
    protocol::FileList records;
    records.reserve(catalog.files.size());
    for (const auto& entry : catalog.files) {
        records.push_back(entry.second.record);
    }
    return records;
}

bool add_chunk_owner(Catalog& catalog, const protocol::Digest& file_id,
                     std::uint32_t chunk_index, std::uint16_t peer_id) {
    auto& file = catalog.files.at(file_id);
    if (peer_id == 0 || peer_id > max_peer_id) {
        throw std::invalid_argument("Peer ID must be between 1 and 65534");
    }
    validate_chunk_index(file, chunk_index);
    return file.chunk_owners[chunk_index].insert(peer_id).second;
}

bool remove_chunk_owner(Catalog& catalog, const protocol::Digest& file_id,
                        std::uint32_t chunk_index, std::uint16_t peer_id) {
    const auto file = catalog.files.find(file_id);
    if (file == catalog.files.end()) {
        return false;
    }
    auto& chunks = file->second.chunk_owners;
    const auto chunk = chunks.find(chunk_index);
    if (chunk == chunks.end() || chunk->second.erase(peer_id) == 0) {
        return false;
    }
    if (chunk->second.empty()) {
        chunks.erase(chunk);
    }
    return true;
}

PeerIds get_chunk_owners(const Catalog& catalog, const protocol::Digest& file_id,
                        std::uint32_t chunk_index) {
    const auto& file = catalog.files.at(file_id);
    validate_chunk_index(file, chunk_index);
    return owners_for(file, chunk_index);
}

std::vector<protocol::ChunkRef> remove_peer(Catalog& catalog, std::uint16_t peer_id) {
    std::vector<protocol::ChunkRef> orphaned;
    for (const auto& file_id : catalog.insertion_order) {
        auto& chunks = catalog.files.at(file_id).chunk_owners;
        for (auto chunk = chunks.begin(); chunk != chunks.end();) {
            auto& owners = chunk->second;
            if (owners.count(peer_id) == 1 && owners.size() == 1) {
                orphaned.push_back({file_id, chunk->first});
                chunk = chunks.erase(chunk);
            } else {
                owners.erase(peer_id);
                ++chunk;
            }
        }
    }
    return orphaned;
}

std::vector<UnderReplicatedChunk> under_replicated_chunks(const Catalog& catalog,
                                                         std::size_t minimum_replicas) {
    if (minimum_replicas == 0) {
        throw std::invalid_argument("Minimum replicas must be at least one");
    }
    std::vector<UnderReplicatedChunk> result;
    for (const auto& file_id : catalog.insertion_order) {
        const auto& file = catalog.files.at(file_id);
        for (std::uint64_t index = 0; index < file.chunk_count; ++index) {
            const auto chunk_index = static_cast<std::uint32_t>(index);
            const auto owners = file.chunk_owners.find(chunk_index);
            if (owners == file.chunk_owners.end()) {
                result.push_back({{file_id, chunk_index}, {}});
            } else if (owners->second.size() < minimum_replicas) {
                result.push_back({{file_id, chunk_index},
                                  PeerIds(owners->second.begin(), owners->second.end())});
            }
        }
    }
    return result;
}

} // namespace p2p::file_catalog
