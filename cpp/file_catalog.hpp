#ifndef P2P_FILE_CATALOG_HPP
#define P2P_FILE_CATALOG_HPP

#include "protocol_design.hpp"

#include <filesystem>
#include <map>
#include <set>

namespace p2p::file_catalog {

inline constexpr std::uint16_t max_peer_id = 65534;
inline constexpr std::uint64_t max_chunk_count = std::uint64_t{1} << 32;

using PeerIds = std::vector<std::uint16_t>;

struct FileMetadata {
    protocol::FileRecord record;
    std::uint64_t chunk_count;
    std::map<std::uint32_t, protocol::Digest> chunk_hashes;
    // Missing entries represent chunks with no known owners.
    std::map<std::uint32_t, std::set<std::uint16_t>> chunk_owners;
};

struct Catalog {
    std::map<protocol::Digest, FileMetadata> files;
    std::vector<protocol::Digest> insertion_order;
};

struct UnderReplicatedChunk {
    protocol::ChunkRef chunk;
    PeerIds owners;
};

Catalog create_catalog();
std::uint64_t get_chunk_count(std::uint64_t file_size, std::uint32_t chunk_size);
protocol::Digest add_file(Catalog& catalog, const protocol::FileRecord& record);
bool set_chunk_hash(Catalog& catalog, const protocol::Digest& file_id,
                    std::uint32_t chunk_index, const protocol::Digest& chunk_hash);
protocol::Digest register_file(Catalog& catalog, const std::filesystem::path& file_path,
                               std::uint32_t chunk_size);
std::vector<protocol::Digest> merge_file_list(Catalog& catalog, const protocol::FileList& records);
protocol::FileList file_list_records(const Catalog& catalog);
bool add_chunk_owner(Catalog& catalog, const protocol::Digest& file_id,
                     std::uint32_t chunk_index, std::uint16_t peer_id);
bool remove_chunk_owner(Catalog& catalog, const protocol::Digest& file_id,
                        std::uint32_t chunk_index, std::uint16_t peer_id);
PeerIds get_chunk_owners(const Catalog& catalog, const protocol::Digest& file_id,
                        std::uint32_t chunk_index);
std::vector<protocol::ChunkRef> remove_peer(Catalog& catalog, std::uint16_t peer_id);
std::vector<UnderReplicatedChunk> under_replicated_chunks(const Catalog& catalog,
                                                         std::size_t minimum_replicas = 2);

} // namespace p2p::file_catalog

#endif
