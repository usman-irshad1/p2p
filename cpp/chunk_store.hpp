#ifndef P2P_CHUNK_STORE_HPP
#define P2P_CHUNK_STORE_HPP

#include "protocol_design.hpp"

#include <filesystem>

namespace p2p::chunk_store {

protocol::Digest get_file_id(const std::filesystem::path& path);
protocol::Digest hash_bytes(const protocol::Bytes& bytes);

std::filesystem::path get_chunk_path(const std::filesystem::path& storage_dir,
                                     const protocol::Digest& file_id, std::uint32_t chunk_index);
std::filesystem::path store_chunk(const std::filesystem::path& storage_dir,
                                  const protocol::Digest& file_id, std::uint32_t chunk_index,
                                  const protocol::Bytes& chunk_data);
protocol::Bytes load_chunk(const std::filesystem::path& storage_dir,
                           const protocol::Digest& file_id, std::uint32_t chunk_index);
bool has_chunk(const std::filesystem::path& storage_dir,
               const protocol::Digest& file_id, std::uint32_t chunk_index);
bool delete_chunk(const std::filesystem::path& storage_dir,
                  const protocol::Digest& file_id, std::uint32_t chunk_index);
std::vector<std::uint32_t> split_and_store_file(const std::filesystem::path& source_path,
                                               const std::filesystem::path& storage_dir,
                                               const protocol::Digest& file_id,
                                               std::uint32_t chunk_size);
std::filesystem::path assemble_file(const std::filesystem::path& storage_dir,
                                    const protocol::Digest& file_id, std::uint64_t chunk_count,
                                    const std::filesystem::path& destination_path);

} // namespace p2p::chunk_store

#endif
