#ifndef P2P_PEER_FILES_INTERNAL_HPP
#define P2P_PEER_FILES_INTERNAL_HPP

#include "peer_files.hpp"

namespace p2p::peer_files::detail {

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
