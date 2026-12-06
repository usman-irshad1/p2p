#ifndef P2P_PEER_FILES_HPP
#define P2P_PEER_FILES_HPP

#include "peer_timing.hpp"
#include "protocol_design.hpp"

#include <filesystem>
#include <functional>
#include <memory>

namespace p2p::peer_files {

using Clock = std::chrono::steady_clock;
using protocol::PeerId;
using Send = std::function<void(PeerId, protocol::PacketType, const protocol::Payload&)>;

namespace detail {
struct FileSharingState;
}

class FileSharing {
public:
    explicit FileSharing(std::filesystem::path storage = {});
    ~FileSharing();

    FileSharing(const FileSharing&) = delete;
    FileSharing& operator=(const FileSharing&) = delete;

    void set_local_id(PeerId id);
    void peer_added(PeerId id, const Send& send);
    void peer_removed(PeerId id);
    void receive(const protocol::Datagram& packet, const Send& send);
    void tick(const Send& send, Clock::time_point now);
    bool command(const std::string& line, const Send& send);

    bool upload_active() const;
    peer_timing::Seconds peer_timeout(PeerId id) const;
    void record_round_trip(PeerId id, Clock::duration elapsed);

private:
    std::unique_ptr<detail::FileSharingState> state_;
};

} // namespace p2p::peer_files

#endif
