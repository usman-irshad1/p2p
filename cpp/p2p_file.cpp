#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include "protocol_design.hpp"
#include "peer_files.hpp"
#include "peer_diagnostics.hpp"

#include <atomic>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <fcntl.h>
#include <iostream>
#include <io.h>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>

namespace {

namespace wire = p2p::protocol;
namespace files = p2p::peer_files;
namespace diag = p2p::peer_diagnostics;
namespace timing = p2p::peer_timing;
using wire::PacketType;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr auto heartbeat_interval = 2s;
constexpr auto peer_timeout = 6s;
constexpr auto join_interval = 1s;
constexpr unsigned join_attempts = 6;
constexpr std::size_t max_snapshot_peers = (wire::max_datagram_size - wire::header_size - 2) / 8;
constexpr std::uint16_t max_peer_id = 65534;
constexpr auto max_packet_sequence = std::numeric_limits<std::uint16_t>::max();
constexpr std::size_t chat_window_size = 8;
using timing::Seconds;
std::atomic<bool> stopping{false};

struct Winsock {
    Winsock() {
        WSADATA data{};
        const auto error = WSAStartup(MAKEWORD(2, 2), &data);
        if (error != 0) {
            throw std::system_error(error, std::system_category(), "WSAStartup");
        }
    }
    ~Winsock() { WSACleanup(); }
    Winsock(const Winsock&) = delete;
    Winsock& operator=(const Winsock&) = delete;
};

struct UdpSocket {
    SOCKET handle = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    UdpSocket() {
        if (handle == INVALID_SOCKET) {
            throw std::system_error(WSAGetLastError(), std::system_category(), "socket");
        }
    }
    ~UdpSocket() { closesocket(handle); }
    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;
};

struct PendingChat {
    wire::Bytes datagram;
    Clock::time_point sent_at;
    Seconds timeout;
    bool retransmitted = false;
};

struct OutgoingChat {
    std::deque<std::string> queued;
    std::map<std::uint16_t, PendingChat> pending;
    std::uint32_t session = 0;
    std::uint32_t next_sequence = 1;
};

struct IncomingChat {
    std::uint32_t session = 0;
    std::uint32_t next_sequence = 1;
    std::set<std::uint32_t> retired_sessions;
};

struct Peer {
    sockaddr_in address;
    Clock::time_point last_seen;
    unsigned view_mismatches = 0;
    OutgoingChat chat;
};

struct Membership {
    SOCKET socket;
    sockaddr_in advertised;
    std::uint16_t id = 0;
    std::map<std::uint16_t, Peer> peers;
    // Keep receive history across a timeout. The remote sender may keep its session.
    std::map<std::uint16_t, IncomingChat> incoming_chat;
    files::State file_state;
    std::mt19937 rng{std::random_device{}()};
};

struct TerminalInput {
    std::mutex mutex;
    std::deque<std::string> lines;
};

struct Options {
    std::uint16_t port = 0;
    std::string bootstrap;
    std::string ip;
    bool selftest = false;
};

BOOL WINAPI console_control(DWORD event) {
    if (event == CTRL_C_EVENT || event == CTRL_BREAK_EVENT) {
        stopping.store(true);
        return TRUE;
    }
    return FALSE;
}

std::uint16_t parse_port(std::string_view text) {
    std::uint16_t port = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), port);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() || port == 0) {
        throw std::invalid_argument("UDP port must be between 1 and 65535");
    }
    return port;
}

Options parse_options(int argc, char** argv) {
    constexpr auto usage = "Usage: p2p_file PORT [HOST:PORT] [--ip ADDRESS] [--selftest]";
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--selftest" && !options.selftest) {
            options.selftest = true;
        } else if (argument == "--ip" && options.ip.empty() && i + 1 < argc) {
            options.ip = argv[++i];
            if (options.ip.empty()) {
                throw std::invalid_argument("--ip requires an IPv4 address");
            }
        } else if (argument.find(':') != std::string::npos && options.bootstrap.empty()) {
            options.bootstrap = argument;
        } else if (options.port == 0 && !argument.empty() && argument.front() != '-') {
            options.port = parse_port(argument);
        } else {
            throw std::invalid_argument(usage);
        }
    }
    if (options.port == 0 && (!options.selftest || !options.bootstrap.empty() || !options.ip.empty())) {
        throw std::invalid_argument(usage);
    }
    return options;
}

sockaddr_in make_address(std::uint32_t ipv4, std::uint16_t port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(ipv4);
    address.sin_port = htons(port);
    return address;
}

sockaddr_in resolve_bootstrap(const std::string& endpoint) {
    const auto split = endpoint.rfind(':');
    const auto host = endpoint.substr(0, split);
    const auto port = parse_port(std::string_view(endpoint).substr(split + 1));
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;
    addrinfo* results = nullptr;
    if (host.empty() || getaddrinfo(host.c_str(), nullptr, &hints, &results) != 0) {
        throw std::invalid_argument("Could not resolve bootstrap IPv4 address");
    }
    auto address = *reinterpret_cast<const sockaddr_in*>(results->ai_addr);
    freeaddrinfo(results);
    address.sin_port = htons(port);
    return address;
}

sockaddr_in advertise_address(const Options& options, const sockaddr_in& bootstrap) {
    auto address = make_address(INADDR_LOOPBACK, options.port);
    if (!options.ip.empty()) {
        if (inet_pton(AF_INET, options.ip.c_str(), &address.sin_addr) != 1) {
            throw std::invalid_argument("--ip requires an IPv4 address");
        }
    } else if (bootstrap.sin_family == AF_INET) {
        const UdpSocket probe;
        if (connect(probe.handle, reinterpret_cast<const sockaddr*>(&bootstrap), sizeof(bootstrap)) == 0) {
            sockaddr_in route{};
            int length = sizeof(route);
            if (getsockname(probe.handle, reinterpret_cast<sockaddr*>(&route), &length) == 0) {
                address.sin_addr = route.sin_addr;
            }
        }
    }
    return address;
}

bool same_address(const sockaddr_in& a, const sockaddr_in& b) {
    return a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port;
}

wire::PeerRecord peer_record(std::uint16_t id, const sockaddr_in& address) {
    const auto ip = ntohl(address.sin_addr.s_addr);
    return {id, {static_cast<std::uint8_t>(ip >> 24), static_cast<std::uint8_t>(ip >> 16),
                 static_cast<std::uint8_t>(ip >> 8), static_cast<std::uint8_t>(ip)},
            ntohs(address.sin_port)};
}

sockaddr_in record_address(const wire::PeerRecord& record) {
    std::uint32_t ip = 0;
    for (const auto octet : record.ip) {
        ip = (ip << 8) | octet;
    }
    return make_address(ip, record.port);
}

void send_bytes(SOCKET socket, const sockaddr_in& address, const wire::Bytes& bytes) {
    if (sendto(socket, reinterpret_cast<const char*>(bytes.data()),
               static_cast<int>(bytes.size()), 0, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) == SOCKET_ERROR) {
        std::cerr << "UDP send failed with Winsock error " << WSAGetLastError() << '\n';
    }
}

std::string_view outgoing_drop_name(PacketType type) {
    switch (type) {
    case PacketType::join: return "JOIN";
    case PacketType::join_ack: return "JOIN_ACK";
    case PacketType::heartbeat: return "HEARTBEAT";
    case PacketType::chunk_request: return "CHUNK_REQUEST";
    case PacketType::chunk_ack: return "CHUNK_ACK";
    case PacketType::file_list_ack: return "FILE_LIST_ACK";
    case PacketType::chunk_hash_ack: return "CHUNK_HASH_ACK";
    case PacketType::chunk_have_ack: return "CHUNK_HAVE_ACK";
    default: return {};
    }
}

void send_packet(const Membership& state, PacketType type, std::uint16_t destination_id,
                 const sockaddr_in& address, const wire::Payload& payload = {}) {
    const auto drop_name = outgoing_drop_name(type);
    if (!drop_name.empty() && diag::drop_once(drop_name)) {
        return;
    }
    if (!drop_name.empty()) {
        diag::trace_recovery(drop_name);
    }
    send_bytes(state.socket, address, wire::make_datagram({state.id, destination_id, type}, payload));
}

files::Send file_sender(const Membership& state) {
    return [&state](std::uint16_t peer, PacketType type, const wire::Payload& payload) {
        const auto found = state.peers.find(peer);
        if (found != state.peers.end()) {
            send_packet(state, type, peer, found->second.address, payload);
        }
    };
}

std::uint16_t assign_id(Membership& state) {
    const auto first = std::uniform_int_distribution<unsigned>{1, max_peer_id}(state.rng);
    for (unsigned step = 0; step < max_peer_id; ++step) {
        const auto candidate = static_cast<std::uint16_t>((first - 1 + step) % max_peer_id + 1);
        if (candidate != state.id && state.peers.count(candidate) == 0) {
            return candidate;
        }
    }
    return 0;
}

bool add_peer(Membership& state, std::uint16_t id, const sockaddr_in& address, Clock::time_point now) {
    if (id == 0 || id > max_peer_id || id == state.id || address.sin_port == 0) {
        return false;
    }
    if (!state.peers.emplace(id, Peer{address, now, 0, {}}).second) {
        return false;
    }
    std::cout << "Added peer " << id << " on UDP port " << ntohs(address.sin_port) << '\n';
    files::peer_added(state.file_state, id, file_sender(state));
    return true;
}

void enqueue_line(TerminalInput& input, std::string text) {
    std::lock_guard<std::mutex> lock(input.mutex);
    input.lines.push_back(std::move(text));
}

void read_terminal(std::shared_ptr<TerminalInput> input) {
    DWORD mode = 0;
    if (GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &mode) &&
        _setmode(_fileno(stdin), _O_U16TEXT) != -1) {
        std::wstring line;
        while (std::getline(std::wcin, line)) {
            const auto length = WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, line.data(),
                static_cast<int>(line.size()), nullptr, 0, nullptr, nullptr);
            if (length <= 0) {
                continue;
            }
            std::string text(static_cast<std::size_t>(length), '\0');
            WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, line.data(),
                static_cast<int>(line.size()), text.data(), length, nullptr, nullptr);
            enqueue_line(*input, std::move(text));
        }
    } else {
        std::string line;
        while (std::getline(std::cin, line)) {
            enqueue_line(*input, std::move(line));
        }
    }
}

void queue_chat_lines(Membership& state, TerminalInput& input) {
    std::deque<std::string> lines;
    {
        std::lock_guard<std::mutex> lock(input.mutex);
        lines.swap(input.lines);
    }
    for (const auto& text : lines) {
        if (text == "/quit") {
            stopping.store(true);
            return;
        }
        if (text.empty()) {
            continue;
        }
        try {
            if (files::command(state.file_state, text, file_sender(state))) {
                continue;
            }
            wire::encode_payload(PacketType::chat, wire::Chat{1, 1, text});
        } catch (const std::exception& error) {
            std::cerr << "Cannot process input: " << error.what() << '\n';
            continue;
        }
        if (state.peers.empty()) {
            std::cout << "No active peers to send the chat to.\n";
        }
        for (auto& entry : state.peers) {
            entry.second.chat.queued.push_back(text);
        }
    }
}

void handle_chat_ack(OutgoingChat& chat, timing::Rtt& rtt, std::uint16_t sequence, Clock::time_point now) {
    const auto pending = chat.pending.find(sequence);
    if (pending == chat.pending.end()) {
        return;
    }
    if (!pending->second.retransmitted) {
        timing::observe(rtt, Seconds(now - pending->second.sent_at));
    }
    chat.pending.erase(pending);
}

void handle_chat(Membership& state, const wire::Header& header, const wire::Chat& chat,
                 const sockaddr_in& address) {
    // Both counters start at one and advance together in version 2.
    if (chat.chat_sequence != header.seq_no) {
        return;
    }
    auto& incoming = state.incoming_chat[header.source_id];
    if (chat.session_id != incoming.session) {
        if (header.seq_no != 1 || incoming.retired_sessions.count(chat.session_id) != 0) {
            return;
        }
        if (incoming.session != 0) {
            incoming.retired_sessions.insert(incoming.session);
        }
        incoming.session = chat.session_id;
        incoming.next_sequence = 1;
    }
    if (header.seq_no > incoming.next_sequence) {
        return;
    }
    const bool accepted = header.seq_no == incoming.next_sequence;
    if (!accepted || !diag::drop_once("CHAT_ACK_SEND")) {
        send_bytes(state.socket, address,
                   wire::make_ack_datagram(state.id, header.source_id, header.seq_no));
    }
    if (!accepted) {
        diag::trace("P2P_TEST_CHAT_DUPLICATE_ACK");
    }
    if (accepted) {
        ++incoming.next_sequence;
        std::cout << "Chat from peer " << header.source_id << " (sequence "
                  << chat.chat_sequence << "): " << chat.text << '\n';
    }
}

void send_chat_cycle(Membership& state, Clock::time_point now) {
    for (auto& [id, peer] : state.peers) {
        auto& chat = peer.chat;
        for (auto& entry : chat.pending) {
            auto& pending = entry.second;
            if (now - pending.sent_at >= pending.timeout) {
                pending.sent_at = now;
                pending.retransmitted = true;
                pending.timeout = std::min(timing::max_rto, pending.timeout * 2);
                diag::trace("P2P_TEST_RETRANSMIT:CHAT:", id, ":", entry.first);
                send_bytes(state.socket, peer.address, pending.datagram);
            }
        }
        while (!chat.queued.empty() && chat.pending.size() < chat_window_size) {
            if (chat.next_sequence > max_packet_sequence && !chat.pending.empty()) {
                break;
            }
            if (chat.session == 0 || chat.next_sequence > max_packet_sequence) {
                const auto previous = chat.session;
                std::uniform_int_distribution<std::uint32_t> sessions(
                    1, std::numeric_limits<std::uint32_t>::max());
                do {
                    chat.session = sessions(state.rng);
                } while (chat.session == previous);
                chat.next_sequence = 1;
            }
            const auto sequence = static_cast<std::uint16_t>(chat.next_sequence);
            wire::Header header{state.id, id, PacketType::chat};
            header.seq_no = sequence;
            auto datagram = wire::make_datagram(header, wire::Chat{chat.session, sequence, chat.queued.front()});
            const auto pending = chat.pending.emplace(sequence, PendingChat{
                std::move(datagram), now, state.file_state.peer_rtts[id].timeout
            }).first;
            chat.queued.pop_front();
            ++chat.next_sequence;
            send_bytes(state.socket, peer.address, pending->second.datagram);
        }
    }
}

void report_abandoned_chat(std::uint16_t id, const OutgoingChat& chat) {
    if (!chat.queued.empty() || !chat.pending.empty()) {
        std::cout << "Chat delivery to peer " << id << " failed; peer was removed\n";
    }
}

wire::PeerList peer_snapshot(const Membership& state, std::uint16_t excluded) {
    wire::PeerList records{peer_record(state.id, state.advertised)};
    for (const auto& [id, peer] : state.peers) {
        if (records.size() == max_snapshot_peers) {
            break;
        }
        if (id != excluded) {
            records.push_back(peer_record(id, peer.address));
        }
    }
    return records;
}

void merge_snapshot(Membership& state, const wire::PeerList& records, std::uint16_t sender,
                    const sockaddr_in& address, Clock::time_point now) {
    for (const auto& record : records) {
        add_peer(state, record.peer_id,
                 record.peer_id == sender ? address : record_address(record), now);
    }
}

void crc_byte(std::uint32_t& crc, std::uint8_t byte) {
    crc ^= byte;
    for (unsigned i = 0; i < 8; ++i) {
        crc = (crc >> 1) ^ ((crc & 1) != 0 ? 0xedb88320u : 0u);
    }
}

wire::Heartbeat membership_view(const Membership& state) {
    std::uint32_t crc = 0xffffffffu;
    const auto append = [&crc](std::uint16_t id) {
        crc_byte(crc, static_cast<std::uint8_t>(id >> 8));
        crc_byte(crc, static_cast<std::uint8_t>(id));
    };
    const auto after_self = state.peers.lower_bound(state.id);
    for (auto it = state.peers.begin(); it != after_self; ++it) {
        append(it->first);
    }
    append(state.id);
    for (auto it = after_self; it != state.peers.end(); ++it) {
        append(it->first);
    }
    return {static_cast<std::uint16_t>(state.peers.size() + 1), ~crc};
}

void handle_join(Membership& state, const sockaddr_in& address, Clock::time_point now) {
    for (const auto& [id, peer] : state.peers) {
        if (same_address(peer.address, address)) {
            send_packet(state, PacketType::join_ack, id, address, peer_snapshot(state, id));
            return;
        }
    }
    const auto id = assign_id(state);
    if (!add_peer(state, id, address, now)) {
        return;
    }
    send_packet(state, PacketType::join_ack, id, address, peer_snapshot(state, id));
    for (const auto& [known_id, peer] : state.peers) {
        if (known_id != id) {
            send_packet(state, PacketType::new_peer, known_id, peer.address, peer_record(id, address));
        }
    }
}

void handle_heartbeat(Membership& state, std::uint16_t sender, const sockaddr_in& address,
                      const wire::Heartbeat& heartbeat, Clock::time_point now) {
    add_peer(state, sender, address, now);
    const auto peer = state.peers.find(sender);
    if (peer == state.peers.end() || !same_address(peer->second.address, address)) {
        return;
    }
    peer->second.last_seen = now;
    const auto local = membership_view(state);
    if (local.peer_count == heartbeat.peer_count && local.view_hash == heartbeat.view_hash) {
        peer->second.view_mismatches = 0;
    } else if (++peer->second.view_mismatches == 2) {
        send_packet(state, PacketType::peer_list_req, sender, address);
        peer->second.view_mismatches = 0;
    }
}

void handle_packet(Membership& state, const wire::Datagram& packet, const sockaddr_in& address,
                   const sockaddr_in& bootstrap, Clock::time_point now) {
    const auto& header = packet.header;
    if (state.id == 0) {
        if (header.type == PacketType::join_ack && header.source_id <= max_peer_id &&
            header.source_id != header.destination_id && same_address(address, bootstrap)) {
            state.id = header.destination_id;
            state.file_state.self = state.id;
            diag::trace("P2P_TEST_ASSIGNED_ID:", state.id);
            std::cout << "Joined as peer " << state.id << '\n';
            merge_snapshot(state, std::get<wire::PeerList>(packet.payload), header.source_id, address, now);
        }
        return;
    }
    if (header.type == PacketType::join) {
        handle_join(state, address, now);
        return;
    }
    if (header.destination_id != state.id) {
        return;
    }
    const auto sender = header.source_id;
    if (header.type == PacketType::heartbeat) {
        handle_heartbeat(state, sender, address, std::get<wire::Heartbeat>(packet.payload), now);
        return;
    }
    const auto peer = state.peers.find(sender);
    if (peer == state.peers.end() || !same_address(peer->second.address, address)) {
        return;
    }
    switch (header.type) {
    case PacketType::chat:
        if (!diag::drop_once("CHAT")) {
            handle_chat(state, header, std::get<wire::Chat>(packet.payload), address);
        }
        break;
    case PacketType::ack:
        if (!diag::drop_once("ACK")) {
            handle_chat_ack(peer->second.chat, state.file_state.peer_rtts[sender], header.ack_no, now);
        }
        break;
    case PacketType::peer_list_req:
        send_packet(state, PacketType::join_ack, sender, address, peer_snapshot(state, 0));
        break;
    case PacketType::join_ack:
        peer->second.last_seen = now;
        merge_snapshot(state, std::get<wire::PeerList>(packet.payload), sender, address, now);
        break;
    case PacketType::new_peer: {
        peer->second.last_seen = now;
        const auto& record = std::get<wire::PeerRecord>(packet.payload);
        add_peer(state, record.peer_id, record_address(record), now);
        break;
    }
    case PacketType::leave:
        report_abandoned_chat(sender, peer->second.chat);
        state.peers.erase(peer);
        files::peer_removed(state.file_state, sender);
        std::cout << "Peer " << sender << " left\n";
        break;
    default:
        files::handle(state.file_state, packet, file_sender(state));
        break;
    }
}

void receive_packet(Membership& state, const sockaddr_in& bootstrap) {
    fd_set readers;
    FD_ZERO(&readers);
    FD_SET(state.socket, &readers);
    timeval timeout{0, state.file_state.upload ? 5000L : 50000L};
    const auto ready = select(0, &readers, nullptr, nullptr, &timeout);
    if (ready == SOCKET_ERROR) {
        throw std::system_error(WSAGetLastError(), std::system_category(), "select");
    }
    if (ready == 0) {
        return;
    }
    wire::Bytes bytes(wire::max_datagram_size);
    sockaddr_in sender{};
    int sender_size = sizeof(sender);
    const auto length = recvfrom(state.socket, reinterpret_cast<char*>(bytes.data()),
                                 static_cast<int>(bytes.size()), 0,
                                 reinterpret_cast<sockaddr*>(&sender), &sender_size);
    if (length == SOCKET_ERROR) {
        const auto error = WSAGetLastError();
        if (error == WSAEMSGSIZE || error == WSAECONNRESET) {
            return;
        }
        throw std::system_error(error, std::system_category(), "recvfrom");
    }
    bytes.resize(static_cast<std::size_t>(length));
    try {
        handle_packet(state, wire::check_datagram(bytes), sender, bootstrap, Clock::now());
    } catch (const std::invalid_argument&) {
        // A malformed UDP datagram does not change membership.
    } catch (const std::filesystem::filesystem_error& error) {
        std::cerr << "File operation failed: " << error.what() << '\n';
    }
}

void heartbeat_cycle(Membership& state, Clock::time_point now) {
    for (auto peer = state.peers.begin(); peer != state.peers.end();) {
        if (now - peer->second.last_seen > peer_timeout) {
            report_abandoned_chat(peer->first, peer->second.chat);
            std::cout << "Peer " << peer->first << " timed out and was removed\n";
            files::peer_removed(state.file_state, peer->first);
            peer = state.peers.erase(peer);
        } else {
            ++peer;
        }
    }
    const auto view = membership_view(state);
    for (const auto& [id, peer] : state.peers) {
        send_packet(state, PacketType::heartbeat, id, peer.address, view);
    }
}

sockaddr_in bind_test_receiver(SOCKET socket) {
    auto address = make_address(INADDR_LOOPBACK, 0);
    int length = sizeof(address);
    if (bind(socket, reinterpret_cast<const sockaddr*>(&address), length) == SOCKET_ERROR ||
        getsockname(socket, reinterpret_cast<sockaddr*>(&address), &length) == SOCKET_ERROR) {
        throw std::system_error(WSAGetLastError(), std::system_category(), "bind self-test receiver");
    }
    const DWORD timeout = 2000;
    if (setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO,
                   reinterpret_cast<const char*>(&timeout), sizeof(timeout)) == SOCKET_ERROR) {
        throw std::system_error(WSAGetLastError(), std::system_category(), "set self-test timeout");
    }
    return address;
}

void require_test(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(std::string("Self-test failed: ") + message);
    }
}

void run_selftest() {
    const Winsock winsock;
    const UdpSocket outbound;
    const UdpSocket first;
    const UdpSocket second;
    const auto first_address = bind_test_receiver(first.handle);
    const auto second_address = bind_test_receiver(second.handle);
    Membership state{outbound.handle, make_address(INADDR_LOOPBACK, 0), 65000, {}, {}, {}};
    state.file_state.self = state.id;
    const auto now = Clock::now();
    require_test(add_peer(state, 65001, first_address, now), "first peer insertion");
    const auto snapshot = peer_snapshot(state, 0);
    require_test(add_peer(state, 65002, second_address, now), "second peer insertion");
    require_test(!add_peer(state, 65001, second_address, now), "duplicate peer ID rejection");
    require_test(snapshot.size() == 2 && snapshot.back().peer_id == 65001, "snapshot is independent");
    TerminalInput input;
    enqueue_line(input, "rule-1-routing-test");
    queue_chat_lines(state, input);
    send_chat_cycle(state, now);
    const auto verify_receiver = [&state](SOCKET socket, std::uint16_t recipient) {
        wire::Bytes bytes(wire::max_datagram_size);
        const auto size = recv(socket, reinterpret_cast<char*>(bytes.data()), static_cast<int>(bytes.size()), 0);
        require_test(size > 0, "chat arrives on its recipient socket");
        bytes.resize(static_cast<std::size_t>(size));
        const auto packet = wire::check_datagram(bytes);
        require_test(packet.header.type == PacketType::chat && packet.header.source_id == state.id &&
                     packet.header.destination_id == recipient && packet.header.seq_no == 1 &&
                     std::get<wire::Chat>(packet.payload).text == "rule-1-routing-test",
                     "version 2 CHAT is routed correctly");
    };
    verify_receiver(first.handle, 65001);
    verify_receiver(second.handle, 65002);
    wire::Header ack{65001, state.id, PacketType::ack};
    ack.ack_no = 1;
    handle_packet(state, {ack, {}}, second_address, {}, now + 100ms);
    require_test(state.peers.at(65001).chat.pending.count(1) == 1, "wrong-address ACK is ignored");
    handle_packet(state, {ack, {}}, first_address, {}, now + 100ms);
    require_test(state.peers.at(65001).chat.pending.empty() &&
                 state.file_state.peer_rtts.at(65001).smoothed == Seconds(0.1), "exact ACK samples RTT");
    handle_packet(state, {{65001, state.id, PacketType::leave}, {}}, second_address, {}, now);
    require_test(state.peers.count(65001) == 1, "wrong-address LEAVE is ignored");
    handle_packet(state, {{65001, state.id, PacketType::leave}, {}}, first_address, {}, now);
    handle_packet(state, {{65002, state.id, PacketType::leave}, {}}, second_address, {}, now);
    require_test(state.peers.empty(), "both peers removed");
    std::cout << "Peer helper tests passed.\n";
}

void run(const Options& options) {
    const Winsock winsock;
    const auto bootstrap = options.bootstrap.empty() ? sockaddr_in{} : resolve_bootstrap(options.bootstrap);
    const UdpSocket udp;
    const auto local = make_address(INADDR_ANY, options.port);
    if (bind(udp.handle, reinterpret_cast<const sockaddr*>(&local), sizeof(local)) == SOCKET_ERROR) {
        throw std::system_error(WSAGetLastError(), std::system_category(), "bind");
    }
    const int receive_buffer = 4 * 1024 * 1024;
    setsockopt(udp.handle, SOL_SOCKET, SO_RCVBUF,
               reinterpret_cast<const char*>(&receive_buffer), sizeof(receive_buffer));
    Membership state{udp.handle, advertise_address(options, bootstrap), 0, {}, {}, {}};
    const auto* storage_root = _wgetenv(L"P2P_STORE_DIR");
    state.file_state.storage = std::filesystem::path(storage_root ? storage_root : L"peer_chunks") /
                               std::to_string(options.port);
    if (options.bootstrap.empty()) {
        state.id = assign_id(state);
        state.file_state.self = state.id;
        diag::trace("P2P_TEST_ASSIGNED_ID:", state.id);
        std::cout << "Started as the first peer with ID " << state.id << '\n';
    }
    std::cout << "Peer is running on port " << options.port << '\n';
    // This reader can stay blocked on stdin during shutdown. Its queue outlives run().
    const auto input = std::make_shared<TerminalInput>();
    std::thread(read_terminal, input).detach();
    auto next_join = Clock::now();
    auto next_heartbeat = next_join;
    unsigned attempts = 0;
    while (!stopping.load()) {
        const auto now = Clock::now();
        queue_chat_lines(state, *input);
        if (stopping.load()) {
            break;
        }
        if (state.id == 0 && now >= next_join) {
            if (attempts == join_attempts) {
                throw std::runtime_error("No JOIN_ACK from " + options.bootstrap);
            }
            send_packet(state, PacketType::join, 0, bootstrap);
            ++attempts;
            next_join = now + join_interval;
        }
        if (state.id != 0 && now >= next_heartbeat) {
            heartbeat_cycle(state, now);
            next_heartbeat = now + heartbeat_interval;
        }
        send_chat_cycle(state, now);
        try {
            files::tick(state.file_state, file_sender(state), now);
        } catch (const std::filesystem::filesystem_error& error) {
            std::cerr << "File operation failed: " << error.what() << '\n';
        }
        receive_packet(state, bootstrap);
    }
    for (const auto& [id, peer] : state.peers) {
        send_packet(state, PacketType::leave, id, peer.address);
    }
}

} // namespace

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    std::cout << std::unitbuf;
    if (!SetConsoleCtrlHandler(console_control, TRUE)) {
        std::cerr << "Could not register the console shutdown handler\n";
        return 1;
    }
    try {
        const auto options = parse_options(argc, argv);
        if (options.selftest) {
            run_selftest();
        }
        if (options.port != 0) {
            run(options);
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
