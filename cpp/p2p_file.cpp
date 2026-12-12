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
#include <optional>
#include <random>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>

namespace {

using namespace std;

namespace fs = std::filesystem;


namespace wire = p2p::protocol;
namespace files = p2p::peer_files;
namespace diag = p2p::peer_diagnostics;
namespace timing = p2p::peer_timing;
using wire::PacketType;
using wire::PeerId;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr auto heartbeat_interval = 2s;
constexpr auto peer_timeout = 6s;
constexpr auto join_interval = 1s;
constexpr int join_attempts = 6;
constexpr size_t max_snapshot_peers = (wire::max_datagram_size - wire::header_size - 2) / 8;
constexpr PeerId max_peer_id = 65534;
constexpr auto max_packet_sequence = numeric_limits<uint16_t>::max();
constexpr size_t chat_window_size = 8;
using timing::Seconds;
atomic<bool> stopping{false};

class Winsock {
public:
    Winsock() {
        WSADATA data{};
        const auto error = WSAStartup(MAKEWORD(2, 2), &data);
        if (error != 0) {
            throw system_error(error, std::system_category(), "WSAStartup");
        }
    }
    ~Winsock() { WSACleanup(); }
    Winsock(const Winsock&) = delete;
    Winsock& operator=(const Winsock&) = delete;
};

class UdpSocket {
public:
    UdpSocket() {
        if (handle == INVALID_SOCKET) {
            throw system_error(WSAGetLastError(), std::system_category(), "socket");
        }
    }
    ~UdpSocket() { closesocket(handle); }
    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;

    SOCKET get() const { return handle; }

private:
    SOCKET handle = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
};

struct PendingChat {
    wire::Bytes datagram;
    Clock::time_point sent_at;
    Seconds timeout;
    bool retransmitted = false;
};

struct Membership;

class OutgoingChat {
public:
    void enqueue(string text) { queued.push_back(std::move(text)); }
    bool awaiting_ack(uint16_t sequence) const { return pending.count(sequence) != 0; }
    bool has_undelivered_messages() const { return !queued.empty() || !pending.empty(); }
    optional<Clock::duration> acknowledge(uint16_t sequence, Clock::time_point now);
    void send_due(Membership& state, PeerId recipient, const sockaddr_in& address,
                  Clock::time_point now);

private:
    deque<string> queued;
    map<uint16_t, PendingChat> pending;
    uint32_t session = 0;
    uint32_t next_sequence = 1;
};

class IncomingChat {
public:
    enum class Result { ignore, duplicate, accepted };

    Result accept(uint32_t session_id, uint16_t sequence) {
        if (session_id != session) {
            if (sequence != 1 || retired_sessions.count(session_id)) {
                return Result::ignore;
            }
            if (session != 0) {
                retired_sessions.insert(session);
            }
            session = session_id;
            next_sequence = 1;
        }
        if (sequence > next_sequence) {
            return Result::ignore;
        }
        if (sequence < next_sequence) {
            return Result::duplicate;
        }
        ++next_sequence;
        return Result::accepted;
    }

private:
    uint32_t session = 0;
    uint32_t next_sequence = 1;
    set<uint32_t> retired_sessions;
};

struct Peer {
    sockaddr_in address;
    Clock::time_point last_seen;
    int view_mismatches = 0;
    OutgoingChat chat;
};

struct Membership {
    SOCKET socket;
    sockaddr_in advertised;
    PeerId id = 0;
    map<PeerId, Peer> peers;
    // Keep receive history across a timeout. The remote sender may keep its session.
    map<PeerId, IncomingChat> incoming_chat;
    files::FileSharing file_sharing;
    map<string, set<PeerId>> chat_groups{};
    std::mt19937 rng{std::random_device{}()};
};

class TerminalInput {
public:
    void push(string line) {
        lock_guard<mutex> lock(mutex_);
        lines_.push_back(std::move(line));
    }

    deque<string> take_lines() {
        lock_guard<mutex> lock(mutex_);
        deque<string> lines;
        lines.swap(lines_);
        return lines;
    }

private:
    mutex mutex_;
    deque<string> lines_;
};

struct Options {
    uint16_t port = 0;
    string join_peer;
    string ip;
    bool selftest = false;
};

BOOL WINAPI console_control(DWORD event) {
    if (event == CTRL_C_EVENT || event == CTRL_BREAK_EVENT) {
        stopping.store(true);
        return TRUE;
    }
    return FALSE;
}

uint16_t parse_port(string_view text) {
    uint16_t port = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), port);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() || port == 0) {
        throw invalid_argument("UDP port must be between 1 and 65535");
    }
    return port;
}

Options parse_options(int argc, char** argv) {
    constexpr auto usage = "Usage: p2p_file PORT [HOST:PORT] [--ip ADDRESS] [--selftest]";
    Options options;
    for (int i = 1; i < argc; ++i) {
        const string argument = argv[i];
        if (argument == "--selftest" && !options.selftest) {
            options.selftest = true;
        } else if (argument == "--ip" && options.ip.empty() && i + 1 < argc) {
            options.ip = argv[++i];
            if (options.ip.empty()) {
                throw invalid_argument("--ip requires an IPv4 address");
            }
        } else if (argument.find(':') != string::npos && options.join_peer.empty()) {
            options.join_peer = argument;
        } else if (options.port == 0 && !argument.empty() && argument.front() != '-') {
            options.port = parse_port(argument);
        } else {
            throw invalid_argument(usage);
        }
    }
    if (options.port == 0 && (!options.selftest || !options.join_peer.empty() || !options.ip.empty())) {
        throw invalid_argument(usage);
    }
    return options;
}

sockaddr_in make_address(uint32_t ipv4, uint16_t port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(ipv4);
    address.sin_port = htons(port);
    return address;
}

sockaddr_in resolve_join_peer(const string& endpoint) {
    const auto split = endpoint.rfind(':');
    const auto host = endpoint.substr(0, split);
    const auto port = parse_port(string_view(endpoint).substr(split + 1));
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;
    addrinfo* results = nullptr;
    if (host.empty() || getaddrinfo(host.c_str(), nullptr, &hints, &results) != 0) {
        throw invalid_argument("Could not resolve join peer IPv4 address");
    }
    auto address = *reinterpret_cast<const sockaddr_in*>(results->ai_addr);
    freeaddrinfo(results);
    address.sin_port = htons(port);
    return address;
}

sockaddr_in advertise_address(const Options& options, const sockaddr_in& join_endpoint) {
    auto address = make_address(INADDR_LOOPBACK, options.port);
    if (!options.ip.empty()) {
        if (inet_pton(AF_INET, options.ip.c_str(), &address.sin_addr) != 1) {
            throw invalid_argument("--ip requires an IPv4 address");
        }
    } else if (join_endpoint.sin_family == AF_INET) {
        const UdpSocket probe;
        if (connect(probe.get(), reinterpret_cast<const sockaddr*>(&join_endpoint), sizeof(join_endpoint)) == 0) {
            sockaddr_in route{};
            int length = sizeof(route);
            if (getsockname(probe.get(), reinterpret_cast<sockaddr*>(&route), &length) == 0) {
                address.sin_addr = route.sin_addr;
            }
        }
    }
    return address;
}

bool same_address(const sockaddr_in& a, const sockaddr_in& b) {
    return a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port;
}

wire::PeerRecord peer_record(PeerId id, const sockaddr_in& address) {
    const auto ip = ntohl(address.sin_addr.s_addr);
    return {id, {static_cast<uint8_t>(ip >> 24), static_cast<uint8_t>(ip >> 16),
                 static_cast<uint8_t>(ip >> 8), static_cast<uint8_t>(ip)},
            ntohs(address.sin_port)};
}

sockaddr_in record_address(const wire::PeerRecord& record) {
    uint32_t ip = 0;
    for (const auto octet : record.ip) {
        ip = (ip << 8) | octet;
    }
    return make_address(ip, record.port);
}

void send_bytes(SOCKET socket, const sockaddr_in& address, const wire::Bytes& bytes) {
    if (sendto(socket, reinterpret_cast<const char*>(bytes.data()),
               static_cast<int>(bytes.size()), 0, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) == SOCKET_ERROR) {
        cerr << "UDP send failed with Winsock error " << WSAGetLastError() << '\n';
    }
}

string_view outgoing_drop_name(PacketType type) {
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

void send_packet(const Membership& state, PacketType type, PeerId destination_id,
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
    return [&state](PeerId peer, PacketType type, const wire::Payload& payload) {
        const auto found = state.peers.find(peer);
        if (found != state.peers.end()) {
            send_packet(state, type, peer, found->second.address, payload);
        }
    };
}

PeerId assign_id(Membership& state) {
    const auto first = uniform_int_distribution<unsigned>{1, max_peer_id}(state.rng);
    for (unsigned step = 0; step < max_peer_id; ++step) {
        const auto candidate = static_cast<PeerId>((first - 1 + step) % max_peer_id + 1);
        if (candidate != state.id && state.peers.count(candidate) == 0) {
            return candidate;
        }
    }
    return 0;
}

bool add_peer(Membership& state, PeerId id, const sockaddr_in& address, Clock::time_point now) {
    if (id == 0 || id > max_peer_id || id == state.id || address.sin_port == 0) {
        return false;
    }
    if (!state.peers.emplace(id, Peer{address, now, 0, {}}).second) {
        return false;
    }
    cout << "Added peer " << id << " on UDP port " << ntohs(address.sin_port) << '\n';
    state.file_sharing.peer_added(id, file_sender(state));
    return true;
}

void read_terminal(shared_ptr<TerminalInput> input) {
    DWORD mode = 0;
    if (GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &mode) &&
        _setmode(_fileno(stdin), _O_U16TEXT) != -1) {
        wstring line;
        while (std::getline(std::wcin, line)) {
            const auto length = WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, line.data(),
                static_cast<int>(line.size()), nullptr, 0, nullptr, nullptr);
            if (length <= 0) {
                continue;
            }
            string text(static_cast<size_t>(length), '\0');
            WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, line.data(),
                static_cast<int>(line.size()), text.data(), length, nullptr, nullptr);
            input->push(std::move(text));
        }
    } else {
        string line;
        while (std::getline(std::cin, line)) {
            input->push(std::move(line));
        }
    }
}

void queue_private_message(Membership& state, string_view command) {
    constexpr auto usage = "Usage: /msg PEER_ID MESSAGE";
    const auto first = command.find_first_not_of(" \t", 4);
    if (first == string_view::npos) {
        throw invalid_argument(usage);
    }
    const auto id_end = command.find_first_of(" \t", first);
    if (id_end == string_view::npos) {
        throw invalid_argument(usage);
    }
    const auto text_start = command.find_first_not_of(" \t", id_end);
    if (text_start == string_view::npos) {
        throw invalid_argument(usage);
    }

    PeerId recipient = 0;
    const auto result = std::from_chars(command.data() + first, command.data() + id_end, recipient);
    if (result.ec != std::errc{} || result.ptr != command.data() + id_end ||
        recipient == 0 || recipient > max_peer_id) {
        throw invalid_argument("Peer ID must be between 1 and 65534");
    }
    const auto peer = state.peers.find(recipient);
    if (peer == state.peers.end()) {
        throw invalid_argument("Peer " + std::to_string(recipient) + " is not active. Use /peers to list recipients.");
    }

    // The label is ordinary chat text so Python peers can display it, too.
    auto text = "[private] " + string(command.substr(text_start));
    wire::encode_payload(PacketType::chat, wire::Chat{1, 1, text});
    peer->second.chat.enqueue(std::move(text));
}

void forget_group_recipient(Membership& state, PeerId id) {
    for (auto& [name, recipients] : state.chat_groups) {
        recipients.erase(id);
    }
}

string_view next_command_word(string_view& input) {
    const auto start = input.find_first_not_of(" \t");
    if (start == string_view::npos) {
        input = {};
        return {};
    }
    input.remove_prefix(start);
    const auto end = input.find_first_of(" \t");
    const auto word = input.substr(0, end);
    input.remove_prefix(word.size());
    return word;
}

void edit_chat_group(Membership& state, string_view input) {
    constexpr auto usage = "Usage: /group create NAME | /group add NAME PEER_ID | "
                           "/group remove NAME PEER_ID | /group delete NAME";
    const auto action = next_command_word(input);
    const string name(next_command_word(input));
    const auto member = next_command_word(input);
    if (name.empty() || name.size() > 32 ||
        name.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-") != string::npos ||
        !next_command_word(input).empty()) {
        throw invalid_argument(usage);
    }
    if (action == "create" && member.empty()) {
        if (!state.chat_groups.try_emplace(name).second) {
            throw invalid_argument("Group already exists: " + name);
        }
        cout << "Created group " << name << '\n';
        return;
    }
    const auto group = state.chat_groups.find(name);
    if (group == state.chat_groups.end()) {
        throw invalid_argument("Unknown group: " + name);
    }
    if (action == "delete" && member.empty()) {
        state.chat_groups.erase(group);
        cout << "Deleted group " << name << '\n';
        return;
    }
    if (member.empty() || (action != "add" && action != "remove")) {
        throw invalid_argument(usage);
    }
    PeerId id = 0;
    const auto end = member.data() + member.size();
    const auto parsed = std::from_chars(member.data(), end, id);
    if (parsed.ec != std::errc{} || parsed.ptr != end || id == 0 || id > max_peer_id) {
        throw invalid_argument("Peer ID must be between 1 and 65534");
    }
    if (action == "add") {
        if (!state.peers.count(id)) {
            throw invalid_argument("Peer is not active. Use /peers to list recipients.");
        }
        group->second.insert(id);
        cout << "Added peer " << id << " to group " << name << '\n';
    } else {
        group->second.erase(id);
        cout << "Removed peer " << id << " from group " << name << '\n';
    }
}

void print_chat_groups(const Membership& state) {
    if (state.chat_groups.empty()) {
        cout << "No chat groups.\n";
    }
    for (const auto& [name, recipients] : state.chat_groups) {
        cout << "Group " << name << ':';
        for (const auto id : recipients) {
            cout << ' ' << id;
        }
        cout << '\n';
    }
}

void queue_group_message(Membership& state, string_view input) {
    const string name(next_command_word(input));
    const auto start = input.find_first_not_of(" \t");
    if (name.empty() || start == string_view::npos) {
        throw invalid_argument("Usage: /g NAME MESSAGE");
    }
    const auto group = state.chat_groups.find(name);
    if (group == state.chat_groups.end()) {
        throw invalid_argument("Unknown group: " + name);
    }
    if (group->second.empty()) {
        throw invalid_argument("Group has no active recipients: " + name);
    }

    const auto text = "[" + name + "] " + string(input.substr(start));
    wire::encode_payload(PacketType::chat, wire::Chat{1, 1, text});
    for (const auto id : group->second) {
        state.peers.at(id).chat.enqueue(text);
    }
}

void print_active_peers(const Membership& state) {
    if (state.peers.empty()) {
        cout << "No active peers.\n";
        return;
    }
    for (const auto& [id, peer] : state.peers) {
        cout << "Peer " << id << " (UDP port " << ntohs(peer.address.sin_port) << ")\n";
    }
}

void process_terminal_lines(Membership& state, TerminalInput& input) {
    for (const auto& text : input.take_lines()) {
        if (text == "/quit") {
            stopping.store(true);
            return;
        }
        if (text.empty()) {
            continue;
        }
        try {
            if (text == "/peers") {
                print_active_peers(state);
                continue;
            }
            if (text == "/msg" || text.rfind("/msg ", 0) == 0 || text.rfind("/msg\t", 0) == 0) {
                queue_private_message(state, text);
                continue;
            }
            if (text == "/groups") {
                print_chat_groups(state);
                continue;
            }
            string_view command(text);
            const auto verb = next_command_word(command);
            if (verb == "/group") {
                edit_chat_group(state, command);
                continue;
            }
            if (verb == "/g") {
                queue_group_message(state, command);
                continue;
            }
            if (state.file_sharing.command(text, file_sender(state))) {
                continue;
            }
            wire::encode_payload(PacketType::chat, wire::Chat{1, 1, text});
        } catch (const exception& error) {
            cerr << "Cannot process input: " << error.what() << '\n';
            continue;
        }
        if (state.peers.empty()) {
            cout << "No active peers to send the chat to.\n";
            continue;
        }
        for (auto& [peer_id, peer] : state.peers) {
            peer.chat.enqueue(text);
        }
    }
}

optional<Clock::duration> OutgoingChat::acknowledge(uint16_t sequence, Clock::time_point now) {
    const auto message = pending.find(sequence);
    if (message == pending.end()) {
        return nullopt;
    }
    optional<Clock::duration> sample;
    if (!message->second.retransmitted) {
        sample = now - message->second.sent_at;
    }
    pending.erase(message);
    return sample;
}

void handle_chat(Membership& state, const wire::Header& header, const wire::Chat& chat,
                 const sockaddr_in& address) {
    // Both counters start at one and advance together in version 2.
    if (chat.chat_sequence != header.seq_no) {
        return;
    }
    const auto result = state.incoming_chat[header.source_id].accept(chat.session_id, header.seq_no);
    if (result == IncomingChat::Result::ignore) {
        return;
    }
    const bool accepted = result == IncomingChat::Result::accepted;
    if (!accepted || !diag::drop_once("CHAT_ACK_SEND")) {
        send_bytes(state.socket, address,
                   wire::make_ack_datagram(state.id, header.source_id, header.seq_no));
    }
    if (!accepted) {
        diag::trace("P2P_TEST_CHAT_DUPLICATE_ACK");
    }
    if (accepted) {
        cout << "Chat from peer " << header.source_id << " (sequence "
                  << chat.chat_sequence << "): " << chat.text << '\n';
    }
}

void OutgoingChat::send_due(Membership& state, PeerId recipient, const sockaddr_in& address,
                           Clock::time_point now) {
    for (auto& [sequence, message] : pending) {
        if (now - message.sent_at >= message.timeout) {
            message.sent_at = now;
            message.retransmitted = true;
            message.timeout = std::min(timing::max_rto, message.timeout * 2);
            diag::trace("P2P_TEST_RETRANSMIT:CHAT:", recipient, ":", sequence);
            send_bytes(state.socket, address, message.datagram);
        }
    }
    while (!queued.empty() && pending.size() < chat_window_size) {
        if (next_sequence > max_packet_sequence && !pending.empty()) {
            break;
        }
        if (session == 0 || next_sequence > max_packet_sequence) {
            const auto previous = session;
            uniform_int_distribution<uint32_t> sessions(1, numeric_limits<uint32_t>::max());
            do {
                session = sessions(state.rng);
            } while (session == previous);
            next_sequence = 1;
        }
        const auto sequence = static_cast<uint16_t>(next_sequence);
        wire::Header header{state.id, recipient, PacketType::chat};
        header.seq_no = sequence;
        auto datagram = wire::make_datagram(header, wire::Chat{session, sequence, queued.front()});
        const auto message = pending.emplace(sequence, PendingChat{
            std::move(datagram), now, state.file_sharing.peer_timeout(recipient)
        }).first;
        queued.pop_front();
        ++next_sequence;
        send_bytes(state.socket, address, message->second.datagram);
    }
}

void service_outgoing_chat(Membership& state, Clock::time_point now) {
    for (auto& [id, peer] : state.peers) {
        peer.chat.send_due(state, id, peer.address, now);
    }
}

void report_undelivered_chat(PeerId id, const OutgoingChat& chat) {
    if (chat.has_undelivered_messages()) {
        cout << "Chat delivery to peer " << id << " failed; peer was removed\n";
    }
}

wire::PeerList peer_snapshot(const Membership& state, PeerId excluded) {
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

void merge_snapshot(Membership& state, const wire::PeerList& records, PeerId sender,
                    const sockaddr_in& address, Clock::time_point now) {
    for (const auto& record : records) {
        add_peer(state, record.peer_id,
                 record.peer_id == sender ? address : record_address(record), now);
    }
}

void crc_byte(uint32_t& crc, uint8_t byte) {
    crc ^= byte;
    for (unsigned i = 0; i < 8; ++i) {
        crc = (crc >> 1) ^ ((crc & 1) != 0 ? 0xedb88320u : 0u);
    }
}

wire::Heartbeat membership_view(const Membership& state) {
    uint32_t crc = 0xffffffffu;
    const auto append = [&crc](PeerId id) {
        crc_byte(crc, static_cast<uint8_t>(id >> 8));
        crc_byte(crc, static_cast<uint8_t>(id));
    };
    const auto after_self = state.peers.lower_bound(state.id);
    for (auto it = state.peers.begin(); it != after_self; ++it) {
        append(it->first);
    }
    append(state.id);
    for (auto it = after_self; it != state.peers.end(); ++it) {
        append(it->first);
    }
    return {static_cast<uint16_t>(state.peers.size() + 1), ~crc};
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

void handle_heartbeat(Membership& state, PeerId sender, const sockaddr_in& address,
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
                   const sockaddr_in& join_endpoint, Clock::time_point now) {
    const auto& header = packet.header;
    if (state.id == 0) {
        if (header.type == PacketType::join_ack && header.source_id <= max_peer_id &&
            header.source_id != header.destination_id && same_address(address, join_endpoint)) {
            state.id = header.destination_id;
            state.file_sharing.set_local_id(state.id);
            diag::trace("P2P_TEST_ASSIGNED_ID:", state.id);
            cout << "Joined as peer " << state.id << '\n';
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
            if (const auto sample = peer->second.chat.acknowledge(header.ack_no, now)) {
                state.file_sharing.record_round_trip(sender, *sample);
            }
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
        report_undelivered_chat(sender, peer->second.chat);
        forget_group_recipient(state, sender);
        state.peers.erase(peer);
        state.file_sharing.peer_removed(sender);
        cout << "Peer " << sender << " left\n";
        break;
    default:
        state.file_sharing.receive(packet, file_sender(state));
        break;
    }
}

void poll_peer_socket(Membership& state, const sockaddr_in& join_endpoint) {
    fd_set readers;
    FD_ZERO(&readers);
    FD_SET(state.socket, &readers);
    timeval timeout{0, state.file_sharing.upload_active() ? 5000L : 50000L};
    const auto ready = select(0, &readers, nullptr, nullptr, &timeout);
    if (ready == SOCKET_ERROR) {
        throw system_error(WSAGetLastError(), std::system_category(), "select");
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
        throw system_error(error, std::system_category(), "recvfrom");
    }
    bytes.resize(static_cast<size_t>(length));
    try {
        handle_packet(state, wire::check_datagram(bytes), sender, join_endpoint, Clock::now());
    } catch (const invalid_argument&) {
        // A malformed UDP datagram does not change membership.
    } catch (const fs::filesystem_error& error) {
        cerr << "File operation failed: " << error.what() << '\n';
    }
}

void heartbeat_cycle(Membership& state, Clock::time_point now) {
    for (auto peer = state.peers.begin(); peer != state.peers.end();) {
        if (now - peer->second.last_seen > peer_timeout) {
            report_undelivered_chat(peer->first, peer->second.chat);
            cout << "Peer " << peer->first << " timed out and was removed\n";
            state.file_sharing.peer_removed(peer->first);
            forget_group_recipient(state, peer->first);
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
    if (::bind(socket, reinterpret_cast<const sockaddr*>(&address), length) == SOCKET_ERROR ||
        getsockname(socket, reinterpret_cast<sockaddr*>(&address), &length) == SOCKET_ERROR) {
        throw system_error(WSAGetLastError(), std::system_category(), "bind self-test receiver");
    }
    const DWORD timeout = 2000;
    if (setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO,
                   reinterpret_cast<const char*>(&timeout), sizeof(timeout)) == SOCKET_ERROR) {
        throw system_error(WSAGetLastError(), std::system_category(), "set self-test timeout");
    }
    return address;
}

void require_test(bool condition, const char* message) {
    if (!condition) {
        throw runtime_error(string("Self-test failed: ") + message);
    }
}

void run_selftest() {
    const Winsock winsock;
    const UdpSocket outbound;
    const UdpSocket first;
    const UdpSocket second;
    const auto first_address = bind_test_receiver(first.get());
    const auto second_address = bind_test_receiver(second.get());
    Membership state{outbound.get(), make_address(INADDR_LOOPBACK, 0), 65000, {}, {}, files::FileSharing{}};
    state.file_sharing.set_local_id(state.id);
    const auto now = Clock::now();
    require_test(add_peer(state, 65001, first_address, now), "first peer insertion");
    const auto snapshot = peer_snapshot(state, 0);
    require_test(add_peer(state, 65002, second_address, now), "second peer insertion");
    require_test(!add_peer(state, 65001, second_address, now), "duplicate peer ID rejection");
    require_test(snapshot.size() == 2 && snapshot.back().peer_id == 65001, "snapshot is independent");
    TerminalInput input;
    input.push("rule-1-routing-test");
    process_terminal_lines(state, input);
    service_outgoing_chat(state, now);
    const auto verify_receiver = [&state](SOCKET socket, PeerId recipient) {
        wire::Bytes bytes(wire::max_datagram_size);
        const auto size = recv(socket, reinterpret_cast<char*>(bytes.data()), static_cast<int>(bytes.size()), 0);
        require_test(size > 0, "chat arrives on its recipient socket");
        bytes.resize(static_cast<size_t>(size));
        const auto packet = wire::check_datagram(bytes);
        require_test(packet.header.type == PacketType::chat && packet.header.source_id == state.id &&
                     packet.header.destination_id == recipient && packet.header.seq_no == 1 &&
                     std::get<wire::Chat>(packet.payload).text == "rule-1-routing-test",
                     "version 2 CHAT is routed correctly");
    };
    verify_receiver(first.get(), 65001);
    verify_receiver(second.get(), 65002);
    wire::Header ack{65001, state.id, PacketType::ack};
    ack.ack_no = 1;
    handle_packet(state, {ack, {}}, second_address, {}, now + 100ms);
    require_test(state.peers.at(65001).chat.awaiting_ack(1), "wrong-address ACK is ignored");
    handle_packet(state, {ack, {}}, first_address, {}, now + 100ms);
    const auto timeout = state.file_sharing.peer_timeout(65001);
    require_test(!state.peers.at(65001).chat.has_undelivered_messages() && timeout > 299ms && timeout < 301ms,
                 "exact ACK samples RTT");
    handle_packet(state, {{65001, state.id, PacketType::leave}, {}}, second_address, {}, now);
    require_test(state.peers.count(65001) == 1, "wrong-address LEAVE is ignored");
    handle_packet(state, {{65001, state.id, PacketType::leave}, {}}, first_address, {}, now);
    handle_packet(state, {{65002, state.id, PacketType::leave}, {}}, second_address, {}, now);
    require_test(state.peers.empty(), "both peers removed");
    cout << "Peer helper tests passed.\n";
}

void run(const Options& options) {
    const Winsock winsock;
    const auto join_endpoint = options.join_peer.empty() ? sockaddr_in{} : resolve_join_peer(options.join_peer);
    const UdpSocket udp;
    const auto local = make_address(INADDR_ANY, options.port);
    if (::bind(udp.get(), reinterpret_cast<const sockaddr*>(&local), sizeof(local)) == SOCKET_ERROR) {
        throw system_error(WSAGetLastError(), std::system_category(), "bind");
    }
    const int receive_buffer = 4 * 1024 * 1024;
    setsockopt(udp.get(), SOL_SOCKET, SO_RCVBUF,
               reinterpret_cast<const char*>(&receive_buffer), sizeof(receive_buffer));
    const auto* storage_root = _wgetenv(L"P2P_STORE_DIR");
    const auto storage = fs::path(storage_root ? storage_root : L"peer_chunks") / std::to_string(options.port);
    Membership state{udp.get(), advertise_address(options, join_endpoint), 0, {}, {}, files::FileSharing{storage}};
    if (options.join_peer.empty()) {
        state.id = assign_id(state);
        state.file_sharing.set_local_id(state.id);
        diag::trace("P2P_TEST_ASSIGNED_ID:", state.id);
        cout << "Started as the first peer with ID " << state.id << '\n';
    }
    cout << "Peer is running on port " << options.port << '\n';
    // This reader can stay blocked on stdin during shutdown. Its queue outlives run().
    const auto input = std::make_shared<TerminalInput>();
    thread(read_terminal, input).detach();
    auto next_join = Clock::now();
    auto next_heartbeat = next_join;
    int attempts = 0;
    while (!stopping.load()) {
        const auto now = Clock::now();
        process_terminal_lines(state, *input);
        if (stopping.load()) {
            break;
        }
        if (state.id == 0 && now >= next_join) {
            if (attempts == join_attempts) {
                throw runtime_error("No JOIN_ACK from " + options.join_peer);
            }
            send_packet(state, PacketType::join, 0, join_endpoint);
            ++attempts;
            next_join = now + join_interval;
        }
        if (state.id != 0 && now >= next_heartbeat) {
            heartbeat_cycle(state, now);
            next_heartbeat = now + heartbeat_interval;
        }
        service_outgoing_chat(state, now);
        try {
            state.file_sharing.tick(file_sender(state), now);
        } catch (const fs::filesystem_error& error) {
            cerr << "File operation failed: " << error.what() << '\n';
        }
        poll_peer_socket(state, join_endpoint);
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
