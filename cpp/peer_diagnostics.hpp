#ifndef P2P_PEER_DIAGNOSTICS_HPP
#define P2P_PEER_DIAGNOSTICS_HPP

#include <cstdlib>
#include <iostream>
#include <set>
#include <string>
#include <string_view>

namespace p2p::peer_diagnostics {

inline std::string_view setting(const char* name) {
    const auto* value = std::getenv(name);
    return value ? value : "";
}

inline bool enabled() {
    static const bool enabled = setting("P2P_TEST_TRACE") == "1";
    return enabled;
}

inline std::set<std::string_view>& used_drops() {
    static std::set<std::string_view> used;
    return used;
}

inline bool drop_once(std::string_view name) {
    if (!enabled() || used_drops().count(name)) {
        return false;
    }
    auto requested = setting("P2P_TEST_DROP_ONCE");
    while (!requested.empty()) {
        const auto comma = requested.find(',');
        const auto item = requested.substr(0, comma);
        const auto first_character = item.find_first_not_of(" \t");
        const auto last_character = item.find_last_not_of(" \t");
        if (first_character != std::string_view::npos &&
            item.substr(first_character, last_character - first_character + 1) == name) {
            used_drops().insert(name); // All callers use static packet-name strings.
            std::cout << "P2P_TEST_DROPPED_ONCE:" << name << '\n';
            return true;
        }
        if (comma == std::string_view::npos) {
            break;
        }
        requested.remove_prefix(comma + 1);
    }
    return false;
}

template<class... Args>
void trace(Args&&... args) {
    if (enabled()) {
        (std::cout << ... << args) << '\n';
    }
}

inline void trace_recovery(std::string_view name) {
    if (used_drops().count(name)) {
        trace("P2P_TEST_RETRANSMIT:", name);
    }
}

} // namespace p2p::peer_diagnostics

#endif
