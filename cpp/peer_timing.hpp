#ifndef P2P_PEER_TIMING_HPP
#define P2P_PEER_TIMING_HPP

#include <algorithm>
#include <chrono>
#include <cmath>

namespace p2p::peer_timing {

using Seconds = std::chrono::duration<double>;
inline constexpr Seconds initial_rto{1.0};
inline constexpr Seconds min_rto{0.2};
inline constexpr Seconds max_rto{3.0};

struct Rtt {
    Seconds smoothed{0};
    Seconds variation{0};
    Seconds timeout = initial_rto;
};

inline void observe(Rtt& timing, Seconds sample) {
    if (sample.count() <= 0) {
        return;
    }
    // Seed both estimates from the first usable round-trip sample.
    if (timing.smoothed.count() == 0) {
        timing.smoothed = sample;
        timing.variation = sample / 2;
    } else {
        // Measure against the previous estimate before updating the smoothed RTT.
        const Seconds deviation{std::abs((timing.smoothed - sample).count())};
        timing.variation = 0.75 * timing.variation + 0.25 * deviation;
        timing.smoothed = 0.875 * timing.smoothed + 0.125 * sample;
    }
    timing.timeout = std::clamp(timing.smoothed + 4 * timing.variation, min_rto, max_rto);
}

} // namespace p2p::peer_timing

#endif
