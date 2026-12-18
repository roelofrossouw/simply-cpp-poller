#pragma once

#include <sc/core/log_level.h>

#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>

// The pieces every poller shares: what goes to the journal, the kinds of failure, stopping, and
// the pauses between tries. A poller asks a source (an HTTP API, a Redis) for what changed every
// so often and hands each record to a sink (Kafka, in the services).
namespace sc::poller {
    using json = nlohmann::ordered_json; // keeps a source's objects in the order received
    using system_clock = std::chrono::system_clock;
    using steady_clock = std::chrono::steady_clock;

    // What goes to the journal ([service] log_level, syslog's numbering): standard error, which
    // systemd sends to the journal.
    namespace log {
        inline std::atomic<sc::log_level> level{sc::log_level::error};

        void write(sc::log_level at, const std::string &text);
    }

    // Stopping was asked for, inside a wait.
    struct stopped : std::exception {
        [[nodiscard]] const char *what() const noexcept override { return "stopped"; }
    };

    // One call or round failed; polling carries on.
    struct poll_error : std::runtime_error {
        using std::runtime_error::runtime_error;
    };

    // Polling can't go on (the credentials were refused): retrying won't help, so the service stops
    // and exits 1, and systemd starts it again later.
    struct fatal_error : std::runtime_error {
        using std::runtime_error::runtime_error;
    };

    // Asked once, seen by every thread; a wait ends as soon as it is asked.
    class stop_signal {
    public:
        void request();
        [[nodiscard]] bool requested() const { return requested_.load(); }

        // True when stopping was asked for, at once or during the wait.
        template<typename Rep, typename Period>
        bool wait_for(const std::chrono::duration<Rep, Period> timeout) {
            std::unique_lock lock{mutex_};
            return changed_.wait_for(lock, timeout, [this] { return requested_.load(); });
        }

    private:
        std::atomic<bool> requested_{false};
        std::mutex mutex_;
        std::condition_variable changed_;
    };

    // The pause after failures in a row: initial after the first, doubling, at most longest.
    struct backoff {
        std::chrono::milliseconds initial{std::chrono::seconds{2}};
        std::chrono::milliseconds longest{std::chrono::seconds{60}};

        [[nodiscard]] std::chrono::milliseconds after(int failures) const;
    };

    // "2026-05-21T12:00:00Z".
    [[nodiscard]] std::string iso_utc(system_clock::time_point moment);
    // "2026-05-21T12:00:00.945Z".
    [[nodiscard]] std::string iso_utc_ms(system_clock::time_point moment);
    // A duration for the log: "3s" (decimals 0), "1.9s" (decimals 1).
    [[nodiscard]] std::string seconds_text(std::chrono::duration<double> value, int decimals = 0);
    // At most at_most characters of text (a response body) on one line.
    [[nodiscard]] std::string shortened(std::string text, std::size_t at_most = 300);
    // Everything but RFC 3986's unreserved characters as %XX.
    [[nodiscard]] std::string percent_encode(std::string_view text);
    // How long to pause after a 429: Retry-After, else RateLimit-Reset, in seconds clamped to
    // 1..60; 10 without either. Header names lowercased, as sc::http::client gives them.
    [[nodiscard]] std::chrono::seconds retry_after(const std::map<std::string, std::string> &headers);
}
