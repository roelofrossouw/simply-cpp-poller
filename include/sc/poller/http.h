#pragma once

#include <sc/poller/poller.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

// Polling an HTTP API that answers JSON: retries, 429s and a request budget.
namespace sc::poller {
    // A token bucket shared by every thread. It starts empty and holds at most burst tokens, so no
    // sliding minute exceeds per_minute + burst requests. Normal calls leave reserve tokens unused,
    // so priority calls (incidents) never queue behind a sweep (positions).
    class rate_limiter {
    public:
        using clock = steady_clock;

        rate_limiter(int per_minute, stop_signal &stop, int burst = 8, int reserve = 3, clock::time_point start = clock::now());

        // Takes a token at now and returns zero, or returns how long until one may be free.
        clock::duration try_acquire(bool priority, clock::time_point now);
        // Waits for a token; throws stopped.
        void acquire(bool priority);
        // After a 429: nobody gets a token until now + pause.
        void block_for(clock::duration pause, clock::time_point now = clock::now());

    private:
        double per_second_;
        double capacity_;
        double reserve_;
        stop_signal &stop_;
        std::mutex mutex_;
        double tokens_ = 0;
        clock::time_point last_;
        clock::time_point blocked_until_{};
    };

    // An API's requests, for the figures.
    struct request_counts {
        std::atomic<std::uint64_t> requests{0};
        std::atomic<std::uint64_t> rate_limited{0}; // 429s
        std::atomic<std::uint64_t> errors{0};       // calls given up on
    };

    struct http_settings {
        std::string base_url;   // a trailing / is dropped
        std::string user_agent; // "autotrak-poller/1.0.2"
        long timeout_s = 30;    // per request
        // Sent with every request: Authorization and the like. Accept: application/json always is.
        std::vector<std::pair<std::string, std::string>> headers;
        int attempts = 3;               // tries of a call that gets a 5xx, a 429 or no answer
        bool not_found_is_null = false; // a 404 answers null instead of failing
        // Before each request, e.g. rate_limiter::acquire; throws stopped. May be empty.
        std::function<void(bool priority)> before_request;
        // On a 429, with Retry-After's pause, instead of waiting here: rate_limiter::block_for, so
        // every caller waits. May be empty.
        std::function<void(std::chrono::seconds pause)> on_rate_limited;
        // The message of the fatal_error a 401 or 403 throws, from the status, path and body. Empty:
        // "<status> on <path>: <body>".
        std::function<std::string(long status, const std::string &path, const std::string &body)> refused;
    };

    // GETs from an API answering JSON. Safe to share between threads.
    class json_api {
    public:
        json_api(http_settings settings, stop_signal &stop, request_counts &counts);

        // GET base_url + path?query (percent-encoded). The JSON body; null for an empty one (and a
        // 404 with not_found_is_null). A 5xx or no answer is tried again after 2 s, 4 s, ...; a 429
        // after its pause; attempts in all. Throws poll_error (counted in errors), fatal_error
        // (401/403) or stopped. priority goes to before_request.
        json get(const std::string &path, const std::vector<std::pair<std::string, std::string>> &query = {}, bool priority = false);

        [[nodiscard]] const http_settings &settings() const { return settings_; }

    private:
        http_settings settings_;
        stop_signal &stop_;
        request_counts &counts_;
    };
}
