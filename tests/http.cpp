// The JSON client against a canned HTTP server, and the token bucket.
#include <sc/poller/http.h>

#include "fake_source.h"
#include "sc_test.h"

namespace {
    using namespace std::chrono_literals;
    namespace poller = sc::poller;

    std::string ok(const std::string &body) { return canned_http::response(200, "OK", body); }

    bool contains(const std::string &text, const std::string &part) { return text.find(part) != std::string::npos; }
}

int main() {
    poller::log::level = sc::log_level::emergency;

    SECTION("A GET: headers and query sent, JSON back, null for an empty body");
    {
        canned_http api{{ok(R"({"a": [1, 2]})"), ok("")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        poller::json_api client{{.base_url = api.base_url(), .user_agent = "test-poller/1.0", .timeout_s = 5,
                                 .headers = {{"Authorization", "Bearer secret"}}}, stop, counts};
        const auto answer = client.get("/devices", {{"from", "2026-05-21T12:00:00Z"}});
        CHECK_EQ(answer["a"][1].get<int>(), 2);
        CHECK(client.get("/empty").is_null());
        const auto requests = api.requests();
        CHECK_EQ(requests.size(), std::size_t{2});
        if (!requests.empty()) {
            CHECK(contains(requests[0], "GET /v1/devices?from=2026-05-21T12%3A00%3A00Z HTTP/1.1"));
            CHECK(contains(requests[0], "Authorization: Bearer secret"));
            CHECK(contains(requests[0], "User-Agent: test-poller/1.0"));
            CHECK(contains(requests[0], "Accept: application/json"));
        }
        CHECK_EQ(counts.requests.load(), std::uint64_t{2});
        CHECK_EQ(counts.errors.load(), std::uint64_t{0});
    }

    SECTION("A 5xx is tried again; three of them give up with a poll_error");
    {
        canned_http api{{canned_http::response(503, "Unavailable", "busy"), ok("[1]")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        poller::json_api client{{.base_url = api.base_url(), .timeout_s = 5}, stop, counts};
        CHECK_EQ(client.get("/x").size(), std::size_t{1}); // after a 2 s pause
        CHECK_EQ(api.requests().size(), std::size_t{2});

        canned_http down{{canned_http::response(500, "Error", "broken")}};
        poller::json_api failing{{.base_url = down.base_url(), .timeout_s = 5, .attempts = 2}, stop, counts};
        CHECK_THROWS_AS(failing.get("/x"), poller::poll_error);
        CHECK_EQ(down.requests().size(), std::size_t{2});
        CHECK_EQ(counts.errors.load(), std::uint64_t{1});
    }

    SECTION("A 4xx fails at once; a 404 is null when asked; bad JSON fails");
    {
        canned_http api{{canned_http::response(400, "Bad Request", "no"), canned_http::response(404, "Not Found", "{}"),
                         canned_http::response(404, "Not Found", "{}"), ok("{not json")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        poller::json_api client{{.base_url = api.base_url(), .timeout_s = 5}, stop, counts};
        CHECK_THROWS_AS(client.get("/x"), poller::poll_error);
        CHECK_THROWS_AS(client.get("/x"), poller::poll_error);
        poller::json_api lenient{{.base_url = api.base_url(), .timeout_s = 5, .not_found_is_null = true}, stop, counts};
        CHECK(lenient.get("/x").is_null());
        CHECK_THROWS_AS(client.get("/x"), poller::poll_error);
        CHECK_EQ(api.requests().size(), std::size_t{4});
    }

    SECTION("401 and 403 are fatal, with refused's message");
    {
        canned_http api{{canned_http::response(401, "Unauthorized", R"({"error":"revoked"})")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        poller::json_api plain{{.base_url = api.base_url(), .timeout_s = 5}, stop, counts};
        try {
            plain.get("/x");
            CHECK(false);
        } catch (const poller::fatal_error &error) {
            CHECK_EQ(std::string{error.what()}, std::string{R"(401 on /x: {"error":"revoked"})"});
        }
        poller::json_api custom{{.base_url = api.base_url(), .timeout_s = 5,
                                 .refused = [](long status, const std::string &path, const std::string &) {
                                     return std::to_string(status) + " on " + path + ": the password was refused";
                                 }}, stop, counts};
        CHECK_THROWS_AS(custom.get("/x"), poller::fatal_error);
    }

    SECTION("A 429 with on_rate_limited: the pause goes to the hook, and the call is tried again");
    {
        canned_http api{{canned_http::response(429, "Too Many Requests", "{}", "Retry-After: 7\r\n"), ok("[]")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        std::vector<std::chrono::seconds> pauses;
        std::vector<bool> before;
        poller::json_api client{{.base_url = api.base_url(), .timeout_s = 5,
                                 .before_request = [&before](const bool priority) { before.push_back(priority); },
                                 .on_rate_limited = [&pauses](const std::chrono::seconds pause) { pauses.push_back(pause); }},
                                stop, counts};
        CHECK(client.get("/x", {}, true).is_array());
        CHECK_EQ(pauses.size(), std::size_t{1});
        if (!pauses.empty()) CHECK(pauses[0] == 7s);
        CHECK_EQ(before.size(), std::size_t{2});
        if (!before.empty()) CHECK(before[0]);
        CHECK_EQ(counts.rate_limited.load(), std::uint64_t{1});
    }

    SECTION("A 429 without the hook waits its pause here; stopping ends that wait");
    {
        canned_http api{{canned_http::response(429, "Too Many Requests", "{}", "Retry-After: 30\r\n")}};
        poller::stop_signal stop;
        poller::request_counts counts;
        poller::json_api client{{.base_url = api.base_url(), .timeout_s = 5}, stop, counts};
        std::thread stopper{[&stop] {
            std::this_thread::sleep_for(100ms);
            stop.request();
        }};
        const auto started = std::chrono::steady_clock::now();
        CHECK_THROWS_AS(client.get("/x"), poller::stopped);
        stopper.join();
        CHECK(std::chrono::steady_clock::now() - started < 5s);
    }

    SECTION("The token bucket: starts empty, refills per_minute, keeps a reserve for priority calls");
    {
        poller::stop_signal stop;
        const auto start = std::chrono::steady_clock::now();
        poller::rate_limiter limiter{60, stop, 8, 3, start}; // a token a second
        CHECK(limiter.try_acquire(true, start) > std::chrono::steady_clock::duration::zero());
        CHECK(limiter.try_acquire(true, start + 1s) == std::chrono::steady_clock::duration::zero());
        CHECK(limiter.try_acquire(false, start + 2s) > std::chrono::steady_clock::duration::zero()); // 1 token, reserve 3
        CHECK(limiter.try_acquire(false, start + 6s) == std::chrono::steady_clock::duration::zero()); // 5 tokens
        CHECK(limiter.try_acquire(true, start + 6s) == std::chrono::steady_clock::duration::zero());
        limiter.block_for(10s, start + 6s);
        CHECK(limiter.try_acquire(true, start + 10s) >= 6s - 1ms);
        CHECK(limiter.try_acquire(true, start + 17s) == std::chrono::steady_clock::duration::zero());
        CHECK(limiter.try_acquire(true, start + 1000s) == std::chrono::steady_clock::duration::zero());
        int burst = 1;
        while (limiter.try_acquire(true, start + 1000s) == std::chrono::steady_clock::duration::zero()) ++burst;
        CHECK_EQ(burst, 8); // at most burst saved up
    }

    TEST_SUMMARY();
}
