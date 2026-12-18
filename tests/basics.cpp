// The shared pieces: backoff, the 429 pause, text helpers, stopping.
#include <sc/poller/poller.h>

#include "sc_test.h"

#include <thread>

int main() {
    using namespace std::chrono_literals;
    namespace poller = sc::poller;

    SECTION("Backoff doubles from initial up to longest");
    {
        const poller::backoff pause{2s, 60s};
        CHECK(pause.after(1) == 2s);
        CHECK(pause.after(2) == 4s);
        CHECK(pause.after(5) == 32s);
        CHECK(pause.after(6) == 60s);
        CHECK(pause.after(40) == 60s);
        CHECK(pause.after(0) == 2s);
        CHECK((poller::backoff{10ms, 15ms}.after(3) == 15ms));
    }

    SECTION("A 429's pause: Retry-After, else RateLimit-Reset, clamped to 1..60 s; 10 s without either");
    {
        CHECK(poller::retry_after({{"retry-after", "5"}}) == 5s);
        CHECK(poller::retry_after({{"ratelimit-reset", "2.2"}}) == 3s);
        CHECK(poller::retry_after({{"retry-after", "0"}}) == 1s);
        CHECK(poller::retry_after({{"retry-after", "900"}}) == 60s);
        CHECK(poller::retry_after({{"retry-after", "Wed, 21 Oct 2026 07:28:00 GMT"}, {"ratelimit-reset", "7"}}) == 7s);
        CHECK(poller::retry_after({}) == 10s);
    }

    SECTION("Text helpers");
    {
        const auto moment = poller::system_clock::time_point{1779364800s} + 945ms; // 2026-05-21T12:00:00.945Z
        CHECK_EQ(poller::iso_utc(moment), std::string{"2026-05-21T12:00:00Z"});
        CHECK_EQ(poller::iso_utc_ms(moment), std::string{"2026-05-21T12:00:00.945Z"});
        CHECK_EQ(poller::seconds_text(2.6s), std::string{"3s"});
        CHECK_EQ(poller::seconds_text(1940ms, 1), std::string{"1.9s"});
        CHECK_EQ(poller::shortened("a\nb\rc"), std::string{"a b c"});
        CHECK_EQ(poller::shortened(std::string(400, 'x')).size(), std::size_t{300});
        CHECK_EQ(poller::percent_encode("2026-05-21T12:00:00Z a/b~"), std::string{"2026-05-21T12%3A00%3A00Z%20a%2Fb~"});
    }

    SECTION("Stopping ends a wait at once, for every waiter");
    {
        poller::stop_signal stop;
        CHECK(!stop.wait_for(10ms));
        const auto started = std::chrono::steady_clock::now();
        std::thread waiter{[&stop] { CHECK(stop.wait_for(10s)); }};
        std::this_thread::sleep_for(20ms);
        stop.request();
        waiter.join();
        CHECK(std::chrono::steady_clock::now() - started < 2s);
        CHECK(stop.requested());
        CHECK(stop.wait_for(10s)); // already asked: no wait
    }

    TEST_SUMMARY();
}
