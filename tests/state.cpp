// Per-device state: changes, records seen, last heard, the device list.
#include <sc/poller/state.h>

#include "sc_test.h"

#include <stdexcept>
#include <thread>

int main() {
    using namespace std::chrono_literals;
    namespace poller = sc::poller;

    SECTION("A device's fingerprint: sent the first time and when it changes");
    {
        poller::change_tracker<std::string> positions;
        CHECK(positions.changed("A", "[1,2]"));
        CHECK(!positions.changed("A", "[1,2]"));
        CHECK(positions.changed("B", "[1,2]"));
        CHECK(positions.changed("A", "[1,3]"));
        CHECK(!positions.changed("A", "[1,3]"));
        CHECK_EQ(positions.size(), std::size_t{2});
    }

    SECTION("Records seen are remembered for keep, then forgotten");
    {
        poller::seen_records<std::pair<long long, std::string>> seen{60s};
        const auto start = std::chrono::steady_clock::now();
        CHECK(seen.first({1, "t1"}, start));
        CHECK(!seen.first({1, "t1"}, start + 30s));
        CHECK(seen.first({2, "t1"}, start + 30s));
        CHECK(seen.first({1, "t1"}, start + 61s)); // forgotten, so new again
        CHECK_EQ(seen.size(), std::size_t{2});
    }

    SECTION("Last heard: the newest time per device, counted since a moment");
    {
        poller::last_heard<long long, poller::system_clock::time_point> heard;
        const auto now = poller::system_clock::now();
        heard.note(1, now - 2h);
        heard.note(1, now - 10min);
        heard.note(1, now - 3h); // older: kept the newer
        heard.note(2, now - 2h);
        CHECK_EQ(heard.count_since(now - 1h), std::size_t{1});
        CHECK_EQ(heard.count_since(now - 3h), std::size_t{2});
        CHECK_EQ(heard.forget_before(now - 1h), std::size_t{1});
        CHECK_EQ(heard.count_since(now - 3h), std::size_t{1});
    }

    SECTION("The device list: loaded, reloaded when stale, kept when a load fails");
    {
        int loads = 0;
        bool failing = false;
        bool last_urgent = false;
        poller::directory<std::string, std::string> devices{[&](const bool urgent) {
            ++loads;
            last_urgent = urgent;
            if (failing) throw poller::poll_error{"no list"};
            return std::map<std::string, std::string>{{"d1", "imei1"}, {"d2", "imei2"}};
        }, 3600s, 0ms};
        CHECK(!devices.find("d1"));
        devices.reload();
        CHECK_EQ(loads, 1);
        CHECK_EQ(devices.find("d1").value_or(""), std::string{"imei1"});
        CHECK_EQ(devices.size(), std::size_t{2});
        devices.reload_if_stale();
        CHECK_EQ(loads, 1); // fresh
        failing = true;
        CHECK_THROWS_AS(devices.reload(), poller::poll_error);
        CHECK_EQ(devices.find("d2").value_or(""), std::string{"imei2"}); // the last list stays
    }

    SECTION("An unknown id loads the list again (urgently), at most once per unknown_reload");
    {
        int loads = 0;
        bool urgent_load = false;
        std::map<std::string, std::string> list{{"d1", "imei1"}};
        std::vector<std::string> unknown;
        poller::directory<std::string, std::string> devices{[&](const bool urgent) {
            ++loads;
            urgent_load = urgent;
            return list;
        }, 3600s, 50ms};
        devices.on_unknown_id = [&unknown](const std::string &id) { unknown.push_back(id); };
        devices.reload();
        list["d9"] = "imei9";
        CHECK(!devices.find_or_reload("d9")); // the list is younger than 50 ms
        CHECK_EQ(loads, 1);
        std::this_thread::sleep_for(60ms);
        CHECK_EQ(devices.find_or_reload("d9").value_or(""), std::string{"imei9"});
        CHECK_EQ(loads, 2);
        CHECK(urgent_load);
        CHECK_EQ(unknown.size(), std::size_t{1});
        CHECK(!devices.find_or_reload("d10")); // just loaded
        CHECK_EQ(loads, 2);
    }

    SECTION("A stale list whose load fails is tried again after retry_in, not at every call");
    {
        int loads = 0;
        poller::directory<int, int> units{[&](bool) -> std::map<int, int> {
            ++loads;
            throw poller::poll_error{"down"};
        }, 1s, 0ms};
        CHECK_THROWS_AS(units.reload_if_stale(60s), poller::poll_error);
        CHECK_NOTHROW(units.reload_if_stale(60s)); // not yet
        CHECK_EQ(loads, 1);
        poller::directory<int, int> again{[&](bool) -> std::map<int, int> {
            ++loads;
            throw poller::poll_error{"down"};
        }, 1s, 0ms};
        CHECK_THROWS_AS(again.reload_if_stale(), poller::poll_error);
        CHECK_THROWS_AS(again.reload_if_stale(), poller::poll_error); // no retry_in: every call
        CHECK_EQ(loads, 3);
    }

    TEST_SUMMARY();
}
