// The schedule against a fake source: pacing, failures and backoff, the session, the watchdog,
// the progress line, fatal errors and stopping.
#include <sc/poller/runner.h>

#include "fake_source.h"
#include "sc_test.h"

#include <atomic>
#include <thread>

namespace {
    using namespace std::chrono_literals;
    namespace poller = sc::poller;
    using outcome = fake_source::outcome;

    std::chrono::milliseconds gap(const std::vector<std::chrono::steady_clock::time_point> &starts, const std::size_t i) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(starts[i] - starts[i - 1]);
    }
}

int main() {
    poller::log::level = sc::log_level::emergency; // the failures below are expected

    SECTION("from_start: rounds every interval, the round's own time included");
    {
        fake_source source;
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 40ms, .round = [&] {
            source.poll();
            std::this_thread::sleep_for(15ms);
        }}}});
        polling.start();
        CHECK(eventually([&] { return source.rounds() >= 4; }));
        polling.stop();
        const auto starts = source.starts();
        for (std::size_t i = 1; i < 4; ++i) CHECK_BETWEEN(gap(starts, i).count(), 35, 80);
        CHECK(!polling.failed());
    }

    SECTION("after_end: the interval counts from the round's end");
    {
        fake_source source;
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 40ms, .round = [&] {
            source.poll();
            std::this_thread::sleep_for(30ms);
        }, .paced = poller::pacing::after_end}}});
        polling.start();
        CHECK(eventually([&] { return source.rounds() >= 3; }));
        polling.stop();
        const auto starts = source.starts();
        for (std::size_t i = 1; i < 3; ++i) CHECK_BETWEEN(gap(starts, i).count(), 65, 130);
    }

    SECTION("A failed round is logged and the pacing kept; the next one goes on");
    {
        fake_source source{{outcome::fails, outcome::fails, outcome::ok}};
        std::vector<int> after;
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 20ms, .round = [&] { source.poll(); },
                                  .after = [&after](const int failures) { after.push_back(failures); }}}});
        polling.start();
        CHECK(eventually([&] { return source.rounds() >= 4; }));
        polling.stop();
        CHECK(after.size() >= 4);
        if (after.size() >= 4) {
            CHECK_EQ(after[0], 1);
            CHECK_EQ(after[1], 2);
            CHECK_EQ(after[2], 0);
        }
        CHECK(!polling.failed());
    }

    SECTION("failed sets the pause after a failed round: a backoff");
    {
        fake_source source{{outcome::fails, outcome::fails, outcome::fails, outcome::ok}};
        const poller::backoff pause{20ms, 60ms};
        std::vector<int> failures_seen;
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 1ms, .round = [&] { source.poll(); },
                                  .paced = poller::pacing::after_end,
                                  .failed = [&](const std::exception &error, const int failures) -> std::optional<std::chrono::milliseconds> {
                                      CHECK_EQ(std::string{error.what()}, std::string{"the source failed"});
                                      failures_seen.push_back(failures);
                                      return pause.after(failures);
                                  }}}});
        polling.start();
        CHECK(eventually([&] { return source.rounds() >= 5; }));
        polling.stop();
        const auto starts = source.starts();
        CHECK_BETWEEN(gap(starts, 1).count(), 18, 60);  // 20 ms
        CHECK_BETWEEN(gap(starts, 2).count(), 38, 90);  // 40 ms
        CHECK_BETWEEN(gap(starts, 3).count(), 58, 120); // 60 ms, the longest
        CHECK_BETWEEN(gap(starts, 4).count(), 0, 30);   // the interval again after a round that worked
        CHECK_EQ(failures_seen.size(), std::size_t{3});
    }

    SECTION("The session: opened before the first round, dropped after a failed one and opened again");
    {
        fake_source source{{outcome::ok, outcome::fails, outcome::ok}};
        int opens = 0, closes = 0;
        bool open_fails = false;
        poller::session login{[&] {
            ++opens;
            if (open_fails) throw poller::poll_error{"login failed"};
        }, [&] { ++closes; }};
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 10ms, .round = [&] {
            CHECK(login.is_open());
            source.poll();
        }, .needs = &login}}});
        polling.start();
        CHECK(eventually([&] { return source.rounds() >= 3; }));
        polling.stop();
        CHECK_EQ(opens, 2);
        CHECK_EQ(closes, 1);

        open_fails = true;
        login.drop();
        CHECK_THROWS_AS(login.ensure(), poller::poll_error);
        CHECK(!login.is_open());
        open_fails = false;
        login.ensure();
        login.ensure();
        CHECK(login.is_open());
        CHECK_EQ(opens, 4);
    }

    SECTION("Tasks on one lane take turns, each at its own interval");
    {
        fake_source fast, slow;
        poller::runner polling;
        polling.add({"Polling", {{.name = "Fast", .interval = 10ms, .round = [&] { fast.poll(); }},
                                 {.name = "Slow", .interval = 50ms, .round = [&] { slow.poll(); }}}});
        polling.start();
        CHECK(eventually([&] { return slow.rounds() >= 3; }));
        polling.stop();
        CHECK(fast.rounds() >= 3 * slow.rounds() - 2);
        CHECK(!fast.starts().empty() && !slow.starts().empty() && fast.starts()[0] <= slow.starts()[0]); // in the order given
    }

    SECTION("The watchdog: after each round of a task that beats, and after each progress line");
    {
        fake_source source{{outcome::fails}};
        std::atomic<int> beats{0};
        std::atomic<int> lines{0};
        poller::runner polling;
        polling.add({"Polling", {{.name = "Poll", .interval = 10ms, .round = [&] { source.poll(); }, .beats = true}}});
        polling.progress(15ms, [&lines] {
            ++lines;
            return std::string{"Last minute: ..."};
        });
        polling.start({}, [&beats] { ++beats; });
        CHECK(eventually([&] { return source.rounds() >= 5 && lines >= 2; }));
        polling.stop();
        CHECK(beats.load() >= static_cast<int>(source.rounds()) + lines.load() - 1);
    }

    SECTION("A fatal error stops every lane, calls on_fatal and leaves failed()");
    {
        fake_source broken{{outcome::ok, outcome::fatal}};
        fake_source other;
        std::atomic<int> fatal{0};
        poller::runner polling;
        polling.add({"Positions", {{.name = "Poll", .interval = 10ms, .round = [&] { broken.poll(); }}}});
        polling.add({"Incidents", {{.name = "Poll", .interval = 10ms, .round = [&] { other.poll(); }}}});
        polling.start([&fatal] { ++fatal; });
        CHECK(eventually([&] { return fatal.load() == 1; }));
        CHECK(polling.failed());
        CHECK(polling.stopping().requested());
        polling.stop();
        const auto rounds = other.rounds();
        std::this_thread::sleep_for(30ms);
        CHECK_EQ(other.rounds(), rounds); // stopped too
        CHECK_EQ(broken.rounds(), std::size_t{2});
    }

    SECTION("stop() ends a long wait and a round waiting on stopping()");
    {
        poller::runner polling;
        std::atomic<bool> in_round{false};
        polling.add({"Polling", {{.name = "Poll", .interval = 1h, .round = [&] {
            in_round = true;
            if (polling.stopping().wait_for(1h)) throw poller::stopped{};
        }}}});
        polling.start();
        CHECK(eventually([&] { return in_round.load(); }));
        const auto started = std::chrono::steady_clock::now();
        polling.stop();
        CHECK(std::chrono::steady_clock::now() - started < 2s);
        CHECK(!polling.failed());
    }

    TEST_SUMMARY();
}
