// The sink's bookkeeping and the figures in Prometheus' text format.
#include <sc/poller/figures.h>
#include <sc/poller/output.h>

#include "sc_test.h"

#include <stdexcept>

int main() {
    using namespace std::chrono_literals;
    namespace poller = sc::poller;
    poller::log::level = sc::log_level::emergency;

    SECTION("Records the sink takes are counted; refused ones dropped and counted");
    {
        std::vector<std::pair<std::string, std::string>> taken;
        bool refusing = false;
        poller::delivery confirmed{10, 1};
        poller::output out{[&](const std::string &key, const std::string &value) {
            if (refusing) throw std::runtime_error("Local: Queue full");
            taken.emplace_back(key, value);
        }, [&confirmed] { return confirmed; }};
        std::atomic<std::uint64_t> positions{0};
        CHECK(out.send("A", "{}", positions));
        CHECK(out.send("B", "{}"));
        refusing = true;
        CHECK(!out.send("C", "{}", positions));
        CHECK(!out.send("D", "{}", positions));
        CHECK_EQ(positions.load(), std::uint64_t{1});
        CHECK_EQ(taken.size(), std::size_t{2});
        CHECK_EQ(out.dropped(), std::uint64_t{2});
        const auto delivered = out.delivered();
        CHECK(delivered && delivered->delivered == 10);
        CHECK_EQ(out.progress(), std::string{"; Kafka 10 delivered, 1 failed, 2 refused"});
        confirmed = {25, 1};
        CHECK_EQ(out.progress(), std::string{"; Kafka 15 delivered, 0 failed, 0 refused"});
    }

    SECTION("Without delivery counts: no Kafka part in the progress line");
    {
        poller::output out{[](const std::string &, const std::string &) {}};
        CHECK(!out.delivered());
        CHECK(out.progress().empty());
    }

    SECTION("since_last: what a counter grew by between lines");
    {
        poller::since_last requests;
        CHECK_EQ(requests(5), std::uint64_t{5});
        CHECK_EQ(requests(12), std::uint64_t{7});
        CHECK_EQ(requests.text(12), std::string{"0"});
    }

    SECTION("metrics_text: gauges, counters, HELP lines only where given, version left out");
    {
        const poller::json figures{{"version", "1.2.3"}, {"uptime_s", 42}, {"devices", 7}, {"positions", 100},
                                   {"poll_ms", 12}, {"name", "not a number"}};
        const auto text = poller::metrics_text(figures, "vms_", {{"devices", "devices", poller::metric_kind::gauge, {}},
                                                                 {"poll_ms", "poll_milliseconds", poller::metric_kind::gauge, "How long the last poll took"}});
        CHECK_EQ(text, std::string{"# TYPE vms_uptime_seconds gauge\nvms_uptime_seconds 42\n"
                                   "# TYPE vms_devices gauge\nvms_devices 7\n"
                                   "# TYPE vms_positions_total counter\nvms_positions_total 100\n"
                                   "# HELP vms_poll_milliseconds How long the last poll took\n"
                                   "# TYPE vms_poll_milliseconds gauge\nvms_poll_milliseconds 12\n"});
        const auto with_help = poller::metrics_text(poller::json{{"uptime_s", 1}}, "x_",
                                                    {{"uptime_s", "uptime_seconds", poller::metric_kind::gauge, "Seconds since x started"}});
        CHECK_EQ(with_help, std::string{"# HELP x_uptime_seconds Seconds since x started\n# TYPE x_uptime_seconds gauge\nx_uptime_seconds 1\n"});
    }

    TEST_SUMMARY();

    SECTION("status_figures: version and uptime first, the poller's own in order, then Kafka");
    {
        const auto own = [] { return sc::poller::json{{"vehicles", 3}, {"positions", 10}}; };
        // A temporary as the poller's figures, as serve() gets them.
        const auto values = sc::poller::status_figures("1.2.3", std::chrono::seconds{5}, own(), sc::poller::delivery{7, 1});
        CHECK_EQ(values.dump(), std::string{R"({"version":"1.2.3","uptime_s":5,"vehicles":3,"positions":10,"kafka_delivered":7,"kafka_failed":1})"});
        CHECK_EQ(sc::poller::status_figures("1", std::chrono::seconds{0}, nullptr).dump(), std::string{R"({"version":"1","uptime_s":0})"});
    }
}
