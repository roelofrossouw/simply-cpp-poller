#pragma once

#include <sc/poller/output.h>
#include <sc/poller/poller.h>

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// The figures for monitoring: GET /status's JSON and the same in Prometheus' text format for GET
// /metrics.
namespace sc::poller {
    enum class metric_kind { gauge, counter };

    // How a figure of /status shows in /metrics.
    struct metric {
        std::string figure;                     // its name in /status: "vehicles", "uptime_s"
        std::string name;                       // without the prefix: "vehicles", "uptime_seconds"
        metric_kind kind = metric_kind::counter;
        std::string help;                       // the HELP line; none when empty
    };

    // Each number in figures but "version" as <prefix><name>: the TYPE line (after a HELP line when
    // its metric has help), then the value. A figure without a metric in metrics is the counter
    // <figure>_total; uptime_s without one is the gauge uptime_seconds.
    // GET /status's figures: version and uptime_s, then the poller's own (in their order), then
    // kafka_delivered and kafka_failed when kafka is set.
    [[nodiscard]] json status_figures(std::string_view version, std::chrono::seconds uptime, const json &own,
                                      const std::optional<delivery> &kafka = std::nullopt);

    [[nodiscard]] std::string metrics_text(const json &figures, std::string_view prefix, const std::vector<metric> &metrics);
}
