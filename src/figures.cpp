#include <sc/poller/figures.h>

#include <algorithm>

namespace sc::poller {
    std::string metrics_text(const json &figures, const std::string_view prefix, const std::vector<metric> &metrics) {
        static const metric uptime{"uptime_s", "uptime_seconds", metric_kind::gauge, {}};
        std::string out;
        for (const auto &[name, value]: figures.items()) {
            if (name == "version" || !value.is_number()) continue;
            const auto found = std::ranges::find(metrics, name, &metric::figure);
            const metric *known = found != metrics.end() ? &*found : name == uptime.figure ? &uptime : nullptr;
            const std::string metric_name = std::string{prefix} + (known ? known->name : name + "_total");
            const bool gauge = known && known->kind == metric_kind::gauge;
            if (known && !known->help.empty()) out += "# HELP " + metric_name + " " + known->help + "\n";
            out += "# TYPE " + metric_name + (gauge ? " gauge\n" : " counter\n") + metric_name + " " + value.dump() + "\n";
        }
        return out;
    }
}
