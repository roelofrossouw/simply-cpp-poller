#include <sc/poller/output.h>

namespace sc::poller {
    output::output(sink to, delivery_counts counts, std::string name)
        : sink_(std::move(to)), counts_(std::move(counts)), name_(std::move(name)) {
    }

    bool output::send(const std::string &key, const std::string &value) {
        try {
            sink_(key, value);
            const std::lock_guard lock{refused_mutex_};
            refusing_ = false;
            return true;
        } catch (const std::exception &error) {
            const auto dropped = ++dropped_;
            const auto now = steady_clock::now();
            {
                const std::lock_guard lock{refused_mutex_};
                if (refusing_ && now - refusal_reported_ < std::chrono::minutes{1}) return false;
                refusing_ = true;
                refusal_reported_ = now;
            }
            log::write(sc::log_level::error, name_ + " refused a record, dropped (" + std::to_string(dropped) + " so far): " + error.what());
            return false;
        }
    }

    bool output::send(const std::string &key, const std::string &value, std::atomic<std::uint64_t> &sent) {
        if (!send(key, value)) return false;
        ++sent;
        return true;
    }

    std::optional<delivery> output::delivered() const {
        if (!counts_) return std::nullopt;
        return counts_();
    }

    std::string output::progress() {
        if (!counts_) return {};
        const auto now = counts_();
        const auto dropped = dropped_.load();
        std::string line = "; " + name_ + " " + std::to_string(now.delivered - progress_last_.delivered) + " delivered, " +
                           std::to_string(now.failed - progress_last_.failed) + " failed, " +
                           std::to_string(dropped - progress_dropped_) + " refused";
        progress_last_ = now;
        progress_dropped_ = dropped;
        return line;
    }

    std::uint64_t since_last::operator()(const std::uint64_t value) {
        const auto difference = value - last_;
        last_ = value;
        return difference;
    }

    std::string since_last::text(const std::uint64_t value) {
        return std::to_string((*this)(value));
    }
}
