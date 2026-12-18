#include <sc/poller/poller.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <ctime>
#include <iostream>

namespace sc::poller {
    namespace {
        std::string format(const system_clock::time_point moment, const bool milliseconds) {
            const auto since = moment.time_since_epoch();
            const auto seconds = std::chrono::floor<std::chrono::seconds>(since);
            const std::time_t whole = seconds.count();
            std::tm parts{};
            gmtime_r(&whole, &parts);
            char text[40];
            std::strftime(text, sizeof text, "%Y-%m-%dT%H:%M:%S", &parts);
            std::string out = text;
            if (milliseconds) {
                const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(since - seconds).count();
                char fraction[24];
                std::snprintf(fraction, sizeof fraction, ".%03lld", static_cast<long long>(ms));
                out += fraction;
            }
            return out + 'Z';
        }
    }

    void log::write(const sc::log_level at, const std::string &text) {
        if (at <= level.load()) std::cerr << text << std::endl;
    }

    void stop_signal::request() {
        {
            const std::lock_guard lock{mutex_};
            requested_ = true;
        }
        changed_.notify_all();
    }

    std::chrono::milliseconds backoff::after(const int failures) const {
        auto pause = initial;
        for (int i = 1; i < failures && pause < longest; ++i) pause *= 2;
        return std::min(pause, longest);
    }

    std::string iso_utc(const system_clock::time_point moment) {
        return format(moment, false);
    }

    std::string iso_utc_ms(const system_clock::time_point moment) {
        return format(moment, true);
    }

    std::string seconds_text(const std::chrono::duration<double> value, const int decimals) {
        char text[32];
        std::snprintf(text, sizeof text, "%.*fs", decimals, value.count());
        return text;
    }

    std::string shortened(std::string text, const std::size_t at_most) {
        if (text.size() > at_most) text.resize(at_most);
        for (auto &c: text)
            if (c == '\n' || c == '\r') c = ' ';
        return text;
    }

    std::string percent_encode(const std::string_view text) {
        static constexpr char hex[] = "0123456789ABCDEF";
        std::string encoded;
        for (const unsigned char c: text) {
            if (std::isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~') {
                encoded += static_cast<char>(c);
            } else {
                encoded += '%';
                encoded += hex[c >> 4];
                encoded += hex[c & 15];
            }
        }
        return encoded;
    }

    std::chrono::seconds retry_after(const std::map<std::string, std::string> &headers) {
        for (const char *name: {"retry-after", "ratelimit-reset"}) {
            const auto found = headers.find(name);
            if (found == headers.end()) continue;
            try {
                std::size_t used = 0;
                const double value = std::stod(found->second, &used);
                if (used == 0 || !std::isfinite(value)) continue;
                return std::chrono::seconds{static_cast<long long>(std::clamp(std::ceil(value), 1.0, 60.0))};
            } catch (const std::exception &) {
                // An HTTP date, or nonsense: try the next one.
            }
        }
        return std::chrono::seconds{10};
    }
}
