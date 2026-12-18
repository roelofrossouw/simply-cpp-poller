#include <sc/poller/http.h>

#include <sc/http/client.h>

#include <algorithm>

namespace sc::poller {
    using namespace std::chrono_literals;

    rate_limiter::rate_limiter(const int per_minute, stop_signal &stop, const int burst, const int reserve, const clock::time_point start)
        : per_second_(per_minute / 60.0), capacity_(burst), reserve_(reserve), stop_(stop), last_(start) {
    }

    rate_limiter::clock::duration rate_limiter::try_acquire(const bool priority, const clock::time_point now) {
        const double floor = priority ? 0 : reserve_;
        const std::lock_guard lock{mutex_};
        if (now > last_) {
            tokens_ = std::min(capacity_, tokens_ + std::chrono::duration<double>(now - last_).count() * per_second_);
            last_ = now;
        }
        if (now >= blocked_until_ && tokens_ >= floor + 1) {
            tokens_ -= 1;
            return clock::duration::zero();
        }
        const auto refill = std::chrono::duration_cast<clock::duration>(std::chrono::duration<double>((floor + 1 - tokens_) / per_second_));
        return std::max({blocked_until_ - now, refill, clock::duration{1}});
    }

    void rate_limiter::acquire(const bool priority) {
        while (true) {
            const auto wait = try_acquire(priority, clock::now());
            if (wait == clock::duration::zero()) return;
            if (stop_.wait_for(std::clamp<clock::duration>(wait, 50ms, 1s))) throw stopped{};
        }
    }

    void rate_limiter::block_for(const clock::duration pause, const clock::time_point now) {
        const std::lock_guard lock{mutex_};
        blocked_until_ = std::max(blocked_until_, now + pause);
        tokens_ = 0;
        last_ = std::max(last_, now); // the bucket refills from now, not from the last request
    }

    json_api::json_api(http_settings settings, stop_signal &stop, request_counts &counts)
        : settings_(std::move(settings)), stop_(stop), counts_(counts) {
        while (!settings_.base_url.empty() && settings_.base_url.back() == '/') settings_.base_url.pop_back();
    }

    json json_api::get(const std::string &path, const std::vector<std::pair<std::string, std::string>> &query, const bool priority) {
        std::string target = path;
        for (std::size_t i = 0; i < query.size(); ++i)
            target += (i == 0 ? '?' : '&') + percent_encode(query[i].first) + '=' + percent_encode(query[i].second);
        const auto give_up = [this](const std::string &message) {
            ++counts_.errors;
            return poll_error{message};
        };

        std::string last_error;
        for (int attempt = 1; attempt <= settings_.attempts; ++attempt) {
            if (stop_.requested()) throw stopped{};
            if (settings_.before_request) settings_.before_request(priority);
            sc::http::client request{settings_.base_url + target};
            for (const auto &[name, value]: settings_.headers) request.header(name, value);
            request.header("Accept", "application/json");
            request.header("User-Agent", settings_.user_agent);
            request.timeout(settings_.timeout_s);
            ++counts_.requests;
            const auto body = request.get();
            const long status = request.status();
            log::write(sc::log_level::info, "GET " + target + ": " + std::to_string(status) + ", " + std::to_string(body.size()) + " bytes");
            log::write(sc::log_level::debug, "GET " + target + " body: " + body);

            if (status >= 200 && status < 300) {
                if (body.empty()) return nullptr;
                try {
                    return json::parse(body);
                } catch (const json::exception &error) {
                    throw give_up("Bad JSON from " + path + ": " + error.what());
                }
            }
            if (status == 404 && settings_.not_found_is_null) return nullptr;
            if (status == 401 || status == 403)
                throw fatal_error{settings_.refused ? settings_.refused(status, path, body) : std::to_string(status) + " on " + path + ": " + shortened(body)};
            std::chrono::seconds pause{2 * attempt};
            if (status == 429) {
                ++counts_.rate_limited;
                pause = retry_after(request.response_headers());
                last_error = "429";
                if (settings_.on_rate_limited) {
                    log::write(sc::log_level::warning, "429 rate limited on " + path + "; pausing all calls for " + seconds_text(pause));
                    settings_.on_rate_limited(pause);
                    continue; // before_request waits
                }
                log::write(sc::log_level::warning, "429 rate limited on " + path + "; pausing " + seconds_text(pause));
            } else {
                if (status != 0 && status < 500) throw give_up(std::to_string(status) + " on " + path + ": " + shortened(body));
                last_error = status == 0 ? "no answer (" + request.error() + ")" : std::to_string(status) + " " + shortened(body);
                log::write(sc::log_level::warning, last_error + " on " + path + " (attempt " + std::to_string(attempt) + ")");
            }
            if (attempt < settings_.attempts && stop_.wait_for(pause)) throw stopped{};
        }
        throw give_up(path + ": gave up after " + std::to_string(settings_.attempts) + " attempts (" + last_error + ")");
    }
}
