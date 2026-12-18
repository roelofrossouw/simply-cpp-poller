#include <sc/poller/runner.h>

#include <algorithm>

namespace sc::poller {
    session::session(std::function<void()> open, std::function<void()> close)
        : open_session_(std::move(open)), close_session_(std::move(close)) {
    }

    void session::ensure() {
        if (open_) return;
        try {
            open_session_();
        } catch (...) {
            drop();
            throw;
        }
        open_ = true;
    }

    void session::drop() {
        open_ = false;
        if (close_session_) close_session_();
    }

    runner::~runner() {
        stop();
    }

    void runner::add(lane polling) {
        lanes_.push_back(std::move(polling));
    }

    void runner::progress(const std::chrono::milliseconds every, std::function<std::string()> line) {
        progress_every_ = every;
        progress_line_ = std::move(line);
    }

    void runner::start(std::function<void()> on_fatal, std::function<void()> on_progress) {
        on_fatal_ = std::move(on_fatal);
        on_progress_ = std::move(on_progress);
        for (const auto &polling: lanes_) threads_.emplace_back([this, &polling] { run_lane(polling); });
        if (progress_line_) threads_.emplace_back([this] { run_progress(); });
    }

    void runner::stop() {
        stop_.request();
        for (auto &thread: threads_)
            if (thread.joinable()) thread.join();
        threads_.clear();
    }

    void runner::run_lane(const lane &polling) {
        try {
            const auto count = polling.tasks.size();
            std::vector<steady_clock::time_point> next(count, steady_clock::now());
            std::vector<int> failures(count, 0);
            while (!stop_.requested() && count > 0) {
                const auto now = steady_clock::now();
                for (std::size_t i = 0; i < count; ++i) {
                    if (now < next[i] || stop_.requested()) continue;
                    const auto &each = polling.tasks[i];
                    if (each.paced == pacing::from_start) next[i] = now + each.interval;
                    std::optional<std::chrono::milliseconds> pause;
                    try {
                        if (each.needs) each.needs->ensure();
                        each.round();
                        failures[i] = 0;
                    } catch (const stopped &) {
                        throw;
                    } catch (const fatal_error &) {
                        throw;
                    } catch (const std::exception &error) {
                        if (each.needs) each.needs->drop();
                        ++failures[i];
                        if (each.failed) pause = each.failed(error, failures[i]);
                        else log::write(sc::log_level::warning, each.name + " failed: " + error.what());
                    }
                    if (each.after) each.after(failures[i]);
                    if (each.beats && on_progress_) on_progress_();
                    if (pause) next[i] = steady_clock::now() + *pause;
                    else if (each.paced == pacing::after_end) next[i] = steady_clock::now() + each.interval;
                }
                const auto due = *std::ranges::min_element(next);
                stop_.wait_for(std::max<steady_clock::duration>(due - steady_clock::now(), steady_clock::duration::zero()));
            }
            return;
        } catch (const stopped &) {
            return;
        } catch (const fatal_error &error) {
            log::write(sc::log_level::error, polling.name + ": " + error.what() + ". Stopping.");
        } catch (const std::exception &error) {
            log::write(sc::log_level::error, polling.name + " crashed: " + error.what() + ". Stopping.");
        }
        failed_ = true;
        stop_.request();
        if (on_fatal_) on_fatal_();
    }

    void runner::run_progress() {
        while (!stop_.wait_for(progress_every_)) {
            log::write(sc::log_level::error, progress_line_());
            if (on_progress_) on_progress_();
        }
    }
}
