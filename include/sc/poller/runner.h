#pragma once

#include <sc/poller/poller.h>

#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

// The schedule: rounds of polling on threads of their own, paced, with what happens when one fails,
// a login they need, the progress line and a clean stop.
namespace sc::poller {
    // How the interval between rounds is measured.
    enum class pacing {
        from_start, // from one round's start to the next one's (a round longer than that is followed at once)
        after_end,  // from one round's end to the next one's start
    };

    // A login the rounds need (a session id, a token): opened before a round when it isn't open,
    // dropped when a round fails, so the next round opens it again. Used by one thread at a time.
    class session {
    public:
        // open logs in and throws when it can't; close forgets the login (may be empty).
        explicit session(std::function<void()> open, std::function<void()> close = {});

        // Opens it unless it is open. Throws what open throws; it stays closed then (close is called).
        void ensure();
        // Forgets it: close is called and the next ensure() opens it again.
        void drop();
        [[nodiscard]] bool is_open() const { return open_; }

    private:
        std::function<void()> open_session_;
        std::function<void()> close_session_;
        bool open_ = false;
    };

    // One kind of round: a poll of the source.
    struct task {
        // For the log: a failed round is "<name> failed: <what>" unless failed says otherwise.
        std::string name;
        std::chrono::milliseconds interval{std::chrono::seconds{30}};
        // One round. Throws poll_error (or any exception) when it fails, fatal_error when polling
        // can't go on, stopped when stopping was asked for during it.
        std::function<void()> round;
        pacing paced = pacing::from_start;
        // Opened before each round, dropped after a failed one. Not owned.
        session *needs = nullptr;
        // On a failed round, with the failures in a row so far (1 at the first): the pause before
        // the next round, from this one's end; none keeps the pacing. Unset: the warning above, and
        // the pacing kept.
        std::function<std::optional<std::chrono::milliseconds>(const std::exception &error, int failures)> failed;
        // After each round, failed or not: the failures in a row (0 after a round that worked).
        std::function<void(int failures)> after;
        // Tells the watchdog (the start's on_progress) after each round, failed or not.
        bool beats = false;
    };

    // Tasks that take turns on one thread: each round when it is due, in the order given.
    struct lane {
        // For the log: "<name>: <what>. Stopping." when polling can't go on.
        std::string name;
        std::vector<task> tasks;
    };

    // Runs lanes, each on a thread, and the progress line on another, until stop(). Polling that
    // can't go on (a fatal_error, or an exception from a lane itself) stops them all.
    class runner {
    public:
        runner() = default;
        ~runner();

        runner(const runner &) = delete;
        runner &operator=(const runner &) = delete;

        // Before start().
        void add(lane polling);
        // Before start(): every every, line() is logged (at error, so log_level 3 shows it) and the
        // watchdog told.
        void progress(std::chrono::milliseconds every, std::function<std::string()> line);

        // Starts the threads. on_fatal is called (from a lane's thread) when polling can't go on,
        // on_progress (the watchdog) after each progress line and each round of a task that beats.
        void start(std::function<void()> on_fatal = {}, std::function<void()> on_progress = {});
        // Asks every thread to stop and waits for them.
        void stop();

        // Asked by stop() and by polling that can't go on; rounds wait on it.
        [[nodiscard]] stop_signal &stopping() { return stop_; }
        [[nodiscard]] bool failed() const { return failed_.load(); }

    private:
        void run_lane(const lane &polling);
        void run_progress();

        stop_signal stop_;
        std::vector<lane> lanes_;
        std::chrono::milliseconds progress_every_{0};
        std::function<std::string()> progress_line_;
        std::function<void()> on_fatal_;
        std::function<void()> on_progress_;
        std::atomic<bool> failed_{false};
        std::vector<std::thread> threads_;
    };
}
