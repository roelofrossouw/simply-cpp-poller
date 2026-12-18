#pragma once

#include <sc/poller/poller.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>

// Where the records go: a sink takes one record (key and value) at a time.
namespace sc::poller {
    // Takes one record. Throws when it refuses it (a full queue); the record is then dropped.
    using sink = std::function<void(const std::string &key, const std::string &value)>;

    // What a sink has delivered and failed to deliver so far (Kafka's confirmations).
    struct delivery {
        std::uint64_t delivered = 0;
        std::uint64_t failed = 0;
    };
    using delivery_counts = std::function<delivery()>;

    // A sink with its bookkeeping: refused records are counted and dropped, and logged (at error)
    // when the refusals start and at most once a minute while they go on. Safe to share between
    // threads.
    class output {
    public:
        // name is the sink's for the log: "Kafka refused a record, dropped (3 so far): ...".
        explicit output(sink to, delivery_counts counts = {}, std::string name = "Kafka");

        // Hands the record to the sink: true when it took it.
        bool send(const std::string &key, const std::string &value);
        // The same, counting a record taken in sent.
        bool send(const std::string &key, const std::string &value, std::atomic<std::uint64_t> &sent);

        [[nodiscard]] std::uint64_t dropped() const { return dropped_.load(); }
        // The sink's counts, none without them.
        [[nodiscard]] std::optional<delivery> delivered() const;

        // For the progress line, from one thread: "; Kafka 12 delivered, 0 failed, 0 refused" since
        // the last call; empty without delivery counts.
        std::string progress();

    private:
        sink sink_;
        delivery_counts counts_;
        std::string name_;
        std::atomic<std::uint64_t> dropped_{0};
        std::mutex refused_mutex_;
        bool refusing_ = false;
        steady_clock::time_point refusal_reported_{};
        delivery progress_last_;
        std::uint64_t progress_dropped_ = 0;
    };

    // The difference between progress lines of a counter that only grows.
    class since_last {
    public:
        // What value grew by since the last call (the first: since 0).
        std::uint64_t operator()(std::uint64_t value);
        // The same as text.
        std::string text(std::uint64_t value);

    private:
        std::uint64_t last_ = 0;
    };
}
