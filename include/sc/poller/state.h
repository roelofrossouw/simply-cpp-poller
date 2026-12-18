#pragma once

#include <sc/poller/poller.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

// What a poller remembers per device between polls: what it last sent, what it already sent, when
// it last heard from it, and the source's device list.
namespace sc::poller {
    // Whether a device moved on: its fingerprint (the time and coordinates of its newest position,
    // say) differs from the last one. Only the polling thread uses it.
    template<typename Key>
    class change_tracker {
    public:
        // True the first time and whenever the fingerprint differs from the last; it is kept.
        bool changed(const Key &device, std::string fingerprint) {
            auto &last = last_[device];
            if (last == fingerprint) return false;
            last = std::move(fingerprint);
            return true;
        }

        [[nodiscard]] std::size_t size() const { return last_.size(); }

    private:
        std::map<Key, std::string> last_;
    };

    // Records already sent, for sources that answer some twice (overlapping windows): each is
    // remembered for keep, then forgotten. Only the polling thread uses it.
    template<typename Key>
    class seen_records {
    public:
        explicit seen_records(const std::chrono::seconds keep) : keep_(keep) {
        }

        // True the first time; false when it was seen within keep.
        bool first(const Key &record, const steady_clock::time_point now) {
            std::erase_if(when_, [&](const auto &entry) { return now - entry.second > keep_; });
            return when_.try_emplace(record, now).second;
        }

        [[nodiscard]] std::size_t size() const { return when_.size(); }

    private:
        std::chrono::seconds keep_;
        std::map<Key, steady_clock::time_point> when_;
    };

    // When each device was last heard from (its newest report), for "devices reporting" figures read
    // from another thread.
    template<typename Key, typename TimePoint = steady_clock::time_point>
    class last_heard {
    public:
        // Keeps the later of at and what was noted before.
        void note(const Key &device, const TimePoint at) {
            const std::lock_guard lock{mutex_};
            const auto [entry, added] = when_.try_emplace(device, at);
            if (!added) entry->second = std::max(entry->second, at);
        }

        // The devices heard from at since or later.
        [[nodiscard]] std::size_t count_since(const TimePoint since) const {
            const std::lock_guard lock{mutex_};
            return static_cast<std::size_t>(std::ranges::count_if(when_, [since](const auto &entry) { return entry.second >= since; }));
        }

        // The same, forgetting the devices heard from earlier.
        std::size_t forget_before(const TimePoint since) {
            const std::lock_guard lock{mutex_};
            std::erase_if(when_, [since](const auto &entry) { return entry.second < since; });
            return when_.size();
        }

    private:
        mutable std::mutex mutex_;
        std::map<Key, TimePoint> when_;
    };

    // The source's device list (by the source's id), loaded again every refresh and, for an id it
    // doesn't hold, at most once per unknown_reload (likely a device added since). load does the
    // fetching (and its logging) and throws when it fails; the last list stays then. Its urgent is
    // true for a load a caller waits on (an unknown id), for a rate limiter's priority. Safe to share
    // between threads; load runs outside the lock.
    template<typename Key, typename Value>
    class directory {
    public:
        using list = std::map<Key, Value>;

        directory(std::function<list(bool urgent)> load, const std::chrono::seconds refresh,
                  const std::chrono::milliseconds unknown_reload = std::chrono::minutes{1})
            : load_(std::move(load)), refresh_(refresh), unknown_reload_(unknown_reload) {
        }

        // Loads the list now. Throws what load throws.
        void reload(const bool urgent = false) {
            auto loaded = load_(urgent);
            const std::lock_guard lock{mutex_};
            entries_ = std::move(loaded);
            loaded_ = steady_clock::now();
        }

        // Loads it when it is older than refresh. A failed load is tried again at the next call, or
        // with retry_in set, not before that long has passed. Throws what load throws.
        void reload_if_stale(const std::optional<std::chrono::milliseconds> retry_in = std::nullopt) {
            {
                const std::lock_guard lock{mutex_};
                if (steady_clock::now() - loaded_ <= refresh_) return;
            }
            try {
                reload();
            } catch (...) {
                if (retry_in) {
                    const std::lock_guard lock{mutex_};
                    loaded_ = steady_clock::now() - refresh_ + *retry_in;
                }
                throw;
            }
        }

        [[nodiscard]] std::optional<Value> find(const Key &id) const {
            const std::lock_guard lock{mutex_};
            const auto found = entries_.find(id);
            if (found == entries_.end()) return std::nullopt;
            return found->second;
        }

        // find(), loading the list again first when id isn't in it and neither the list nor the last
        // such reload is younger than unknown_reload. Throws what load throws.
        std::optional<Value> find_or_reload(const Key &id) {
            {
                const std::lock_guard lock{mutex_};
                if (const auto found = entries_.find(id); found != entries_.end()) return found->second;
                const auto now = steady_clock::now();
                if (now - loaded_ < unknown_reload_ || now - unknown_at_ < unknown_reload_) return std::nullopt;
                unknown_at_ = now;
            }
            on_unknown(id);
            reload(true);
            return find(id);
        }

        [[nodiscard]] list entries() const {
            const std::lock_guard lock{mutex_};
            return entries_;
        }

        [[nodiscard]] std::size_t size() const {
            const std::lock_guard lock{mutex_};
            return entries_.size();
        }

        // Called before find_or_reload() loads the list for id (to log it); may be empty.
        std::function<void(const Key &id)> on_unknown_id;

    private:
        void on_unknown(const Key &id) const {
            if (on_unknown_id) on_unknown_id(id);
        }

        std::function<list(bool urgent)> load_;
        std::chrono::seconds refresh_;
        std::chrono::milliseconds unknown_reload_;
        mutable std::mutex mutex_;
        list entries_;
        steady_clock::time_point loaded_{};
        steady_clock::time_point unknown_at_{};
    };
}
