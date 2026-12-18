#pragma once

// Stand-ins for a poller's source: a scripted one for the runner, and a bare HTTP server for the
// JSON client, both on this machine only.

#include <sc/poller/poller.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// A source that answers each round with the next scripted outcome (then "ok" for ever), and
// remembers when each round started.
class fake_source {
public:
    enum class outcome { ok, fails, fatal };

    explicit fake_source(std::deque<outcome> script = {}) : script_(std::move(script)) {
    }

    // One round: throws sc::poller::poll_error or fatal_error as scripted.
    void poll() {
        outcome next = outcome::ok;
        {
            const std::lock_guard lock{mutex_};
            starts_.push_back(std::chrono::steady_clock::now());
            if (!script_.empty()) {
                next = script_.front();
                script_.pop_front();
            }
        }
        if (next == outcome::fails) throw sc::poller::poll_error{"the source failed"};
        if (next == outcome::fatal) throw sc::poller::fatal_error{"the source refused the credentials"};
    }

    [[nodiscard]] std::vector<std::chrono::steady_clock::time_point> starts() const {
        const std::lock_guard lock{mutex_};
        return starts_;
    }

    [[nodiscard]] std::size_t rounds() const {
        const std::lock_guard lock{mutex_};
        return starts_.size();
    }

private:
    mutable std::mutex mutex_;
    std::deque<outcome> script_;
    std::vector<std::chrono::steady_clock::time_point> starts_;
};

// Waits up to timeout for done().
template<typename Done>
bool eventually(Done done, const std::chrono::milliseconds timeout = std::chrono::seconds{5}) {
    const auto until = std::chrono::steady_clock::now() + timeout;
    while (!done()) {
        if (std::chrono::steady_clock::now() > until) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds{5});
    }
    return true;
}

// A bare HTTP server on 127.0.0.1: it answers each request with the next of responses, the last
// one again once they run out, and keeps each request's head.
class canned_http {
public:
    explicit canned_http(std::vector<std::string> responses) : responses_(std::move(responses)) {
        listener_ = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = 0;
        socklen_t length = sizeof address;
        if (bind(listener_, reinterpret_cast<sockaddr *>(&address), sizeof address) != 0 || listen(listener_, 8) != 0 ||
            getsockname(listener_, reinterpret_cast<sockaddr *>(&address), &length) != 0)
            throw std::runtime_error("canned_http: no socket");
        port_ = ntohs(address.sin_port);
        serving_ = std::thread{[this] { serve(); }};
    }

    ~canned_http() {
        stopping_ = true;
        shutdown(listener_, SHUT_RDWR);
        close(listener_);
        serving_.join();
    }

    [[nodiscard]] std::string base_url() const { return "http://127.0.0.1:" + std::to_string(port_) + "/v1/"; }
    [[nodiscard]] std::vector<std::string> requests() const {
        const std::lock_guard lock{mutex_};
        return requests_;
    }

    static std::string response(const int status, const std::string &reason, const std::string &body, const std::string &headers = {}) {
        return "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\nContent-Type: application/json\r\nContent-Length: " +
               std::to_string(body.size()) + "\r\nConnection: close\r\n" + headers + "\r\n" + body;
    }

private:
    void serve() {
        while (!stopping_) {
            const int connection = accept(listener_, nullptr, nullptr);
            if (connection < 0) return;
            std::string request;
            char buffer[4096];
            while (request.find("\r\n\r\n") == std::string::npos) {
                const auto got = recv(connection, buffer, sizeof buffer, 0);
                if (got <= 0) break;
                request.append(buffer, static_cast<std::size_t>(got));
            }
            std::size_t index;
            {
                const std::lock_guard lock{mutex_};
                index = requests_.size();
                requests_.push_back(request.substr(0, request.find("\r\n\r\n")));
            }
            const auto &reply = responses_[std::min(index, responses_.size() - 1)];
            send(connection, reply.data(), reply.size(), 0);
            close(connection);
        }
    }

    std::vector<std::string> responses_;
    int listener_ = -1;
    int port_ = 0;
    std::atomic<bool> stopping_{false};
    mutable std::mutex mutex_;
    std::vector<std::string> requests_;
    std::thread serving_;
};
