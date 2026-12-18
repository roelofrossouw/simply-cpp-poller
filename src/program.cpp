#include <sc/poller/program.h>

#include <sc/poller/kafka.h>

#include <sc/rest-server/server.h>

#include <pthread.h>
#include <unistd.h>

#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <thread>

#ifdef __linux__
#include <sys/socket.h>
#include <sys/un.h>
#endif

namespace sc::poller {
    json structure(const structure_parts &parts) {
        json properties = parts.sections;
        json required = json::array();
        for (const auto &name: parts.required) required.push_back(name);
        if (parts.kafka) {
            required.push_back("kafka");
            properties["kafka"] = {
                {"type", "object"},
                {"additionalProperties", false},
                {"required", {"brokers"}},
                {"properties", {
                    {"brokers", {{"description", "One broker or several, host[:port] ';'-separated (9092 without a port)"}, {"type", "string"}, {"minLength", 1}}},
                    {"topic", {{"description", parts.kafka->topic_description}, {"type", "string"}, {"minLength", 1}, {"default", parts.kafka->topic}}},
                    {"client_id", {{"type", "string"}, {"minLength", 1}, {"default", parts.kafka->client_id}}},
                    {"security_protocol", {{"description", "How it reaches the brokers: plaintext (the default), ssl, sasl_plaintext or sasl_ssl"}, {"type", "string"},
                                           {"enum", {"plaintext", "ssl", "sasl_plaintext", "sasl_ssl"}}, {"default", "plaintext"}}},
                    {"sasl_mechanism", {{"description", "With sasl_*: SCRAM-SHA-512 (the default), SCRAM-SHA-256 or PLAIN"}, {"type", "string"},
                                        {"enum", {"SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"}}, {"default", "SCRAM-SHA-512"}}},
                    {"sasl_username", {{"type", "string"}, {"default", ""}}},
                    {"sasl_password", {{"description", "Keep it in a drop-in"}, {"type", "string"}, {"default", ""}}},
                    {"sasl_password_file", {{"description", "Instead of sasl_password: a root-only file holding just the password"}, {"type", "string"}, {"default", ""}}},
                    {"ssl_ca_location", {{"description", "With ssl / sasl_ssl: a CA file (PEM); empty: the system's CAs"}, {"type", "string"}, {"default", ""}}}}}};
        }
        properties["rest"] = {
            {"description", "The figures for monitoring: GET /status and /metrics (Prometheus)"},
            {"type", "object"},
            {"additionalProperties", false},
            {"properties", {
                {"endpoint", {{"description", "Where to serve them, an IPv4 host:port; empty: not served"}, {"type", "string"}, {"default", parts.rest_endpoint}}}}}};
        properties["service"] = {
            {"type", "object"},
            {"additionalProperties", false},
            {"properties", {
                {"log_level", {{"description", parts.log_level_description}, {"type", "integer"}, {"minimum", 0}, {"maximum", 7}, {"default", 3}}}}}};
        json schema{{"type", "object"}, {"additionalProperties", false}};
        if (!required.empty()) schema["required"] = required;
        schema["properties"] = properties;
        return schema;
    }

    void notify_systemd([[maybe_unused]] const std::string &state) {
#ifdef __linux__
        const char *socket_path = std::getenv("NOTIFY_SOCKET");
        if (!socket_path || !*socket_path || (socket_path[0] != '/' && socket_path[0] != '@')) return;
        sockaddr_un address{};
        address.sun_family = AF_UNIX;
        const auto length = std::strlen(socket_path);
        if (length >= sizeof address.sun_path) return;
        std::memcpy(address.sun_path, socket_path, length);
        if (address.sun_path[0] == '@') address.sun_path[0] = '\0'; // an abstract socket
        const int fd = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (fd < 0) return;
        const auto size = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + length);
        if (::sendto(fd, state.data(), state.size(), MSG_NOSIGNAL, reinterpret_cast<const sockaddr *>(&address), size) < 0)
            std::cerr << "Unable to notify systemd: " << std::strerror(errno) << std::endl;
        ::close(fd);
#endif
    }

    json command_line(const program_info &info) {
        return json{
            {"name", info.name},
            {"description", info.description},
            {"version", info.version},
            {"options", {
                {"config", {{"short", "c"}, {"value", "FILE"}, {"default", info.config_path},
                            {"help", "read the configuration from FILE, and drop-ins from FILE.d/"}}},
                {"once", {{"type", "boolean"}, {"help", info.once_help}}}}}};
    }

    program::program(const sc::params &args, program_info info)
        : info_(std::move(info)), config_file_(args["config"].get<std::string>()), once_(args["once"].get<bool>()) {
        sigemptyset(&stop_signals_);
        sigaddset(&stop_signals_, SIGINT);
        sigaddset(&stop_signals_, SIGTERM);
    }

    bool program::configure(const std::function<void(const sc::config &)> &read) {
        try {
            config_ = sc::config{config_file_, info_.structure};
            if (read) read(config_);
        } catch (const std::exception &error) {
            std::cerr << info_.name << " configuration error: " << error.what() << std::endl;
            return false;
        }
        log::level = sc::log_level_from(config_.as<int>("service.log_level", 3));
        // SIGINT and SIGTERM (systemctl stop) are taken by sigwait() in serve(). Blocked before any
        // thread starts (a Kafka producer's too), so every thread inherits that.
        if (!once_) pthread_sigmask(SIG_BLOCK, &stop_signals_, nullptr);
        return true;
    }

    int program::run(const std::function<int()> &body) const {
        try {
            return body();
        } catch (const std::exception &error) {
            std::cerr << info_.name << " error: " << error.what() << std::endl;
            return 1;
        }
    }

    int program::run_once(const std::function<int()> &once, kafka_output *kafka) const {
        const int status = once();
        if (kafka) {
            if (!kafka->flush()) log::write(sc::log_level::error, "Kafka: not everything was delivered within 10s");
            const auto counts = kafka->delivered();
            log::write(sc::log_level::error, "Kafka: " + std::to_string(counts.delivered) + " delivered, " + std::to_string(counts.failed) + " failed");
        }
        return status;
    }

    int program::serve(const service_settings &how) const {
        // The figures for monitoring, on a thread of their own while it polls ([rest] endpoint).
        const auto started = steady_clock::now();
        const auto figures = [&] {
            json values{{"version", info_.version},
                        {"uptime_s", std::chrono::duration_cast<std::chrono::seconds>(steady_clock::now() - started).count()}};
            if (how.figures)
                for (const auto &[name, value]: how.figures().items()) values[name] = value;
            if (how.kafka) {
                const auto counts = how.kafka->delivered();
                values["kafka_delivered"] = counts.delivered;
                values["kafka_failed"] = counts.failed;
            }
            return values;
        };
        struct served {
            std::unique_ptr<sc::rest_server::server> server;
            std::thread thread;
            ~served() {
                if (!server) return;
                server->stop();
                if (thread.joinable()) thread.join();
            }
        } rest;
        if (const auto endpoint = config_.as<std::string>("rest.endpoint", ""); !endpoint.empty()) {
            rest.server = std::make_unique<sc::rest_server::server>(sc::ip_endpoint::parse(endpoint));
            rest.server->api_info(how.title, info_.version, how.about);
            rest.server->get("/status", [&](const sc::rest_server::request &) {
                return sc::rest_server::response{200, figures().dump(2), sc::rest_server::content_type::json};
            }, how.status_help);
            rest.server->get("/metrics", [&](const sc::rest_server::request &) {
                return sc::rest_server::response{200, metrics_text(figures(), how.metric_prefix, how.metrics),
                                                 sc::rest_server::media_type{"text/plain; version=0.0.4"}};
            }, how.metrics_help);
            rest.thread = std::thread{[server = rest.server.get()] {
                try {
                    server->run();
                } catch (const std::exception &error) {
                    log::write(sc::log_level::error, std::string{"REST interface: "} + error.what());
                }
            }};
        }

        if (how.prepare)
            if (const int status = how.prepare(); status != 0) return status;
        if (how.announce) how.announce();
        notify_systemd("READY=1");
        // Polling that can't go on wakes the sigwait() below, so the process exits with 1.
        how.polling->start([] { kill(getpid(), SIGTERM); }, [] { notify_systemd("WATCHDOG=1"); });

        int received = 0;
        sigwait(&stop_signals_, &received);
        notify_systemd("STOPPING=1");
        const bool failed = how.polling->failed();
        if (!failed) log::write(sc::log_level::error, info_.name + " stopping (" + strsignal(received) + ")");
        how.polling->stop();
        return failed ? 1 : 0;
    }
}
