#pragma once

#include <sc/poller/figures.h>
#include <sc/poller/poller.h>
#include <sc/poller/runner.h>

#include <sc/core/config.h>
#include <sc/core/params.h>

#include <csignal>
#include <functional>
#include <optional>
#include <string>
#include <vector>

// A poller's main(): its command line, its configuration, and the service around the polling
// (stop signals, GET /status and /metrics, systemd's notify socket and watchdog).
namespace sc::poller {
    class kafka_output;

    // What the configuration may hold: the poller's own sections and the shared ones, [kafka] (with
    // kafka), [rest] endpoint and [service] log_level.
    struct structure_parts {
        // The poller's sections as JSON Schema properties: {"autotrak": {"type": "object", ...}}.
        json sections = json::object();
        // Sections the file must have; [kafka] is added with kafka.
        std::vector<std::string> required;
        struct kafka_section {
            std::string topic;             // the default topic
            std::string topic_description; // "Where every position goes"
            std::string client_id;         // the default client id: the program's name
        };
        std::optional<kafka_section> kafka;
        std::string rest_endpoint;         // [rest] endpoint's default: "0.0.0.0:8100"
        std::string log_level_description; // [service] log_level's: what each level adds
    };

    // A JSON Schema for sc::config, with the shared sections after the poller's own.
    [[nodiscard]] json structure(const structure_parts &parts);

    // Tells systemd (Type=notify) through $NOTIFY_SOCKET: READY=1, WATCHDOG=1, STOPPING=1. Nothing
    // when systemd didn't start the program, and nothing outside Linux.
    void notify_systemd(const std::string &state);

    struct program_info {
        std::string name;           // "autotrak-poller": the command line's, the log's and the errors'
        std::string version;
        std::string description;    // --help's
        std::string once_help;      // --once's: "one vehicle load, one history poll and one latest poll, then exit"
        std::string config_path;    // --config's default
        json structure;             // what the configuration may hold (structure())
    };

    // What the service shows and does around the polling.
    struct service_settings {
        runner *polling = nullptr;    // started and stopped here; not owned
        std::string title;            // GET /'s title: "Autotrak poller"
        std::string about;            // GET /'s description
        std::string status_help;      // the route list's description of /status
        std::string metrics_help;     // and of /metrics
        std::string metric_prefix;    // "autotrak_"
        std::vector<metric> metrics;  // how the figures show in /metrics
        // The poller's figures for /status, after version and uptime_s and before the Kafka counts.
        std::function<json()> figures;
        kafka_output *kafka = nullptr; // its counts end the figures (kafka_delivered, kafka_failed); not owned
        // Before polling starts (the source's device list): a status other than 0 exits with it.
        std::function<int()> prepare;
        // After prepare, before systemd hears it is ready: the line(s) saying it started.
        std::function<void()> announce;
    };

    // The command line's structure for sc::params: --config FILE (info's config_path by default)
    // and --once. sc::params is built in the program's own main(), which registers its licence.
    [[nodiscard]] json command_line(const program_info &info);

    // A poller's main():
    //     const sc::params args{argc, argv, sc::poller::command_line(info)};
    //     sc::poller::program app{args, info};
    //     if (!app.configure([&](const sc::config &conf) { settings = settings_from(conf); })) return 1;
    //     return app.run([&] { ...; return app.serve(how); });
    class program {
    public:
        // From the command line read with command_line(info).
        program(const sc::params &args, program_info info);

        [[nodiscard]] bool once() const { return once_; }
        [[nodiscard]] const program_info &info() const { return info_; }
        [[nodiscard]] const sc::config &config() const { return config_; }

        // Reads the configuration (the file and its drop-ins) against the structure, then read
        // (settings_from, credential checks: throw for a problem). On an error: "<name>
        // configuration error: <what>" on standard error and false. Then sets the log level from
        // [service] log_level and, unless --once, blocks SIGINT and SIGTERM, so every thread
        // started after it leaves them to serve().
        bool configure(const std::function<void(const sc::config &)> &read = {});

        // Runs body; an exception escaping it is "<name> error: <what>" on standard error and 1.
        int run(const std::function<int()> &body) const;

        // --once: runs it; with kafka, waits up to 10 s for Kafka to deliver and logs the counts.
        // run's status.
        int run_once(const std::function<int()> &once, kafka_output *kafka = nullptr) const;

        // The service: GET /status and /metrics on [rest] endpoint (when set), prepare, announce,
        // READY=1, the polling started (WATCHDOG=1 after each progress line), then waits for SIGTERM
        // or SIGINT, or polling that can't go on; STOPPING=1 and the polling stopped. 1 when polling
        // failed, else 0.
        int serve(const service_settings &how) const;

    private:
        program_info info_;
        std::string config_file_;
        bool once_ = false;
        sc::config config_;
        sigset_t stop_signals_{};
    };
}
