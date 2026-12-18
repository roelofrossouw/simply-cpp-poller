// The configuration's structure, [kafka] and the command line.
#include <sc/poller/kafka.h>
#include <sc/poller/program.h>

#include "sc_test.h"

#include <filesystem>
#include <fstream>

namespace {
    namespace poller = sc::poller;
    const auto directory = std::filesystem::temp_directory_path() / "sc-poller-program-test";

    const poller::json schema = poller::structure({
        .sections = poller::json::parse(R"({"source": {"type": "object", "additionalProperties": false, "properties": {
            "interval_s": {"type": "integer", "minimum": 1, "default": 30}}}})"),
        .required = {"source"},
        .kafka = poller::structure_parts::kafka_section{"ta_test_topic", "Where every position goes", "test-poller"},
        .rest_endpoint = "0.0.0.0:8199",
        .log_level_description = "3 the progress line"});

    std::string error_for(const std::string &content) {
        std::filesystem::create_directories(directory);
        const auto path = directory / "test-poller.conf";
        std::ofstream{path} << content;
        try {
            (void) poller::kafka_settings_from(sc::config{path, schema});
            return {};
        } catch (const std::runtime_error &error) {
            return error.what();
        }
    }

    bool contains(const std::string &text, const std::string &part) { return text.find(part) != std::string::npos; }
}

int main() {
    SECTION("The structure: the poller's sections, then [kafka], [rest] and [service] with their defaults");
    {
        std::filesystem::create_directories(directory);
        const auto path = directory / "test-poller.conf";
        std::ofstream{path} << "[source]\n[kafka]\nbrokers = k1;k2:9093\nsasl_username = poller\n";
        const sc::config conf{path, schema};
        CHECK_EQ(conf.as<int>("source.interval_s"), 30);
        CHECK_EQ(conf.as<std::string>("rest.endpoint"), std::string{"0.0.0.0:8199"});
        CHECK_EQ(conf.as<int>("service.log_level"), 3);
        const auto kafka = poller::kafka_settings_from(conf);
        CHECK_EQ(kafka.brokers, std::string{"k1;k2:9093"});
        CHECK_EQ(kafka.topic, std::string{"ta_test_topic"});
        CHECK_EQ(kafka.client_id, std::string{"test-poller"});
        CHECK(kafka.security.protocol == sc::kafka::security_protocol::plaintext);
        CHECK_EQ(schema["required"], (poller::json{"source", "kafka"}));
        CHECK_EQ(schema["properties"].begin().key(), std::string{"source"});
    }

    SECTION("Mistakes are reported");
    {
        CHECK(contains(error_for("[source]\n"), "kafka"));
        CHECK(error_for("[kafka]\nbrokers = k\n").empty()); // a missing section takes its defaults
        CHECK(contains(error_for("[source]\n[kafka]\ntopic = x\n"), "brokers"));
        CHECK(contains(error_for("[source]\n[kafka]\nbrokers = k\nsecurity_protocol = tls\n"), "security_protocol"));
        CHECK(contains(error_for("[source]\n[kafka]\nbrokers = k\n[rest]\nport = 1\n"), "port"));
        CHECK(contains(error_for("[source]\n[kafka]\nbrokers = k\n[service]\nlog_level = 9\n"), "log_level"));
        CHECK(error_for("[source]\n[kafka]\nbrokers = k\n").empty());
    }

    SECTION("Without Kafka: nothing required unless named, no [kafka]");
    {
        const auto bare = poller::structure({.rest_endpoint = "0.0.0.0:8099", .log_level_description = "3"});
        CHECK(!bare.contains("required"));
        CHECK(!bare["properties"].contains("kafka"));
        CHECK(bare["properties"].contains("rest"));
    }

    SECTION("The command line: --config with its default, --once");
    {
        const poller::program_info info{"test-poller", "1.2.3", "Polls a test source.", "one round, then exit", "/etc/test-poller/test-poller.conf", schema};
        const sc::params defaults{std::vector<std::string>{}, poller::command_line(info)};
        const poller::program app{defaults, info};
        CHECK(!app.once());
        std::ofstream{directory / "test-poller.conf"} << "[source]\n[kafka]\nbrokers = k1;k2:9093\n";
        const sc::params given{std::vector<std::string>{"--once", "-c", (directory / "test-poller.conf").string()},
                               poller::command_line(info)};
        poller::program once{given, info};
        CHECK(once.once());
        CHECK(once.configure([](const sc::config &conf) { CHECK_EQ(conf.as<std::string>("kafka.brokers"), std::string{"k1;k2:9093"}); }));
        CHECK(!once.configure([](const sc::config &) { throw std::runtime_error("No token"); }));
        CHECK_EQ(once.run([] { return 3; }), 3);
        CHECK_EQ(once.run([]() -> int { throw std::runtime_error("boom"); }), 1);
        CHECK_EQ(once.run_once([] { return 0; }), 0);
    }

    std::filesystem::remove_all(directory);
    TEST_SUMMARY();
}
