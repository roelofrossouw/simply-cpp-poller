#pragma once

#include <sc/poller/output.h>

#include <sc/kafka/kafka.h>

#include <string>

namespace sc {
    class config;
}

// The pollers' Kafka: the [kafka] section and a producer as a sink.
namespace sc::poller {
    // [kafka]: brokers, topic, client_id, security_protocol, sasl_mechanism, sasl_username,
    // sasl_password, sasl_password_file and ssl_ca_location (plaintext unless set).
    struct kafka_settings {
        std::string brokers;
        std::string topic;
        std::string client_id;
        sc::kafka::security security;
    };

    // From a configuration checked against a structure with a kafka section (structure_parts).
    // Throws when the password file can't be read.
    kafka_settings kafka_settings_from(const sc::config &conf);

    // A producer sending every record to one topic. Its destructor waits up to 10 seconds for what
    // is still queued, so declare it before what sends to it.
    class kafka_output {
    public:
        explicit kafka_output(const kafka_settings &settings);

        // send() to the topic, throwing when Kafka refuses a record at once.
        [[nodiscard]] sink to_topic();
        // What the producer has confirmed and failed so far.
        [[nodiscard]] delivery_counts counts();
        [[nodiscard]] delivery delivered() const { return {producer_.delivered(), producer_.failed()}; }
        [[nodiscard]] const std::string &topic() const { return topic_; }
        // Waits until everything sent is delivered or has failed; false after 10 seconds.
        bool flush() { return producer_.flush(); }

    private:
        std::string topic_;
        sc::kafka::producer producer_;
    };
}
