#include <sc/poller/kafka.h>

#include <sc/core/config.h>

namespace sc::poller {
    kafka_settings kafka_settings_from(const sc::config &conf) {
        kafka_settings result;
        result.brokers = conf.as<std::string>("kafka.brokers");
        result.topic = conf.as<std::string>("kafka.topic");
        result.client_id = conf.as<std::string>("kafka.client_id");
        result.security = sc::kafka::security::from(conf.as<std::string>("kafka.security_protocol"), conf.as<std::string>("kafka.sasl_mechanism"),
                                                    conf.as<std::string>("kafka.sasl_username"), conf.as<std::string>("kafka.sasl_password"),
                                                    conf.as<std::string>("kafka.ssl_ca_location"), conf.as<std::string>("kafka.sasl_password_file"));
        return result;
    }

    kafka_output::kafka_output(const kafka_settings &settings)
        : topic_(settings.topic), producer_(settings.brokers, settings.client_id, settings.security) {
    }

    sink kafka_output::to_topic() {
        return [this](const std::string &key, const std::string &value) { producer_.send(topic_, key, value); };
    }

    delivery_counts kafka_output::counts() {
        return [this] { return delivered(); };
    }
}
