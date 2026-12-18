cmake_minimum_required(VERSION 3.22)
set(SC_MODULE poller)
project(simply-cpp-${SC_MODULE} HOMEPAGE_URL "https://github.com/roelofrossouw/simply-cpp-poller" LANGUAGES CXX)
include(cmake/sc_bootstrap.cmake)

option(SC_POLLER_BUILD_TESTS "Build simply-cpp-poller tests" ${PROJECT_IS_TOP_LEVEL})

get_sc_version()
message(STATUS "SimplyCPP ${SC_MODULE} Version: ${SC_VERSION}")

# nlohmann/json, sc::config and sc::params come with sc-core; the sources are polled over sc-http,
# the records go to sc-kafka, and the figures are served by sc-rest-server.
find_or_install_package(sc-core simply-cpp-dev simply-cpp 4.0.0)
find_or_install_package(sc-http simply-cpp-http-dev simply-cpp-http 4.0.0)
find_or_install_package(sc-kafka simply-cpp-kafka-dev simply-cpp-kafka 6.0.0) # 5.2.0: sasl_password_file
find_or_install_package(sc-rest-server simply-cpp-rest-server-dev simply-cpp-rest-server 3.2.0) # 3.2.0: security headers

set(SOURCE_OBJECTS)
set(SOURCE_LIBRARIES)
set(SOURCE_LINK_LIBRARIES)

# poller.h: the log, the kinds of failure, stopping, backoff, text helpers.
add_sc_object(poller)
# runner.h: lanes of tasks on threads, pacing, failures, a session, the progress line. state.h
# (per-device state) is header-only.
add_sc_object(runner)
# output.h: a sink with its refusals counted and logged.
add_sc_object(output)
# figures.h: /status's figures as Prometheus' text.
add_sc_object(figures)
# http.h: GET JSON with retries, 429s and a token bucket.
add_sc_object(http
        LINK_LIBRARIES sc::sc-http
        PUBLIC_LINK_LIBRARIES sc::sc-http)
# kafka.h: [kafka] and a producer as a sink.
add_sc_object(kafka
        LINK_LIBRARIES sc::sc-kafka
        PUBLIC_LINK_LIBRARIES sc::sc-kafka)
# program.h: main()'s command line, configuration, signals, /status and /metrics, systemd.
add_sc_object(program
        LINK_LIBRARIES sc::sc-kafka sc::sc-rest-server
        PUBLIC_LINK_LIBRARIES sc::sc-kafka sc::sc-rest-server)

add_sc_libraries(DESCRIPTION "simply-cpp poll-and-publish framework for pollers: schedule, retries and backoff, sessions, per-device state, Kafka, figures, service")
target_compile_features(sc-poller PUBLIC cxx_std_20)
target_compile_features(sc-poller-shared PUBLIC cxx_std_20)

install_sc_module(PATH_VARS CMAKE_INSTALL_INCLUDEDIR)
install(FILES cmake/SimplyCppFunctions.cmake cmake/sc_bootstrap.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/sc-poller
        COMPONENT development)

if (SC_POLLER_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests sc-poller-test)
endif ()

package_sc_module(DEV_DEPENDS "simply-cpp-dev (>= 4.0.0~)" "simply-cpp-http-dev (>= 4.0.0~)" "simply-cpp-kafka-dev (>= 6.0.0~)" "simply-cpp-rest-server-dev (>= 3.2.0~)")
