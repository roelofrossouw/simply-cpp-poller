# simply-cpp-poller

A poll-and-publish framework for services that ask a source (an HTTP API, a Redis) what changed
every so often and hand each record to a sink (Kafka). It holds what such pollers share, so a
poller keeps only its source's mapping: which calls to make and what record each answer becomes.

- the schedule: rounds on threads of their own, paced from each round's start or end;
- retries and backoff when a round or a request fails;
- a session (login, token) opened before a round and dropped after a failed one;
- per-device state: what was last sent, what was already sent, when each device was last heard
  from, the source's device list reloaded on time and for an unknown id;
- HTTP GETs of JSON with retries, 429 pauses and a shared request budget;
- Kafka publishing, refusals counted, and the progress line;
- the figures for monitoring, GET /status and /metrics (Prometheus);
- `main()`: the command line through `sc::params`, the configuration's structure, stop signals,
  systemd's notify socket and watchdog, `--once`, and a clean stop.

Part of the [simply-cpp](https://github.com/roelofrossouw/simply-cpp) suite. C++20, Apache-2.0.

## What's in it

`#include <sc/poller/poller.h>`: the shared pieces.

- `sc::poller::log::write(level, text)` with `log::level` (`[service] log_level`, syslog's numbering).
- `poll_error` (one round or call failed, polling goes on), `fatal_error` (it can't go on, e.g. the
  credentials were refused: the service exits 1 and systemd starts it again), `stopped`.
- `stop_signal`: `request()`, `wait_for(duration)` (true once stopping was asked).
- `backoff{initial, longest}.after(failures)`: initial, doubling, at most longest.
- `iso_utc`, `iso_utc_ms`, `seconds_text`, `shortened`, `percent_encode`, `retry_after(headers)`.

`#include <sc/poller/runner.h>`: the schedule.

- `task`: a `name`, an `interval`, the `round`, `pacing::from_start` or `after_end`, an optional
  `session` it `needs`, `failed(error, failures)` returning the pause after a failed round (a
  backoff) or none to keep the pacing (the default logs "`<name>` failed: ..."), `after(failures)`,
  and `beats` (tell the watchdog after each round).
- `lane`: tasks taking turns on one thread. `runner`: `add(lane)`, `progress(every, line)`,
  `start(on_fatal, on_progress)`, `stop()`, `stopping()`, `failed()`. A `fatal_error` stops every
  lane ("`<lane>`: ... Stopping.").
- `session{open, close}`: `ensure()`, `drop()`, `is_open()`.

`#include <sc/poller/state.h>`: per-device state (header only).

- `change_tracker<Key>::changed(device, fingerprint)`, `seen_records<Key>{keep}::first(record, now)`,
  `last_heard<Key, TimePoint>::note / count_since / forget_before`.
- `directory<Key, Value>{load(urgent), refresh, unknown_reload}`: `reload()`,
  `reload_if_stale(retry_in)`, `find()`, `find_or_reload()` (an unknown id loads the list again, at
  most once per `unknown_reload`), `entries()`, `size()`, `on_unknown_id`.

`#include <sc/poller/http.h>`: an HTTP API answering JSON.

- `json_api{http_settings, stop, request_counts}.get(path, query, priority)`: 5xx and no answer
  tried again (2 s, 4 s, ...), a 429 after its Retry-After, 401/403 a `fatal_error`, a 404 null on
  request. Hooks: `before_request` (a rate limiter), `on_rate_limited`, `refused` (the message).
- `rate_limiter{per_minute, stop, burst, reserve}`: a token bucket with a reserve for priority calls.

`#include <sc/poller/output.h>` and `<sc/poller/kafka.h>`: where records go.

- `output{sink, delivery_counts}.send(key, value[, counter])`: refusals dropped, counted and logged
  once a minute while they last; `progress()` for the progress line. `since_last` for its counters.
- `kafka_settings_from(conf)` ([kafka] brokers, topic, client_id, SASL/TLS) and `kafka_output`.

`#include <sc/poller/figures.h>`: `status_figures(version, uptime, own, kafka)` (/status), and
`metrics_text(figures, prefix, metrics)` (/metrics).

`#include <sc/poller/program.h>`: `main()`.

- `structure({sections, required, kafka, rest_endpoint, log_level_description})`: the
  configuration's JSON Schema with the shared `[kafka]`, `[rest] endpoint` and `[service] log_level`.
- `command_line(info)` for `sc::params`; `program{args, info}`: `configure(read)`, `run(body)`,
  `run_once(once, kafka)`, `serve(service_settings)`.

```cpp
const sc::poller::program_info info{.name = "example-poller", .version = VERSION, .description = "...",
                                    .once_help = "one poll, then exit", .config_path = "/etc/example-poller/example-poller.conf",
                                    .structure = example_structure};
const sc::params args{argc, argv, sc::poller::command_line(info)};
sc::poller::program app{args, info};
example::settings settings;
if (!app.configure([&](const sc::config &conf) { settings = example::settings_from(conf); })) return 1;
return app.run([&] {
    sc::poller::kafka_output kafka{sc::poller::kafka_settings_from(app.config())};
    example::service poller{settings, kafka.to_topic(), kafka.counts()};
    if (app.once()) return app.run_once([&] { return poller.once(); }, &kafka);
    return app.serve({.polling = &poller.polling(), .title = "Example poller", .metric_prefix = "example_",
                      .figures = [&] { return poller.figures(); }, .kafka = &kafka});
});
```

The pollers built on it: autotrak-poller, twc-poller, wialon-poller and vms-poller.

## Building

Needs sc-core, sc-http, sc-kafka and sc-rest-server (installed, or fetched by
`find_or_install_package`).

```sh
cmake -B build -S . && cmake --build build && ctest --test-dir build
```

The tests run the schedule against a scripted fake source and the HTTP client against a canned
server on 127.0.0.1; none needs the network.
