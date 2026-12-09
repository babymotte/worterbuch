# Wörterbuch Orchestrator Common

Shared building blocks of the [Wörterbuch](https://github.com/babymotte/worterbuch) cluster and redundancy orchestrators:

- `process_manager`: starts, monitors, restarts and stops the managed worterbuch process
- `stats`: the HTTP stats endpoint (`/ready` and, with the `jemalloc` feature and profiling enabled, heap profiling endpoints)
- `telemetry`: console logging and optional OpenTelemetry trace export
