---
"@malloy-publisher/server": patch
---

The event-loop lag gauges report a long stall at its real length

Under Bun, which the Docker image runs, `publisher_event_loop_lag_p50_ms`, `_p99_ms` and `_max_ms` shared one histogram with OpenTelemetry's own event-loop metrics, which emptied it at each scrape, so a stall of seconds could read as a fraction of that, or as 0. Under Node, a stall that began just after a scrape could be missed. The gauges now keep their own measurements, and a scrape that lands before the next sample counts the stall so far; the next scrape then reports the whole stall, so one stall can show in two scrapes.

The names, labels and unit are unchanged. Under Node the three gauges now read about 20 ms lower: they no longer include the 20 ms sampling interval, so an idle server reads about 1 ms, as it does under Bun.
