---
section: operators
breaking: yes
situation: A dashboard or an alert on `publisher_package_load_phase_duration_ms`, or on the compile and schema-fetch metrics of a package load
before: the phases `hydrate`, `render_validation`, `build_plan` and `index_upstreams` were sent too, and every load recorded the compile and schema-fetch metrics
after: the phases are `worker`, `discovery`, `lint`, `entities` and `total`; the work of the other four is part of `worker`. A load that finds its models on disk records `total` alone, and none of `malloy_package_load_compile_duration`, `malloy_package_load_schema_fetch_duration` and `malloy_package_load_schema_fetches`. `malloy_package_load_duration` measures what it did
action: replace the four phases by `worker`
---
