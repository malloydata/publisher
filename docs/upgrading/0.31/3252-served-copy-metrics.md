---
section: operators
breaking: yes
situation: A dashboard or an alert on `publisher_served_copy_compile_duration_ms`, `publisher_served_copy_outcome_total`, or on `publisher_served_copy_bind_total`, `publisher_materialization_rebind_total`, `publisher_materialization_read_retry_total` or `publisher_materialization_build_plan_compute_duration_ms` by label
before: a bind compiled the package's models over its tables, which these measured
after: a bind compiles nothing, so `publisher_served_copy_compile_duration_ms` and `publisher_served_copy_outcome_total` are gone. So are the labels `outcome="timeout"` and `"unchanged"` of `publisher_served_copy_bind_total`; `trigger="lapse"`, `"capability"` and `"retry"` of `publisher_materialization_rebind_total`; `outcome="exhausted"` of `publisher_materialization_read_retry_total`, whose retries no longer end; and `computed_in="main_thread"` of `publisher_materialization_build_plan_compute_duration_ms`
action: remove them. In place of `exhausted`, alert when `outcome="scheduled"` goes on rising and `recovered` does not. A package's `served-copy-not-served` warnings say what `publisher_served_copy_outcome_total` counted
---
