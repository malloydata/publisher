---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill ships built-in sources: `builtin:stripe`, `builtin:github` and `builtin:url`

`check` and `run` take `builtin:<name>` as well as `<file.py>:<source>`. Stripe's `charges` and `charges_full`, GitHub's `issues`, `pull_requests` and `commits`, and one file over `https` (csv, parquet, xlsx or json) are ordinary dlt sources the skill carries, tested against recorded fixtures. `dlt_sync.py manifest` prints what each declares, and the skill's pins and hashed lock add their dependencies. A package can register more under the entry-point group `malloy_publisher.dlt_sources`; each manifest entry carries a `codeVersion` (a hash of the environment and the source's code), and a source the runner cannot provide fails `source-unavailable`.

A built-in's missing required secret fails the run `credential-rejected` and a missing or malformed setting `config-rejected` (which the host reports as `ingest-config-rejected`, not retried), each naming the key and never a value.

A file source's missing dlt config value is now `config-rejected` (`credential-rejected` when the missing value is a secret), not `source-error`, in `check`, `run` and `sync`. The manifest refusal's text, which names the key and never a value, also rides in the failed `finished` event's `detail`.

`run builtin:<name>` needs `--sync`, so two instances of one built-in cannot land in the same tables. Two setting keys (or two secret keys) that name the same variable, such as `url` and `URL`, now fail a sync `config-rejected` (`credential-rejected` for secrets), whatever the source.
