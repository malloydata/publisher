---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill ships built-in sources: `builtin:stripe`, `builtin:github` and `builtin:url`

`check` and `run` take `builtin:<name>` as well as `<file.py>:<source>`. Stripe's `charges` and `charges_full`, GitHub's `issues`, `pull_requests` and `commits`, and one file over `https` (csv, parquet, xlsx or json) are ordinary dlt sources the skill carries, tested against recorded fixtures. `dlt_sync.py manifest` prints what each declares, and the skill's pins and hashed lock add their dependencies. A package can register more under the entry-point group `malloy_publisher.dlt_sources`; each manifest entry carries a `codeVersion` (a hash of the environment and the source's code), and an installed source's entry a `distribution` (its package's name and version); a source the runner cannot provide fails `source-unavailable`.

A source's settings and secrets are read from its function's signature, so a source declares only the rules `MANIFEST` adds (patterns, enums, `atLeastOne`, streams). Every `sync`, file sources included, now refuses a key its source does not declare on the side it was sent on, and a name declared on both sides and sent on both (each `config-rejected`), which closes a secret standing in for a checked setting. A sync that sent an undeclared key now fails; send only the keys `dlt_sync.py manifest` lists. A blank string is unset, as a null is: the manifest check skips it and the source never receives it, so its default applies. A sync written from the earlier Stripe example (`secrets.api_key`) must send `secrets.key`. `dlt_sync.py manifest --against <older>` prints each change that would break a stored sync and exits 1 if there is one, which the dlt job runs on every pull request against the merge base's golden.

A built-in's missing required secret fails the run `credential-rejected` and a missing or malformed setting `config-rejected` (which the host reports as `ingest-config-rejected`, not retried), each naming the key and never a value.

A file source's missing dlt config value is now `config-rejected` (`credential-rejected` when the missing value is a secret), not `source-error`, in `check`, `run` and `sync`. The manifest refusal's text, which names the key and never a value, also rides in the failed `finished` event's `detail`.

`run builtin:<name>` needs `--sync`, so two instances of one built-in cannot land in the same tables. Two setting keys (or two secret keys) that name the same variable, such as `url` and `URL`, now fail a sync `config-rejected`, whatever the source. dlt's plugin loading is off in every run of the script, `check` and `run` included. Where the script infers a stream's types (a stream the source declares no types for, and `check`), nested columns become JSON text a slice at a time, and a row whose nested values pass 16 MiB fails `stream-too-large`, which the host parks rather than retries.
