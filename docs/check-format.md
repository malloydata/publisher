# The check format

Every command that answers "is this right?" reports its findings the same way: `publisher --check`,
and the proposed `malloy-pub check`, `malloy-pub dbt check` (its narrow form), the findings of
`malloy-pub dbt import` and the verdicts of `malloy-pub dbt refresh`
([dbt-roadmap.md](dbt-roadmap.md)), and the test runner the testing design proposes. One format
means one CI recipe, one parser and one set of codes.

**What ships today.** `publisher --check` prints the text and GitHub forms below and exits `0`, `1`
or `2`, and `--check-fail-on-warnings` fails a check on a `warn`
([check mode](configuration.md#check-mode-for-ci)). The JSON document, `--format`/`--check-format`,
`--allow` and the `128+n` exit are proposed, as are the commands other than `publisher --check`.

The format follows the [annotation rules](annotation-rules.md): codes are kebab-case, a printed
position is 1-based, and a severity is `error` or `warn`. `note` exists only in the text output,
where `publisher --check` prints one `note` line per materialized item; it never fails a check
and is never a problem's `severity`.

## Exit codes

| Exit    | Meaning                                                                                                                                                          |
| ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0`     | checked, and nothing fails                                                                                                                                       |
| `1`     | checked, and at least one finding fails: an `error`, or a `warn` under `--fail-on-warnings`                                                                      |
| `2`     | could not check (a bad manifest, an unsupported selector, an empty selection, a bad config): the answer is unknown, never "clean", and a finding never exits `2` |
| `128+n` | interrupted by signal `n`                                                                                                                                        |

The table covers check commands only; `malloy-pub materialize --wait` keeps its own `2` ("built, not
served").

## Output

- **`--format text|github|json`.** The default is `github` when `GITHUB_ACTIONS=true`, otherwise
  `text`. `text` prints one finding per line on stdout,
  `<file>:<line>:<col>: error|warning: <message> (<code>) [<scope>]`, where `<scope>` is `env/pkg`
  for the server and the dbt `unique_id` for the offline commands; logs, summaries and diffs go to
  stderr, so stdout stays parseable. `github` adds an `::error`/`::warning` annotation after each
  line. The server spells the flags `--check-format` / `PUBLISHER_CHECK_FORMAT` and
  `--check-fail-on-warnings`, because its settings are prefixed.
- **JSON** is one document on stdout on every exit path, `2` included: `formatVersion` (1), `tool`,
  `status` (`ok` | `failed` | `error`, matching exit 0 | 1 | 2), `summary` (`errors`, `warnings`),
  `problems[]` and `error` (`{ code, message }` when it could not check).

## A problem

Each entry of `problems[]` carries:

| Field | Required | What it is |
|---|---|---|
| `severity` | yes | `error` or `warn`, the API's spelling (text prints `warning`) |
| `code` | yes | the kebab-case code (below) |
| `message` | yes | what is wrong, for a person |
| `why` | no | why it matters, when the message does not already say |
| `fix` | no | the alternative fixes, first preferred (below) |
| `file`, `line`, `column`, `endLine`, `endColumn` | no | the position, 1-based |
| `environment`, `package` | no | server only |
| `model`, `subject` | no | as on a package warning |
| `upstream` | no | `{ tool, id }`, for example `{ "tool": "dbt", "id": "model.jaffle.fct_orders" }` |
| `detail` | no | a per-code object |
| `id` | no | a stable identity: the same finding on the same subject keeps its `id` across loads, computed by a hash with a published test vector |
| `scope` | no | the kind of part the finding is about (a source, a model file, a package, …) |
| `cause` | no | why, from a small vocabulary (for example `connection`, for a revoked grant) |
| `phase` | no | when it was found: at load, on a re-check, or at query time (`query`) |
| `detectedAt` | no | the instant it was found, RFC 3339 |

This page owns the finding shape: every family that reports findings, the load's binding check
([inputs](inputs.md#4-the-binding-check)) included, uses these fields and adds no other top-level
field. A finding that carries a `location` (as a load finding does) maps it onto `file`, `line`
and `column`.

**`fix`** has the shape an `ExtractFinding`'s does (`ExtractFix` in `api-doc.yaml`): an array of
alternatives, first preferred, each `{ requiresConfirmation, note?, edits }`, where `edits` is an
ordered, non-empty list of edits and `requiresConfirmation` is true when applying it changes
answers, so only the author may choose it. An edit's `kind` is an open set; a reader ignores a fix
with an edit it does not know. A problem with no edit to offer leaves `fix` out and puts the advice
in `why` or `message`: a fix with no edits is never written.

An `ExtractFinding` maps onto a problem directly: its `code`, `severity`, `message`, `why` and `fix`
carry over, its `location.file` is `file`, its 0-based `location.line` plus one is `line`, and its
target (`queryName`, or `sourceName` with or without `viewName`) is `subject`.

## Codes

Codes share one kebab-case namespace with the package warning codes. Compiler and package warning
codes pass through unchanged. The check's own code is `materialization-summary`, printed as one `note` line per
materialized item in the text output only, saying whether it is built and how it is served.

**dbt manifest drift (`dbt-*`) is an `error` in a check and a `warn` as a package warning at
serve time,** so it never blocks serving on its own. Load-time binding drift (`load-*`) is not
the same: a bound table that no longer satisfies its contract refuses the sources it breaks, as
[inputs §5](inputs.md#5-serving-and-refusal) says (built in 0.25.0, `refuseOnDrift`).

**Semantic-layer import findings (`import-*`) follow the same rule as `dbt-*`:** an `error` in a
check and a `warn` as a package warning at serve time, never blocking serving on their own
(proposed, [semantic-interop](semantic-interop.md#2-one-neutral-model-many-front-ends)). The family
is `import-metric-approximated`, `import-metric-skipped` and `import-generated-stale`, and the rule
covers every other `import-*` code semantic-interop names, the pending ones included.
