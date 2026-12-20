<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.29

> **Skeleton.** 0.29.0 is not released, and this guide is a placeholder. Each row below is marked
> **TODO** and is filled in, with its exact wording, when the PR that makes the change boards the
> train. The scope is in [the 0.29.0 plan](plans/0.29.0-plan.md).

0.29.0 is a cleanup release and a breaking minor. It stays on DuckDB 1.5.5: DuckDB 2.0.1 and the
sealing of connection secrets are 0.30.0. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Many rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md), each counted by `publisher_deprecated_usage_total` on
0.28.x where the register says it is counted; the others are new contracts.

The distillation pass of the server package changes no behaviour, wire field, message text or
default, so it has no row.

## 1. Package authors (models)

| Situation                                                                                                                                                                  | 0.28.x                                    | 0.29.0                              | What to do                          |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- | ----------------------------------- | ----------------------------------- |
| `manifestLocation` in the `publisher.json` of a package with no versions (`content-manifest-location`). **TODO**: the plan slipped it to the next minor (D4); remove if so | read from the content and bound each load | **TODO** fill in when the PR boards | **TODO** fill in when the PR boards |

### `get_context`'s search index (#2646)

Each field is embedded by one keyphrase: its doc when the doc is at most 8 words (12 for a view),
otherwise a phrase the chat model writes. A source is not embedded. Search results change. See
[configuration.md, Field keyphrases](configuration.md#field-keyphrases).

| In `publisher.json` or a model                                                                                    | 0.28.x                                                                                                                              | 0.29.0                                                                                                                                                                                                                                                                                                       | What to do                                                                                                        |
| ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| `retrieval.fcj`                                                                                                   | The search engine's settings                                                                                                        | Read as `retrieval.perSource`, with a warning; when both are set, `perSource` wins and the warning says so                                                                                                                                                                                                   | Rename the key to `perSource`                                                                                     |
| `retrieval.perSource.questions`, `retrieval.perSource.docParts` (or under `fcj`)                                  | Switched the generated questions and the LLM doc split; both `false` kept the package's content off the chat provider at index time | Load and warn. Both `false` read as `keyphrases: false`; otherwise they do nothing                                                                                                                                                                                                                           | Remove them; to keep content off the chat provider, set `retrieval.perSource.keyphrases: false`                   |
| What the chat provider receives at index time                                                                     | A field's doc and name, and source summaries' field lists; no code                                                                  | Also each field's code (cut to 1,000 characters) and the file that defines its source, for a field with a long doc or none                                                                                                                                                                                   | To send none of it, set `retrieval.perSource.keyphrases: false`                                                   |
| `retrieval.prompts.questions`, `retrieval.prompts.docParts`                                                       | Replaced those steps' instructions                                                                                                  | Load, do nothing (the file is not read), and warn                                                                                                                                                                                                                                                            | Remove them                                                                                                       |
| A value listed in a field's doc ("one of DTC, B2B, Amazon")                                                       | Stored in the value index, so a `dimensional_value` target matched it as a value                                                    | Not stored. A value target can still find the field by a word of its doc, by keyword only, with no value matched or confirmed; a word the keyword index splits differently (`B2B`) is not found                                                                                                              | To have it matched as a stored value, tag the dimension `#(index)`                                                |
| A field with a doc over 8 words (12 for a view), or none, on a server with a chat model and an embedding provider | No call of its own                                                                                                                  | One chat call per field, stored by its inputs and reused until they change; counted against `retrieval.llm.maxCallsPerSync` with the source summaries. A build that runs out serves the rest by their doc's first sentence, and a `get_context` call an hour or more later starts the build that writes more | Nothing; raise `maxCallsPerSync` for a large package if a build report says `the per-sync LLM call limit ran out` |

## 2. API clients and hosts

| Situation                                                                                                                              | 0.28.x                                               | 0.29.0                              | What to do                          |
| -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ----------------------------------- | ----------------------------------- |
| A stored table's manifest entry with no top-level `generation` (`stored-entry-without-generation`). **TODO**                           | bound, counted in `publisher_deprecated_usage_total` | refused. **TODO** exact status      | **TODO** fill in when the PR boards |
| The legacy `queryData` route. **TODO**                                                                                                 | answers                                              | removed. **TODO** exact status      | **TODO** fill in when the PR boards |
| The message text of a load refusal ([#2815](https://github.com/malloydata/publisher/issues/2815)). **TODO**                            | names its subject twice                              | names it once                       | **TODO** fill in when the PR boards |
| The stored-generation fence ([#2783](https://github.com/malloydata/publisher/issues/2783)), moved here from 0.28.2. Additive. **TODO** | not shipped                                          | opt-in. **TODO** how a host opts in | **TODO** fill in when the PR boards |
| Listener authentication ([#2814](https://github.com/malloydata/publisher/issues/2814)), moved here from 0.28.2. Additive. **TODO**     | not shipped                                          | opt-in. **TODO** the setting        | **TODO** fill in when the PR boards |
| The fence made unconditional (if the plan's D2 stands). **TODO**                                                                       | **TODO**                                             | **TODO**                            | **TODO** fill in when the PR boards |

### Renamed fields (#2646)

| Where                                                                                              | 0.28.x                                           | 0.29.0                                                                                                         | What to do                                                  |
| -------------------------------------------------------------------------------------------------- | ------------------------------------------------ | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| `engine` on a ranked `get_context` answer, its `retrieval_trace` and the index status              | `"fcj"`                                          | `"per-source"`                                                                                                 | Compare with `"per-source"`                                 |
| `GET …/packages/{pkg}/embedding-index`, and the inline `embeddingIndex`: the engine's state object | `fcj`                                            | `perSource`                                                                                                    | Read `perSource`                                            |
| `get_context`'s full trace (`X-Publisher-Retrieval-Trace: full`)                                   | `retrieval_trace_full.fcj`                       | `retrieval_trace_full.perSource`                                                                               | Read `perSource`, falling back to `fcj` for an older server |
| The index build's report (the state object's `build`, and the build log line)                      | `questions`, `docParts`; `values.valuesFromDocs` | `keyphrases` (`fields`, `fromDoc`, `reused`, `written`, `fallback`, `skipped`, `failure`); no `valuesFromDocs` | Read `keyphrases`                                           |
| `totalEntities` in the index status's vector progress                                              | Every catalog node, sources included             | Fields only: a source has no embedding row                                                                     | Compare `embeddedEntities` with the new total               |

## 3. Operators

| Situation                                                                        | 0.28.x                                           | 0.29.0                                             | What to do                          |
| -------------------------------------------------------------------------------- | ------------------------------------------------ | -------------------------------------------------- | ----------------------------------- |
| `reseededTables` on a run record (`reseeded-tables-write`). **TODO**             | written beside each `rebuilt` record in `writes` | no longer written; 0.27.x is not a rollback target | **TODO** fill in when the PR boards |
| Connection secrets, read half. Additive. **TODO**                                | read as plaintext                                | sealed values are read; plaintext is still written | **TODO** fill in when the PR boards |
| The host fence and listener authentication settings (opt-in, additive). **TODO** | not shipped                                      | **TODO** the settings and their defaults           | **TODO** fill in when the PR boards |

### Rolling back

**TODO** fill in before release. The plan's rollback floor is 0.28.x for Publisher's own files;
0.29.0 stays on DuckDB 1.5.5. 0.27.x is not a rollback target once `reseededTables` stops.

## 4. Check before you upgrade

**TODO** fill in as each row above is filled in. Known so far:

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`:
  a label that is not zero names a host still binding a stored entry with no generation, which
  0.29.0 refuses.
- Hosts: confirm no deployment still runs 0.27.x before relying on `reseededTables` being gone.
- Hosts that call the legacy `queryData` route: move to the current query routes.
- Clients that match a load refusal's message text: match the new wording.
- **Find `"fcj"`** in each package's `publisher.json` (`retrieval.fcj`) and rename it to `perSource`;
  remove `questions` and `docParts` under it, and under `retrieval.prompts`
  ([section 1](#get_contexts-search-index-2646), #2646).
- **Find readers of `fcj` and `engine`** in clients of `get_context`, its trace and
  `GET …/embedding-index`, and read `perSource` and `"per-source"` ([section 2](#renamed-fields-2646), #2646).
