<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27.0

This guide lists every change in 0.27.0 by who has to act:

1. [Package authors](#1-package-authors): `publisher.json` and how a package is searched.
2. [API clients and hosts](#2-api-clients-and-hosts): fields a response names differently.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors

### `get_context`'s search index (#2646)

Each field is embedded by one keyphrase: its doc when the doc is at most 8 words (12 for a view),
otherwise a phrase the chat model writes. A source is not embedded. Search results change. See
[configuration.md, Field keyphrases](configuration.md#field-keyphrases).

| In `publisher.json` or a model | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `retrieval.fcj` | The search engine's settings | Read as `retrieval.perSource`, with a warning; when both are set, `perSource` wins and the warning says so | Rename the key to `perSource` | #2646 |
| `retrieval.perSource.questions`, `retrieval.perSource.docParts` (or under `fcj`) | Switched the generated questions and the LLM doc split; both `false` kept the package's content off the chat provider at index time | Load and warn. Both `false` read as `keyphrases: false`; otherwise they do nothing | Remove them; to keep content off the chat provider, set `retrieval.perSource.keyphrases: false` | #2646 |
| What the chat provider receives at index time | A field's doc and name, and source summaries' field lists; no code | Also each field's code (cut to 1,000 characters) and the file that defines its source, for a field with a long doc or none | To send none of it, set `retrieval.perSource.keyphrases: false` | #2646 |
| `retrieval.prompts.questions`, `retrieval.prompts.docParts` | Replaced those steps' instructions | Load, do nothing (the file is not read), and warn | Remove them | #2646 |
| A value listed in a field's doc ("one of DTC, B2B, Amazon") | Stored in the value index, so a `dimensional_value` target matched it as a value | Not stored. A value target can still find the field by a word of its doc, by keyword only, with no value matched or confirmed; a word the keyword index splits differently (`B2B`) is not found | To have it matched as a stored value, tag the dimension `#(index)` | #2646 |
| A field with a doc over 8 words (12 for a view), or none, on a server with a chat model and an embedding provider | No call of its own | One chat call per field, stored by its inputs and reused until they change; counted against `retrieval.llm.maxCallsPerSync` with the source summaries. A build that runs out serves the rest by their doc's first sentence, and a `get_context` call an hour or more later starts the build that writes more | Nothing; raise `maxCallsPerSync` for a large package if a build report says `the per-sync LLM call limit ran out` | #2646 |

## 2. API clients and hosts

### Renamed fields (#2646)

| Where | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `engine` on a ranked `get_context` answer, its `retrieval_trace` and the index status | `"fcj"` | `"per-source"` | Compare with `"per-source"` | #2646 |
| `GET …/packages/{pkg}/embedding-index`, and the inline `embeddingIndex`: the engine's state object | `fcj` | `perSource` | Read `perSource` | #2646 |
| `get_context`'s full trace (`X-Publisher-Retrieval-Trace: full`) | `retrieval_trace_full.fcj` | `retrieval_trace_full.perSource` | Read `perSource`, falling back to `fcj` for an older server | #2646 |
| The index build's report (the state object's `build`, and the build log line) | `questions`, `docParts`; `values.valuesFromDocs` | `keyphrases` (`fields`, `fromDoc`, `reused`, `written`, `fallback`, `skipped`, `failure`); no `valuesFromDocs` | Read `keyphrases` | #2646 |
| `totalEntities` in the index status's vector progress | Every catalog node, sources included | Fields only: a source has no embedding row | Compare `embeddedEntities` with the new total | #2646 |

## 3. Operators

### Configuration that is read differently

| Configured | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `servingApiEnabled`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or `--serving-api-enabled` / `--no-serving-api-enabled` | Read: `false` ran only the admin API, `true` was the default | Deprecated, still read. `false` is read as `role: admin` (the name that wins, a flag over a variable over the file, when several are set) and warns naming `role`, so no process quietly starts serving that was meant to be admin-only; `true` warns and is ignored. Beside a `role` it disagrees with (`false` with `serve` or `build`, `true` with `admin`) it fails startup (`PUBLISHER_INIT_FAILED`), naming both. | Move to `role`: replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`). Delete `servingApiEnabled: true`, which the example `publisher.config.json` carried: the default role is `serve`. A later release stops reading the old name. The others warn as ignored. A build host rolled back to an image older than `role` does not read `PUBLISHER_ROLE` and serves every route: roll back only to an image that reads it. The same holds for an admin process, with a worse result: an older image ignores `role: admin` and defaults `servingApiEnabled` to true, so it starts the main API and MCP beside the admin listener while holding the catalog credential. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.27, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning. `adminApiEnabled` is unchanged ([configuration.md](configuration.md#process-roles)) | #2583 |

## 4. Check before you upgrade

1. **Find `"fcj"`** in each package's `publisher.json` (`retrieval.fcj`) and rename it to `perSource`;
   remove `questions` and `docParts` under it, and under `retrieval.prompts`
   ([section 1](#get_contexts-search-index-2646), #2646).
1. **Find readers of `fcj` and `engine`** in clients of `get_context`, its trace and
   `GET …/embedding-index`, and read `perSource` and `"per-source"` ([section 2](#renamed-fields-2646), #2646).

1. **Find `servingApiEnabled`** in config files (`"servingApiEnabled"`), in the environment
   (`PUBLISHER_SERVING_API_ENABLED`) and in start commands and manifests (`--serving-api-enabled`,
   `--no-serving-api-enabled`). A `false` is read as `role: admin` and warns; move it to `role: admin`
   ([section 3](#configuration-that-is-read-differently), #2583).
