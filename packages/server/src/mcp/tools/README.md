# mcp/tools

## Purpose

One file per MCP tool (or tool family): its input schema, its description (the text an agent reads to choose and call it), and its handler. Each handler checks and shapes arguments, calls a shared service, and turns the result into a tool answer.

What each tool does for an agent is in [AGENTS.md section 3](../../../../../AGENTS.md#3-the-mcp-tools) and [docs/ai-agents.md](../../../../../docs/ai-agents.md#mcp-server-port-4040); this README does not repeat it. Where AGENTS.md and the code differ (AGENTS.md lists `get_agent`, which is not registered; `get_workflow` and `get_skill_set` replace it), docs/ai-agents.md matches the code.

This directory does not build the server, wrap calls in telemetry or hold calls to a package URL; that is [`..`](../README.md). It does not run queries, compile, search or load packages: those are `../../usecases`, `../../controller`, `../../retrieval` and `../../service`.

## Interface

Each file exports a `register…Tool(mcpServer, …)` function, called only from [`../server.ts`](../server.ts). The tool-to-file map:

| Tool                                        | File                                                                                                                                               | Calls                                                                                |
| ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `get_context`                               | [`get_context_tool.ts`](get_context_tool.ts), [`get_context_request.ts`](get_context_request.ts), [`get_context_levels.ts`](get_context_levels.ts) | `RetrievalService` (`../../retrieval`)                                               |
| `execute_query`                             | [`execute_query_tool.ts`](execute_query_tool.ts)                                                                                                   | `QueryUseCase.run` (`../../usecases/query`)                                          |
| `list_packages`                             | [`list_packages_tool.ts`](list_packages_tool.ts)                                                                                                   | `readPackageCatalog` (`../package_catalog.ts`)                                       |
| `get_status`                                | [`get_status_tool.ts`](get_status_tool.ts)                                                                                                         | the environment store's `getStatus`                                                  |
| `compile_model`                             | [`compile_tool.ts`](compile_tool.ts)                                                                                                               | `CompileController.compile`, under a query slot (`mcp:compile`)                      |
| `reload_package`                            | [`reload_package_tool.ts`](reload_package_tool.ts)                                                                                                 | `PackageController.reloadPackage`                                                    |
| `search_database_schema`                    | [`search_database_schema_tool.ts`](search_database_schema_tool.ts)                                                                                 | `ConnectionController` (schemas, tables, stats), `RetrievalService.rankSchemaTables` |
| `search_malloy_docs`                        | [`docs_search_tool.ts`](docs_search_tool.ts)                                                                                                       | a bundled lunr index ([`docs_search/`](docs_search/README.md))                       |
| `get_skill`                                 | [`get_skill_tool.ts`](get_skill_tool.ts)                                                                                                           | `../../service/skills` (bundled catalog and a package's `default` skill set)         |
| `get_workflow`                              | [`get_workflow_tool.ts`](get_workflow_tool.ts)                                                                                                     | the package's `listWorkflows` / `getWorkflow`                                        |
| `get_skill_set`                             | [`get_skill_set_tool.ts`](get_skill_set_tool.ts)                                                                                                   | the package's `listSkillSets` / `getSkillSet` / `getSkillSetFile`                    |
| `list_reports`, `show_report`, `report_api` | [`report_app_tools.ts`](report_app_tools.ts)                                                                                                       | `ReportController`, `QueryController`, `ThemeStore`                                  |

Shared helpers:

- [`skill_reply.ts`](skill_reply.ts): `INSTALL_RULE` and the step-down ladder (`sendLadder`) that fits a `get_workflow` or `get_skill_set` reply to the size limit.
- `reload_package_tool.ts` also exports `RELOAD_FAILURE_IS_SAFE` and `RELOAD_NEEDS_WATCH_MODE`, which `../server.ts` puts in the orientation text.
- `report_app_tools.ts` also exports `reportAppOrigin` (read by `../../test_helpers/settings_probes.ts`), `REPORT_PANEL_URI` and `answerReportApi`.

`registerGetContextTool` is also called by `../../test_helpers/get_context_llm_harness.ts`.

## Domain model

It owns no persisted records. Its types are request and reply shapes:

- `get_context_request.ts`: the Zod input shape (`convergedContextShape`), `GetContextParams`, and `resolveRequest`, which turns a call into a resolved search or listing.
- `get_context_levels.ts`: `LevelOutcome`, the answer above a package: a `listing` of environments or packages, an `error`, or `scoped` (search or list one package). A level with one choice is entered, with a warning. A search must name one package, because each package's index is built on its own.
- `report_app_tools.ts`: `ReportApiOperation` (`status`, `listReports`, `getReport`, `query`) and `ReportApiAnswer` (`status`, `data`): the REST status and body the same request would get.

## Architecture

- **Registration.** Most tools use `registerGuardedTool`, so a thrown error becomes a classified `isError` answer. `execute_query`, `get_context`, `search_malloy_docs` and the report tools use `registerTool` and build their own errors. Either way the call is instrumented and, on a package URL, held to the package (see [`../README.md`](../README.md)).
- **Shared services.** Tools receive the process-wide services from `../server.ts`; none constructs its own controller. `execute_query` goes through the same `QueryUseCase` as the REST query route, so the same access-record rules apply; its answer is shaped by `../query_envelope.ts`, with a compact copy of the REST query-path report from `../query_provenance.ts`.
- **Concurrency.** `compile_model` (for its compile) and `search_database_schema` (for a single table's columns and stats) take a slot from the shared query-slot pool.
- **Discovery curation.** `get_context` drops sources a caller is locked out of (`../../service/governance/discovery_lock.ts`). `execute_query` offers hidden files and sources only when the environment store says to (`mcpIncludeHiddenFilesAndSources`).
- **Reports in the conversation.** `show_report` points at one MCP Apps resource, `ui://publisher/report.html`, whose HTML loads the panel script from the REST origin's `/mcp-app` path. The panel calls `report_api`, which answers as the REST route would. See [showing a report](../../../../../docs/ai-agents.md#showing-a-report).
- **Reply size.** `get_skill`, `get_workflow` and `get_skill_set` step down to smaller replies when a full one would pass the tool-result limit (`../reply_budget.ts`).
- **Imports in:** `..` (register, responses, errors, scope), `../../usecases/query`, `../../controller`, `../../retrieval`, `../../service`, `../../routes/app_services` and `../../routes/route_params` (report tools), `../../errors`, `../../api`, `../../settings`.
- **Imported by:** `../server.ts`, and the test helpers named above.

Specs sit beside each file and run with `bun run test:unit` in `packages/server`. Fixtures are in `testdata/`.

## Where to start reading

1. [`execute_query_tool.ts`](execute_query_tool.ts): a typical tool, and the main one.
2. [`get_context_tool.ts`](get_context_tool.ts) with [`get_context_levels.ts`](get_context_levels.ts): discovery, the most-used tool.
3. [`compile_tool.ts`](compile_tool.ts): a guarded tool over a controller, in brief.
4. [`report_app_tools.ts`](report_app_tools.ts): the MCP Apps report panel.
