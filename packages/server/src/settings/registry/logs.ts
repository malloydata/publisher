// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { setting } from "../setting";
import { boolean, integer } from "../types";

/** The logs store: Publisher's own events, kept in a local DuckDB file and read through the built-in `logs` environment. */
export const logs = [
   setting({
      key: "logs.enabled",
      type: boolean(),
      default: false,
      description:
         "Keep Publisher's own events (queries, MCP tool calls, builds) in the local logs store, served by the built-in logs environment.",
      notes: "Whether Publisher keeps its own events in the logs store: one row per query (the access record without `#(secure)` given values, the error as a code only), per MCP tool call (with its arguments, which hold what a user searched for; see `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED`), and per materialization build and run. The store is a DuckDB file, `publisher_data/logs/logs.duckdb` under the server root, served by the built-in `logs` environment. Off by default. On, anyone who can reach the server can read every environment's activity through that environment, over REST and over MCP, so turn it on only where every caller may see it, such as a server you run for yourself. Each event is also an OpenTelemetry log record, sent to a collector set with `OTEL_EXPORTER_OTLP_ENDPOINT` whether this is on or off. See [The logs store](local-state.md#the-logs-store).",
   }),
   setting({
      key: "logs.retentionDays",
      type: integer({ min: 1 }),
      default: 30,
      description:
         "Days the logs store keeps Publisher's own rows; older ones are deleted.",
      notes: "How many days the logs store keeps Publisher's own tables (`server.*`). Older rows are deleted at startup and every six hours after. Tables in any other schema of the store are never touched.",
   }),
   setting({
      key: "logs.package.enabled",
      type: boolean(),
      default: true,
      description:
         "Serve the bundled logs package, which reads the logs store, in the built-in logs environment.",
      notes: "Whether the built-in `logs` environment serves the bundled `logs` package, whose sources read the logs store. Off, the package is absent from REST and MCP, and events are still written. Turn it off on a server an agent answers questions against, so it cannot read what earlier queries asked.",
   }),
   setting({
      key: "logs.toolArguments.enabled",
      type: boolean(),
      default: true,
      description:
         "Store each MCP tool call's arguments, which hold what a user searched for and the queries an agent ran, in the logs store.",
      notes: "Whether a `server.tool_call` row keeps the call's arguments, cut at 16,000 characters. They hold what a user searched for (`get_context` search text and example values) and the Malloy an agent ran. Off, the column is null and the rest of the row is kept. Read only while `PUBLISHER_LOGS_ENABLED` is on: with the store off, a collector's `publisher.tool_call` records never carry arguments.",
   }),
];
