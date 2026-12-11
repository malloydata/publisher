// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod/v3";
import { accessIdentityOf } from "../../service/access_record";
import type { TestRunService } from "../../service/testing/test_runs";
import { VersionRef } from "../../service/identity";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource } from "../tool_response";

/** How long run_tests waits before answering a run still in progress. */
const WAIT_MS = 60_000;

const runTestsShape = {
   environmentName: z
      .string()
      .describe("Environment name, as list_packages returns it."),
   packageName: z
      .string()
      .describe("Package whose tests to run, as list_packages returns it."),
   select: z
      .array(z.string())
      .optional()
      .describe(
         'Which tests: a test name or glob ("orders.*"), "tag:<tag>", "path:<glob>" or "source:<name>". Omitted: every data test.',
      ),
   givens: z
      .record(z.union([z.string(), z.number(), z.boolean(), z.null()]))
      .optional()
      .describe(
         "Givens for the tests that run as the caller, as execute_query takes them.",
      ),
   runId: z
      .string()
      .optional()
      .describe(
         "Read a run this tool started earlier and answered `running`, instead of starting one.",
      ),
};

const RUN_TESTS_DESCRIPTION = `Run a package's data tests (its #(test) notes with on="data" or on="both") against its real connections, and report each test's result. Use it to check a package's data before you rely on it, or after its data changed.

## Behavior
Tests run with the givens you pass and no authorize bypass, which MCP does not accept: a test that runs as the system (the default for a field, source or use= test) on a source gated by #(authorize) reports not_run with reason no-bypass, and runs over REST with the bypass header (POST …/test-runs) or in CI. Every test on an ungated source runs. Fixture tests run in CI (publisher --check --check-tests), not on a server. A run here reports to you only: the package's latest results, which get_context and the package's warnings read, are set by a REST run with the bypass header.

## Response
The run: status (passed, failed, error, or running when it took longer than ${WAIT_MS / 1000}s: call again with its runId), counts by status, and one result per test with its name, subject, status, failures, severity and message. Results carry counts and codes, never row values.`;

/**
 * Registers run_tests: a data run of one package's tests, waited for.
 *
 * SECURITY: runs the package's own declared tests only, through the query
 * path every MCP query takes, never with the bypass (D6), so a gated source
 * refuses it as it refuses any caller. Its results carry no row value.
 */
export function registerRunTestsTool(
   mcpServer: McpServer,
   testRuns: TestRunService,
): void {
   registerGuardedTool(mcpServer, {
      name: "run_tests",
      description: RUN_TESTS_DESCRIPTION,
      inputSchema: runTestsShape,
      op: "runTests",
      failed: "test run failed",
      uri: ({ environmentName, packageName }) =>
         buildMalloyUri(
            { environment: environmentName, package: packageName },
            "runTests",
         ),
      identifier: ({ environmentName, packageName }) =>
         `${environmentName}/${packageName}`,
      logFields: ({ environmentName, packageName }) => ({
         environmentName,
         packageName,
      }),
      run: async (
         { environmentName, packageName, select, givens, runId },
         uri,
         extra,
      ) => {
         // The caller the gateway names: on each query's access record, and
         // the reader who may see the run it started.
         const { caller } = accessIdentityOf(extra?.requestInfo?.headers);
         const id =
            runId ??
            (
               await testRuns.start(
                  environmentName,
                  packageName,
                  VersionRef.LATEST,
                  {
                     ...(select ? { select } : {}),
                     ...(givens ? { givens } : {}),
                  },
                  "mcp",
                  caller,
               )
            ).id;
         const run = await testRuns.wait(
            environmentName,
            packageName,
            id,
            WAIT_MS,
            caller ? { caller } : {},
         );
         return jsonResource(uri, {
            runId: run.id,
            status: run.status,
            ...(run.versionId !== undefined
               ? { versionId: run.versionId }
               : {}),
            ...(run.counts ? { counts: run.counts } : {}),
            ...(run.error ? { error: run.error } : {}),
            // Shared records only: an MCP reply may reach readers other
            // than the caller, so it carries no executor detail.
            ...(run.results
               ? {
                    results: run.results.map(
                       ({ detail: _detail, runId: _runId, ...r }) => r,
                    ),
                 }
               : {}),
            ...(run.problems && run.problems.length > 0
               ? { problems: run.problems.map((p) => p.message) }
               : {}),
         });
      },
   });
}
