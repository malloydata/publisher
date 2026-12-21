// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod/v3";
import { InvalidArgumentError } from "../../errors";
import { accessIdentityOf } from "../../service/governance/access_record";
import type { TestRunService } from "../../service/testing/run/test_runs";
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
   versionId: z
      .string()
      .optional()
      .describe(
         "The package version to test, as list_packages and get_status name it. Omitted: latest.",
      ),
   givens: z
      .record(z.unknown())
      .optional()
      .describe(
         "Givens for the tests that run as the caller, as execute_query takes them. A test that runs as the system never reads them.",
      ),
   runId: z
      .string()
      .optional()
      .describe(
         "Read a run this tool started earlier and answered `running`, instead of starting one. Send it with the same environmentName and packageName, and without select, givens and versionId, which belong to a new run.",
      ),
};

const RUN_TESTS_DESCRIPTION = `Run a package's data tests (its #(test) notes with on="data" or on="both") against its real connections, and report each test's result. Use it to check a package's data before you rely on it, or after its data changed.

## Behavior
Tests run with no authorize bypass, which MCP does not accept. A test that runs as the system (the default for a field, source or use= test) on a source gated by #(authorize), and a test that sets a #(secure) given itself, report not_run with reason no_bypass: they run over REST with the bypass header (POST …/test-runs) or in CI. The givens you pass reach the tests that run as the caller only. Fixture tests run in CI (publisher --check --check-tests), not on a server. A run here reports to you only: the package's latest results, which get_context and the package's warnings read, are set by a REST run with the bypass header.

## Response
The run: id; status (completed, failed when the run itself could not finish, or running when it took longer than ${WAIT_MS / 1000}s: call again with its id as runId); passed, the verdict of a completed run; counts by status; one result per test with its name, subject, status, reason (lower_snake, for a test that did not run), failures, severity and message; and problems outside any one test, each with severity, code and message. Results carry counts and codes, never row values. An empty selection is a problem, so a selector that matches nothing fails.`;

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
         { environmentName, packageName, select, givens, versionId, runId },
         uri,
         extra,
      ) => {
         if (
            runId !== undefined &&
            (select !== undefined ||
               givens !== undefined ||
               versionId !== undefined)
         ) {
            throw new InvalidArgumentError(
               "runId reads a run already started, so it takes no select, givens or versionId: send runId alone, or start a new run without it",
            );
         }
         // The caller the gateway names: on each query's access record, and
         // the reader who may see the run it started.
         const { caller } = accessIdentityOf(extra?.requestInfo?.headers);
         const id =
            runId ??
            (
               await testRuns.start(
                  environmentName,
                  packageName,
                  {
                     ...(select ? { select } : {}),
                     ...(givens ? { givens } : {}),
                     ...(versionId ? { versionId } : {}),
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
            id: run.id,
            status: run.status,
            ...(run.passed !== undefined ? { passed: run.passed } : {}),
            ...(run.versionId !== undefined
               ? { versionId: run.versionId }
               : {}),
            ...(run.counts ? { counts: run.counts } : {}),
            ...(run.error ? { error: run.error } : {}),
            ...(run.errorWithheld ? { errorWithheld: true } : {}),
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
               ? { problems: run.problems }
               : {}),
         });
      },
   });
}
