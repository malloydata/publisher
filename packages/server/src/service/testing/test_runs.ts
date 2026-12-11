// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Data runs on a serving server (T2): `POST …/packages/{pkg}/test-runs`
 * starts a run of a package version's data tests (`on="data"` and
 * `on="both"`) as a job, `GET …/test-runs/{runId}` reads it, and MCP's
 * `run_tests` starts one and waits for it. Each finished run records its
 * results as the latest of each test ({@link testResults}), which the
 * package's warnings, `get_context` and `GET …/test-results` read.
 *
 * A run's own record is for the caller who started it: its messages may
 * quote the data (a refused query's text, a recency age). Everything another
 * reader sees is a {@link SharedTestResult}. A system test skips
 * `#(authorize)` only when the request presented the data-management bypass
 * (D6), so a run grants nothing its request does not carry.
 */

import crypto from "crypto";
import {
   BadRequestError,
   ConflictError,
   TestRunNotFoundError,
} from "../../errors";
import { logger } from "../../logger";
import type { QueryUseCase } from "../../usecases/query";
import type { EnvironmentStore } from "../environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   type VersionRef,
} from "../identity";
import {
   countByStatus,
   runPassed,
   sharedResult,
   type RunProblem,
   type SharedTestResult,
   type TestResult,
   type TestStatus,
} from "./results";
import { testResults, testsConfigSha } from "./results_store";
import { freshSeed, runDataTests } from "./runner";
import type { TestScalar } from "./test_note";

/** A run, as its caller reads it. */
export interface TestRunRecord {
   id: string;
   environment: string;
   package: string;
   versionId?: string;
   status: "running" | "passed" | "failed" | "error";
   surface: "rest" | "mcp";
   select: string[];
   seed: number;
   startedAt: string;
   finishedAt?: string;
   durationMs?: number;
   counts?: Record<TestStatus, number>;
   /** Each test's result, for the caller: messages may quote the data. */
   results?: CallerTestResult[];
   problems?: RunProblem[];
   /** Why the run itself failed, when it did. */
   error?: string;
   /**
    * Whether its results became the version's latest: only a run with the
    * bypass and the package's own givens, on the content still served.
    */
   recorded?: boolean;
}

/** A result as the run's caller reads it: the shared record, plus the detail. */
export type CallerTestResult = SharedTestResult & {
   /** What happened, in the executor's words: may quote the data. */
   detail?: string;
};

/** What a run request may say. */
export interface TestRunRequest {
   select?: unknown;
   givens?: unknown;
   seed?: unknown;
}

const KEPT_RUNS = 100;

export class TestRunService {
   private readonly runs = new Map<string, TestRunRecord>();
   private readonly done = new Map<string, Promise<void>>();
   /** The run in flight per package version: one at a time. */
   private readonly active = new Map<string, string>();
   /** Who started each run, and whether it used the bypass. */
   private readonly startedBy = new Map<
      string,
      { caller?: string; bypass: boolean }
   >();

   constructor(
      private readonly store: EnvironmentStore,
      private readonly queryUseCase?: QueryUseCase,
   ) {}

   /** Start a run; answers at once with the run `running`. */
   async start(
      environmentName: string,
      packageName: string,
      version: VersionRef | undefined,
      body: TestRunRequest,
      surface: "rest" | "mcp",
      /** The caller who started it, as the request's caller header names them. */
      caller?: string,
      /**
       * The request presented the data-management bypass: a system test's
       * query skips `#(authorize)`. Without it, a test on a gated source is
       * refused by the gate, as any query is (D6).
       */
      bypass = false,
   ): Promise<TestRunRecord> {
      const select = readSelect(body.select);
      const givens = readGivens(body.givens);
      const seed = readSeed(body.seed);
      const env = await this.store.getEnvironment(
         parseEnvironmentName(environmentName),
      );
      const pkg = await env.getPackage(
         parsePackageName(packageName),
         false,
         version ? { versionId: version } : {},
      );
      const versionId = pkg.getVersionId();
      const slot = JSON.stringify([environmentName, packageName, versionId]);
      const running = this.active.get(slot);
      if (running !== undefined) {
         // The run's id stays with whoever started it: its record may carry
         // detail from queries this caller could not run.
         throw new ConflictError(
            `A test run of ${packageName} is in progress: start another when it ends`,
         );
      }
      const record: TestRunRecord = {
         id: crypto.randomUUID(),
         environment: environmentName,
         package: packageName,
         ...(versionId !== undefined ? { versionId } : {}),
         status: "running",
         surface,
         select,
         seed,
         startedAt: new Date().toISOString(),
      };
      this.active.set(slot, record.id);
      this.keep(record);
      const privilege = {
         ...(caller ? { caller } : {}),
         bypass: surface === "rest" && bypass,
      };
      this.startedBy.set(record.id, privilege);
      // Only a run with the package's own givens and the bypass reached
      // every test's data as the package declares it: anything less would
      // let a narrower run replace what every reader sees.
      const shares = privilege.bypass && Object.keys(givens).length === 0;
      const contentSha = pkg.getSourceContentSha();
      const packageDir = pkg.getPackagePath();
      // The `tests` block the run reads: its givens and overrides change a
      // verdict as a model edit does.
      const testsConfig = { packageDir, sha: testsConfigSha(packageDir) };
      const started = performance.now();
      const finished = runDataTests(
         this.store,
         {
            environment: environmentName,
            packageName,
            packageDir,
            ...(versionId !== undefined ? { versionId } : {}),
            select,
            givens,
            surface,
            bypass: privilege.bypass,
            seed,
            identity: {
               testRun: record.id,
               ...(caller ? { caller } : {}),
            },
         },
         this.queryUseCase,
      )
         .then(async (summary) => {
            const shared = summary.results.map((r) => callerResult(r, record));
            // The content the run read is still the content served: a
            // watched package saved mid-run does not take these results.
            const current = await env
               .getPackage(
                  parsePackageName(packageName),
                  false,
                  version ? { versionId: version } : {},
               )
               .then((p) => p.getSourceContentSha())
               .catch(() => undefined);
            const unchanged =
               current === contentSha &&
               testsConfigSha(packageDir) === testsConfig.sha;
            record.recorded = shares && unchanged;
            if (record.recorded) {
               testResults.record(
                  {
                     environment: environmentName,
                     package: packageName,
                     ...(versionId !== undefined ? { versionId } : {}),
                  },
                  contentSha,
                  shared.map(({ detail: _detail, ...r }) => r),
                  testsConfig,
               );
            }
            Object.assign(record, {
               status: runPassed(summary) ? "passed" : "failed",
               counts: countByStatus(summary.results),
               results: shared,
               problems: summary.problems,
            });
            // A watched package saved mid-run: some queries read the old
            // content and some the new, so no verdict stands.
            if (!unchanged) {
               record.status = "error";
               record.error = `${packageName} changed while the run read it, so its results may mix two versions: start the run again`;
            }
         })
         .catch((error: unknown) => {
            record.status = "error";
            record.error =
               error instanceof Error ? error.message : String(error);
            logger.warn("A test run failed", {
               runId: record.id,
               environment: environmentName,
               package: packageName,
               error: record.error,
            });
         })
         .finally(() => {
            record.finishedAt = new Date().toISOString();
            record.durationMs = Math.round(performance.now() - started);
            this.active.delete(slot);
         });
      this.done.set(record.id, finished);
      return { ...record };
   }

   /**
    * A run this server holds. The executor's `detail` and the run's `error`
    * may quote data its queries read, so they go only to a reader holding
    * what the run held: the bypass, for a run that used it, and the caller
    * that started it. Anyone else reads the shared fields.
    */
   get(
      environmentName: string,
      packageName: string,
      runId: string,
      reader: { caller?: string; bypass?: boolean } = {},
   ): TestRunRecord {
      const record = this.runs.get(runId);
      if (
         !record ||
         record.environment !== environmentName ||
         record.package !== packageName
      ) {
         throw new TestRunNotFoundError(
            `This server holds no test run ${runId} of ${packageName}; it keeps the last ${KEPT_RUNS} runs, and none across a restart. The latest result of each test is at GET …/test-results.`,
         );
      }
      const started = this.startedBy.get(runId) ?? { bypass: true };
      const holds =
         (!started.bypass || reader.bypass === true) &&
         started.caller === reader.caller;
      if (holds) return { ...record };
      const { error: _error, ...rest } = record;
      return {
         ...rest,
         ...(record.results
            ? {
                 results: record.results.map(({ detail: _detail, ...r }) => r),
              }
            : {}),
         ...(record.error !== undefined
            ? { error: "the run failed; its starter can read why" }
            : {}),
      };
   }

   /** Wait for a run to end, up to `timeoutMs`; answers it as it stands then. */
   async wait(
      environmentName: string,
      packageName: string,
      runId: string,
      timeoutMs: number,
      reader: { caller?: string; bypass?: boolean } = {},
   ): Promise<TestRunRecord> {
      const finished = this.done.get(runId);
      if (finished) {
         let timer: ReturnType<typeof setTimeout> | undefined;
         await Promise.race([
            finished,
            new Promise<void>((resolve) => {
               timer = setTimeout(resolve, timeoutMs);
            }),
         ]);
         if (timer) clearTimeout(timer);
      }
      return this.get(environmentName, packageName, runId, reader);
   }

   /** The latest result of each test of a package version. */
   async latest(
      environmentName: string,
      packageName: string,
      version: VersionRef | undefined,
   ): Promise<{
      environment: string;
      package: string;
      versionId?: string;
      results: readonly SharedTestResult[];
   }> {
      const env = await this.store.getEnvironment(
         parseEnvironmentName(environmentName),
      );
      const pkg = await env.getPackage(
         parsePackageName(packageName),
         false,
         version ? { versionId: version } : {},
      );
      const versionId = pkg.getVersionId();
      return {
         environment: environmentName,
         package: packageName,
         ...(versionId !== undefined ? { versionId } : {}),
         results: testResults.latest(
            environmentName,
            packageName,
            versionId,
            pkg.getSourceContentSha(),
         ),
      };
   }

   private keep(record: TestRunRecord): void {
      this.runs.set(record.id, record);
      while (this.runs.size > KEPT_RUNS) {
         const oldest = this.runs.keys().next().value as string;
         if (
            this.done.has(oldest) &&
            this.runs.get(oldest)?.status === "running"
         )
            break;
         this.runs.delete(oldest);
         this.done.delete(oldest);
         this.startedBy.delete(oldest);
      }
   }
}

function callerResult(r: TestResult, run: TestRunRecord): CallerTestResult {
   const shared = sharedResult(r, { id: run.id, startedAt: run.startedAt });
   return r.message !== undefined && r.message !== shared.message
      ? { ...shared, detail: r.message }
      : shared;
}

function readSelect(raw: unknown): string[] {
   if (raw === undefined) return [];
   if (
      !Array.isArray(raw) ||
      raw.some((s) => typeof s !== "string" || s.trim() === "")
   ) {
      throw new BadRequestError(
         '`select` is a list of selectors: a test name or glob, "tag:<tag>", "path:<glob>" or "source:<name>"',
      );
   }
   return raw as string[];
}

function readGivens(raw: unknown): Record<string, TestScalar> {
   if (raw === undefined) return {};
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      throw new BadRequestError(
         "`givens` is an object of given names to values",
      );
   }
   for (const [name, value] of Object.entries(raw)) {
      if (
         value !== null &&
         !["string", "number", "boolean"].includes(typeof value)
      ) {
         throw new BadRequestError(
            `given ${name} is not a string, number, boolean or null`,
         );
      }
   }
   return raw as Record<string, TestScalar>;
}

function readSeed(raw: unknown): number {
   if (raw === undefined) return freshSeed();
   if (typeof raw !== "number" || !Number.isInteger(raw) || raw < 1) {
      throw new BadRequestError("`seed` is a positive integer");
   }
   return raw;
}
