// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Data runs on a serving server (T2): `POST …/packages/{pkg}/test-runs`
 * starts a run of a package version's data tests (`on="data"` and
 * `on="both"`) as a job (201), `GET …/test-runs` lists the runs this server
 * holds, `GET …/test-runs/{runId}` reads one, and MCP's `run_tests` starts
 * one and waits for it. Each finished run with the bypass records its
 * results as the latest of each test ({@link testResults}), which the
 * package's warnings, `get_context` and `GET …/test-results` read.
 *
 * Runs live in this process's memory and results in one file per package
 * version under the server's root: one replica for now.
 *
 * A run's own record is for the caller who started it: its messages may
 * quote the data (a refused query's text, a recency age). Everything another
 * reader sees is a {@link SharedTestResult}, and a result of a gated source
 * loses its counts for a reader its gate refuses (D6). A system test skips
 * `#(authorize)` only when the request presented the data-management bypass,
 * and never reads the request's givens, which reach caller tests only. So
 * `test-runs`, its `givens` and `run_tests` are requests a gateway restricts
 * as it restricts a query's givens.
 */

import crypto from "crypto";
import type { GivenValue } from "@malloydata/malloy";
import {
   BadRequestError,
   TestRunActiveError,
   TestRunNotFoundError,
} from "../../../errors";
import { logger } from "../../../logger";
import type { QueryUseCase } from "../../../usecases/query";
import type { EnvironmentStore } from "../../server_root/environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../../core/identity";
import {
   countByStatus,
   forReader,
   problemRecord,
   runPassed,
   sharedResult,
   type ResultGate,
   type ResultReader,
   type SharedTestResult,
   type StoredTestResult,
   type TestResult,
   type TestRunProblem,
   type TestStatus,
} from "../results";
import { testResults, testsConfigSha } from "../results_store";
import { freshSeed, runDataTests } from "./runner";

/** A run, as its reader reads it. Fields are absent, never null. */
export interface TestRunRecord {
   id: string;
   environmentName: string;
   packageName: string;
   versionId?: string;
   /**
    * The run's lifecycle: `running`, then `completed` when every selected
    * test was judged (see {@link passed}), or `failed` when the run itself
    * could not finish.
    */
   status: "running" | "completed" | "failed";
   /**
    * The verdict of a `completed` run: no `error`-severity test failed or
    * went unrun, no strict `xfail` passed, and no problem is an error.
    */
   passed?: boolean;
   surface: "rest" | "mcp";
   select: string[];
   seed: number;
   startedAt: string;
   completedAt?: string;
   durationMs?: number;
   counts?: Record<TestStatus, number>;
   /** Each test's result. Its starter reads the `detail` too. */
   results?: CallerTestResult[];
   problems?: TestRunProblem[];
   /** Why the run itself failed, for a reader holding what the run held. */
   error?: string;
   /** True when the run failed and its `error` is withheld from this reader. */
   errorWithheld?: true;
   /**
    * Whether its results became the version's latest: only a run with the
    * bypass and the package's own givens, on the content still served.
    */
   recorded?: boolean;
}

/** A result as a run's reader reads it: the shared record, plus the detail. */
export type CallerTestResult = SharedTestResult & {
   /** What happened, in the executor's words: may quote the data. */
   detail?: string;
};

/** What a run request may say; any other key is refused. */
export interface TestRunRequest {
   select?: unknown;
   givens?: unknown;
   seed?: unknown;
   versionId?: unknown;
}

const REQUEST_KEYS = new Set(["select", "givens", "seed", "versionId"]);

/** Who reads a run or a result: the run's starter sees its detail. */
export interface TestRunReader {
   caller?: string;
   bypass?: boolean;
}

const KEPT_RUNS = 100;

/** What the server keeps of a run, beside what it serves. */
interface HeldRun {
   record: TestRunRecord;
   /** Its results with each one's gate, for a reader who is not its starter. */
   stored: StoredTestResult[];
   /** Who started it, and whether it used the bypass. */
   startedBy: { caller?: string; bypass: boolean };
   done: Promise<void>;
}

export class TestRunService {
   private readonly runs = new Map<string, HeldRun>();
   /** The run in flight per package version: one at a time. */
   private readonly active = new Map<string, string>();

   constructor(
      private readonly store: EnvironmentStore,
      private readonly queryUseCase?: QueryUseCase,
   ) {}

   /** Start a run; answers at once with the run `running`. */
   async start(
      environmentName: string,
      packageName: string,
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
      refuseUnknownKeys(body);
      const select = readSelect(body.select);
      const givens = readGivens(body.givens);
      const seed = readSeed(body.seed);
      const version = VersionRef.parse(body.versionId);
      const env = await this.store.getEnvironment(
         parseEnvironmentName(environmentName),
      );
      // An unknown version is 404 and an archived one 410 (VERSION_ARCHIVED).
      const pkg = await env.getPackage(parsePackageName(packageName), false, {
         versionId: version,
      });
      const versionId = pkg.getVersionId();
      const slot = JSON.stringify([environmentName, packageName, versionId]);
      const running = this.active.get(slot);
      if (running !== undefined) {
         const mine =
            this.runs.get(running)?.startedBy.caller === caller &&
            caller !== undefined;
         // The run's id goes only to whoever started it: its record may
         // carry detail from queries this caller could not run.
         throw new TestRunActiveError(
            `A test run of ${packageName} is in progress${mine ? ` (${running}, yours)` : ""}: start another when it ends`,
            mine ? running : undefined,
         );
      }
      const record: TestRunRecord = {
         id: crypto.randomUUID(),
         environmentName,
         packageName,
         ...(versionId !== undefined ? { versionId } : {}),
         status: "running",
         surface,
         select,
         seed,
         startedAt: new Date().toISOString(),
      };
      this.active.set(slot, record.id);
      const startedBy = {
         ...(caller ? { caller } : {}),
         bypass: surface === "rest" && bypass,
      };
      // Only a run with the package's own givens and the bypass reached
      // every test's data as the package declares it: anything less would
      // let a narrower run replace what every reader sees.
      const shares = startedBy.bypass && Object.keys(givens).length === 0;
      const contentSha = pkg.getSourceContentSha();
      const packageDir = pkg.getPackagePath();
      // The `tests` block the run reads: its givens and overrides change a
      // verdict as a model edit does.
      const testsConfig = { packageDir, sha: testsConfigSha(packageDir) };
      const started = performance.now();
      const held: HeldRun = {
         record,
         stored: [],
         startedBy,
         done: Promise.resolve(),
      };
      held.done = runDataTests(
         this.store,
         {
            environment: environmentName,
            packageName,
            packageDir,
            ...(versionId !== undefined ? { versionId } : {}),
            select,
            givens,
            surface,
            bypass: startedBy.bypass,
            seed,
            identity: {
               testRunId: record.id,
               ...(caller ? { caller } : {}),
            },
         },
         this.queryUseCase,
      )
         .then(async (summary) => {
            const gates = gateReader(pkg);
            held.stored = summary.results.map((r) => ({
               ...sharedResult(r, record),
               ...gateField(gates(r)),
            }));
            const callers = summary.results.map((r, i) =>
               callerResult(r, held.stored[i]),
            );
            // The content the run read is still the content served: a
            // watched package saved mid-run does not take these results.
            // The version the run tested, not `latest` again: a version
            // published mid-run is another version, not a change to this one.
            const current = await env
               .getPackage(parsePackageName(packageName), false, {
                  versionId:
                     versionId !== undefined
                        ? VersionRef.of(versionId)
                        : version,
               })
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
                  held.stored,
                  testsConfig,
               );
            }
            Object.assign(record, {
               status: "completed",
               passed: runPassed(summary),
               counts: countByStatus(summary.results),
               results: callers,
               problems: summary.problems.map(problemRecord),
            });
            // A watched package saved mid-run: some queries read the old
            // content and some the new, so no verdict stands.
            if (!unchanged) {
               // Its results were judged against the content the run
               // started on, gates included: none of them stand.
               record.status = "failed";
               delete record.passed;
               delete record.results;
               delete record.counts;
               held.stored = [];
               record.error = `${packageName} changed while the run read it, so its results may mix two versions: start the run again`;
            }
         })
         .catch((error: unknown) => {
            record.status = "failed";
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
            record.completedAt = new Date().toISOString();
            record.durationMs = Math.round(performance.now() - started);
            this.active.delete(slot);
            this.prune();
         });
      this.keep(held);
      return { ...record };
   }

   /**
    * A run this server holds, as `reader` may read it. The executor's
    * `detail`, the counts of a gated source and the run's `error` may quote
    * or describe data its queries read, so they go only to a reader holding
    * what the run held: the bypass, for a run that used it, and the caller
    * that started it. Anyone else reads the shared fields, with a gated
    * source's counts withheld unless they carry the bypass.
    */
   async get(
      environmentName: string,
      packageName: string,
      runId: string,
      reader: TestRunReader = {},
   ): Promise<TestRunRecord> {
      const held = this.runs.get(runId);
      if (
         !held ||
         held.record.environmentName !== environmentName ||
         held.record.packageName !== packageName
      ) {
         throw new TestRunNotFoundError(
            `This server holds no test run ${runId} of ${packageName}; it keeps the last ${KEPT_RUNS} runs, and none across a restart. The latest result of each test is at GET …/test-results.`,
         );
      }
      return this.asRead(held, reader);
   }

   /**
    * The runs this server holds for a package, newest first, as `reader`
    * may read them, without their results (`get` reads one in full).
    */
   async list(
      environmentName: string,
      packageName: string,
      options: {
         limit?: number;
         offset?: number;
         versionId?: VersionRef;
         status?: unknown;
      },
      reader: TestRunReader = {},
   ): Promise<TestRunRecord[]> {
      const status = readStatus(options.status);
      // The version the ref names, `latest` when omitted, as the other
      // version-scoped reads resolve it. A named version must exist and not
      // be archived (404, 410). An unversioned package lists every run.
      const env = await this.store.getEnvironment(
         parseEnvironmentName(environmentName),
      );
      const versionId = (
         await env.getPackage(
            parsePackageName(packageName),
            false,
            options.versionId ? { versionId: options.versionId } : undefined,
         )
      ).getVersionId();
      const matching = [...this.runs.values()]
         .filter(
            ({ record }) =>
               record.environmentName === environmentName &&
               record.packageName === packageName &&
               (versionId === undefined || record.versionId === versionId) &&
               (status === undefined || record.status === status),
         )
         .reverse();
      const offset = options.offset ?? 0;
      const page = matching.slice(
         offset,
         options.limit !== undefined ? offset + options.limit : undefined,
      );
      const out: TestRunRecord[] = [];
      for (const held of page) {
         const { results: _results, ...rest } = await this.asRead(held, reader);
         out.push(rest);
      }
      return out;
   }

   /** Wait for a run to end, up to `timeoutMs`; answers it as it stands then. */
   async wait(
      environmentName: string,
      packageName: string,
      runId: string,
      timeoutMs: number,
      reader: TestRunReader = {},
   ): Promise<TestRunRecord> {
      const finished = this.runs.get(runId)?.done;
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

   /**
    * The latest result of each test of a package version, as `reader` may
    * read it: a gated source's counts only with the bypass (D6), and no
    * result of an object outside the published set, which discovery hides.
    */
   async latest(
      environmentName: string,
      packageName: string,
      version: VersionRef | undefined,
      reader: TestRunReader = {},
   ): Promise<{
      environmentName: string;
      packageName: string;
      versionId?: string;
      results: SharedTestResult[];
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
      const stored = testResults
         .latest(
            environmentName,
            packageName,
            versionId,
            pkg.getSourceContentSha(),
         )
         .filter((r) => r.status !== "not_applicable");
      return {
         environmentName,
         packageName,
         ...(versionId !== undefined ? { versionId } : {}),
         results: await forReader(stored, { bypass: reader.bypass === true }),
      };
   }

   private async asRead(
      held: HeldRun,
      reader: TestRunReader,
   ): Promise<TestRunRecord> {
      const { record, startedBy } = held;
      const holds =
         (!startedBy.bypass || reader.bypass === true) &&
         startedBy.caller === reader.caller;
      if (holds) return { ...record };
      const { error: _error, results: _results, ...rest } = record;
      const gated: ResultReader = { bypass: reader.bypass === true };
      return {
         ...rest,
         ...(record.results
            ? { results: await forReader(held.stored, gated) }
            : {}),
         ...(record.error !== undefined ? { errorWithheld: true } : {}),
      };
   }

   private keep(held: HeldRun): void {
      this.runs.set(held.record.id, held);
      this.prune();
   }

   /**
    * Keep the newest {@link KEPT_RUNS}: the oldest finished runs go first,
    * past any still running, which stay until they end and are pruned then.
    */
   private prune(): void {
      let over = this.runs.size - KEPT_RUNS;
      if (over <= 0) return;
      for (const [id, held] of this.runs) {
         if (over <= 0) break;
         if (held.record.status === "running") continue;
         this.runs.delete(id);
         over--;
      }
   }
}

/** The package as deciding a result's gate needs it. */
interface GatedPackage {
   getModel(modelPath: string):
      | {
           getSources(includeHidden?: boolean):
              | {
                   name?: string;
                   authorize?: string[];
                   accessFilter?: string[];
                }[]
              | undefined;
        }
      | undefined;
}

/**
 * The gate on the source each result read, from the model the server
 * serves. A result whose source the model does not name (a query over a
 * query) answers to every gate its model has, so it is withheld whenever
 * any of them would be.
 */
export function gateReader(
   pkg: GatedPackage,
): (r: TestResult) => ResultGate | undefined {
   return (r) => {
      if (r.model === undefined) return undefined;
      let sources:
         | { name?: string; authorize?: string[]; accessFilter?: string[] }[]
         | undefined;
      try {
         sources = pkg.getModel(r.model)?.getSources(true);
      } catch {
         sources = undefined;
      }
      if (!sources) return undefined;
      const gated = (s: (typeof sources)[number]) =>
         (s.authorize?.length ?? 0) > 0 || (s.accessFilter?.length ?? 0) > 0;
      // Every source the check reads: its own, and a relationship's target
      // or a join's joined source, whose gate its count answers to as well.
      const read = [r.source, ...(r.alsoReads ?? [])];
      const named = read.map((name) => sources!.find((s) => s.name === name));
      if (named[0] === undefined) {
         return sources.some(gated)
            ? { source: r.source ?? r.subject, lock: false, rowFilter: true }
            : undefined;
      }
      // A read source the model does not name answers to every gate it has.
      if (named.some((s) => s === undefined) && sources.some(gated)) {
         return { source: r.source ?? r.subject, lock: true, rowFilter: true };
      }
      const gates = named.filter(
         (s): s is NonNullable<typeof s> => s !== undefined && gated(s),
      );
      if (gates.length === 0) return undefined;
      const locks = gates
         .filter((s) => (s.authorize?.length ?? 0) > 0)
         .map((s) => s.name ?? "");
      return {
         source: gates[0].name ?? "",
         lock: locks.length > 0,
         rowFilter: gates.some((s) => (s.accessFilter?.length ?? 0) > 0),
         ...(locks.length > 1 ||
         (locks.length === 1 && locks[0] !== gates[0].name)
            ? { locks }
            : {}),
      };
   };
}

function gateField(gate: ResultGate | undefined): { gate?: ResultGate } {
   return gate ? { gate } : {};
}

/** A result as its run's starter reads it: the counts, and the executor's words. */
function callerResult(
   r: TestResult,
   stored: StoredTestResult,
): CallerTestResult {
   const { gate: _gate, ...shared } = stored;
   return r.message !== undefined && r.message !== shared.message
      ? { ...shared, detail: r.message }
      : shared;
}

function refuseUnknownKeys(body: TestRunRequest): void {
   if (typeof body !== "object" || body === null || Array.isArray(body)) {
      throw new BadRequestError(
         "A test run's body is an object: select, givens, seed and versionId, each optional",
      );
   }
   const unknown = Object.keys(body).filter((k) => !REQUEST_KEYS.has(k));
   if (unknown.length > 0) {
      throw new BadRequestError(
         `A test run takes select, givens, seed and versionId; ${unknown.map((k) => `\`${k}\``).join(", ")} ${unknown.length === 1 ? "is" : "are"} not one of them`,
      );
   }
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

/**
 * The request's givens, as `GivenValues`: an object of given names to
 * values, each checked against its declared type by the query that reads
 * it, as a query's givens are.
 */
function readGivens(raw: unknown): Record<string, GivenValue> {
   if (raw === undefined) return {};
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      throw new BadRequestError(
         "`givens` is an object of given names to values (GivenValues)",
      );
   }
   return raw as Record<string, GivenValue>;
}

function readSeed(raw: unknown): number {
   if (raw === undefined) return freshSeed();
   if (typeof raw !== "number" || !Number.isInteger(raw) || raw < 1) {
      throw new BadRequestError("`seed` is a positive integer");
   }
   return raw;
}

const STATUSES = ["running", "completed", "failed"] as const;

function readStatus(raw: unknown): TestRunRecord["status"] | undefined {
   if (raw === undefined || raw === "") return undefined;
   if (
      typeof raw !== "string" ||
      !(STATUSES as readonly string[]).includes(raw)
   ) {
      throw new BadRequestError(
         `\`status\` is one of ${STATUSES.join(", ")}; got ${JSON.stringify(raw)}`,
      );
   }
   return raw as TestRunRecord["status"];
}
