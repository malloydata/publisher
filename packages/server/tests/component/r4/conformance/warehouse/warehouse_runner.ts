// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Runs one warehouse conformance case through the production path, end to
 * end: a real Environment whose `wh` connection is the warehouse, the package
 * loaded by the load pool, every query answered live, a real
 * MaterializationService run (database tables built in the warehouse with
 * the native driver), the run's own bind, and every query answered again.
 *
 * Unlike the DuckDB fixture's runner (src/test_helpers/conformance/
 * package_runner.ts), which builds every table by hand on DuckDB, nothing
 * here is stood in for: what the warehouse returns, the build writes and the
 * served copy reads is what a deployment would see.
 */

import type { GivenValue } from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../../../../src/service/governance/access_record";
import { Environment } from "../../../../../src/service/environment/environment";
import { parsePackageName } from "../../../../../src/service/core/identity";
import type { MaterializationService } from "../../../../../src/service/materialization/run/materialization_service";
import { setCapabilityWaitMsForTests } from "../../../../../src/service/materialization/serve/source_capability";
import { QueryPrivileges } from "../../../../../src/service/query/model_query_request";
import type { Package } from "../../../../../src/service/package/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../../../../src/storage/DatabaseInterface";
import { DuckDBConnection as StorageDuckDB } from "../../../../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../../../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../../../../src/storage/duckdb/schema";
import {
   answerOf,
   freshLoadPool,
   type Outcome,
   withSwitch,
} from "../../../../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../../../../src/test_helpers/materialization_service_harness";
import { writePackageFiles } from "../../../../../src/test_helpers/temp_package";
import type { WarehouseTarget } from "./targets";
import { heldModel } from "../../../../../src/test_helpers/spec_environment";

/** Settled run statuses. */
const TERMINAL = ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"];

/** How long one case's run may take before it is reported as never settling. */
const RUN_DEADLINE_MS = 15 * 60_000;

/**
 * How long a served query waits for the bind's string capability read. A
 * server waits 3 s, then answers live; the suite checks which tier can answer,
 * so a slow catalog must not decide it.
 */
const CAPABILITY_WAIT_MS = 60_000;

/** One case: a rendered package and the queries to answer, live then served. */
export interface WarehouseCase {
   /** Short and unique: names the environment. */
   tag: string;
   files: Record<string, string>;
   queries: {
      model: string;
      malloy: string;
      givens?: Record<string, unknown>;
   }[];
   /** Settings of the shape's own, over the shipped switch's. */
   env?: Record<string, string>;
}

/** The run's record, as the report shows it. */
export interface CaseBuild {
   status: string;
   error?: string;
   /** Each manifest entry's source and table. */
   tables: string[];
   /** The run's metadata, trimmed: refusals and the bind's outcome. */
   metadata?: unknown;
}

export interface CaseRun {
   /** Set when the package did not load or the run could not start. */
   loadError?: string;
   live: Outcome[];
   served: Outcome[];
   build?: CaseBuild;
   warnings: { code?: string; subject?: string; message?: string }[];
   verdicts: string[];
}

/** The harness for one warehouse: the run repository every case's service records in. */
export class WarehouseHarness {
   private db?: StorageDuckDB;
   private repo?: ResourceRepository;
   private env?: Environment;
   private service?: MaterializationService;
   private restoreCapabilityWait?: () => void;

   constructor(
      private readonly target: WarehouseTarget,
      /** The run's own schema, every case connection's default (Snowflake). */
      private readonly scratchSchema?: string,
   ) {}

   async open(): Promise<void> {
      this.restoreCapabilityWait =
         setCapabilityWaitMsForTests(CAPABILITY_WAIT_MS);
      this.db = new StorageDuckDB(":memory:");
      await this.db.initialize();
      await initializeSchema(this.db);
      this.repo = createDuckDBRepository(this.db);
      this.service = serviceOverEnvironment(
         () => this.repo!,
         () => {
            if (!this.env) throw new Error("no case environment is open");
            return this.env;
         },
      );
   }

   async close(): Promise<void> {
      this.restoreCapabilityWait?.();
      await this.db?.close().catch(() => undefined);
   }

   /** Run one case; never throws. */
   async run(c: WarehouseCase): Promise<CaseRun> {
      const out: CaseRun = { live: [], served: [], warnings: [], verdicts: [] };
      const restore = withSwitch(c.env);
      const root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), `whconf-${c.tag}-`)),
      );
      const envName = `whc_${c.tag}`;
      let pkg: Package | undefined;
      // This case's own: a previous case whose hook timed out may still be
      // settling, and must not clear or reach this one's environment.
      let env: Environment | undefined;
      try {
         // A worker reads its settings at spawn: plan under this case's.
         await freshLoadPool();
         const envPath = path.join(root, "env");
         writePackageFiles(path.join(envPath, "pkg"), c.files, {
            manifest: { name: "pkg", description: "warehouse conformance" },
         });
         env = await Environment.create(envName, envPath, [
            this.target.connection(this.scratchSchema),
         ]);
         // The run service reads the environment through this.
         this.env = env;
         await this.db!.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            [`env-${c.tag}`, envName, envPath],
         );
         try {
            await env.addPackage("pkg");
            pkg = await env.getPackage(parsePackageName("pkg"), false);
         } catch (error) {
            out.loadError = message(error);
            return out;
         }
         for (const q of c.queries) out.live.push(await runQuery(pkg, q));
         out.build = await this.build(envName);
         out.warnings = (
            pkg.getPackageMetadata({ accessRuleWarnings: true }).warnings ?? []
         ).map((w) => ({
            code: (w as { code?: string }).code,
            subject: (w as { subject?: string }).subject,
            message: (w as { message?: string }).message,
         }));
         for (const q of c.queries) out.served.push(await runQuery(pkg, q));
         out.verdicts = pkg
            .materialization()
            .serveVerdicts()
            .map(
               (v) =>
                  `${v.sourceName}:${v.verdict}${v.reason ? `:${v.reason}` : ""}`,
            );
      } catch (error) {
         out.loadError ??= message(error);
      } finally {
         await env?.closeAllConnections().catch(() => undefined);
         if (this.env === env) this.env = undefined;
         restore();
         fs.rmSync(root, { recursive: true, force: true });
      }
      return out;
   }

   /** Start a run of every planned source, and wait until it settles and its worker is gone. */
   private async build(envName: string): Promise<CaseBuild> {
      const created = await this.service!.createMaterialization(
         envName,
         "pkg",
         {
            forceRefresh: true,
         },
      );
      const deadline = Date.now() + RUN_DEADLINE_MS;
      let m: Materialization | null = null;
      for (;;) {
         m = await this.repo!.getMaterializationById(created.id);
         if (m && TERMINAL.includes(m.status)) break;
         if (Date.now() > deadline) {
            return { status: "NEVER_SETTLED", tables: [] };
         }
         await sleep(100);
      }
      const running = (
         this.service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         }
      ).runningAbortControllers;
      while (running.has(created.id)) await sleep(20);
      m = (await this.repo!.getMaterializationById(created.id)) ?? m;
      const entries = Object.values(
         (m.manifest as { entries?: Record<string, Record<string, unknown>> })
            ?.entries ?? {},
      );
      return {
         status: m.status,
         ...(m.error ? { error: m.error } : {}),
         tables: entries.map(
            (e) => `${String(e.sourceName)} -> ${String(e.physicalTableName)}`,
         ),
         ...(m.metadata ? { metadata: m.metadata } : {}),
      };
   }
}

function sleep(ms: number): Promise<void> {
   return new Promise((resolve) => setTimeout(resolve, ms));
}

function message(error: unknown): string {
   return error instanceof Error ? error.message : String(error);
}

/** One query against the package, as the DuckDB fixture's runner answers it. */
async function runQuery(
   pkg: Package,
   q: { model: string; malloy: string; givens?: Record<string, unknown> },
): Promise<Outcome> {
   const model = await heldModel(pkg, q.model);
   if (!model) return { error: `${q.model} did not load` };
   try {
      const result = await model.runQuery(
         unrecordedAudit(),
         {
            query: q.malloy,
            ...(q.givens
               ? { givens: q.givens as Record<string, GivenValue> }
               : {}),
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return { answer: answerOf(result) };
   } catch (error) {
      return { error: message(error) };
   }
}
