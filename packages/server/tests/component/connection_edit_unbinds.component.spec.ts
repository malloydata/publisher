// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection edit that moves stored-table addresses unbinds the tables on
 * that connection at once, while the build plan is still being made again: a
 * query after the edit never reads a table of the same name the edited
 * connection reaches (999 here), only the live answer (100) or the source's
 * own refusal. An edit that moves no address unbinds nothing.
 *
 * Every fixture edits the name of an attached database, over one DuckDB file:
 * the edit moves the addresses, and the file's rows stand for the database
 * the edited connection reaches.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { BindingLifecycle } from "../../src/service/materialization/binding_lifecycle";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const LIVE = 100;
const WRONG = 999;

const connection = (attached: string, secretAccessKey = "y") =>
   ({
      name: "warehouse",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: attached,
               type: "s3",
               s3Connection: {
                  accessKeyId: "x",
                  secretAccessKey,
                  region: "us-east-1",
               },
            },
         ],
      },
   }) as never;

const SOURCE = `##! experimental { persistence }
#(materialize) name="summary_t"
source: s is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
`;
const REFUSING = SOURCE.replace(
   'name="summary_t"',
   'name="summary_t" freshness.window="1h" freshness.fallback="refuse"',
);
const ROLLUP = `##! experimental { persistence }
source: s is warehouse.table('t') extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`;
const VIEW = `##! experimental { persistence }
source: s is warehouse.table('t') extend {
  #(materialize) name="summary_t"
  view: v is { group_by: cat; aggregate: total is amt.sum() }
}
`;
const READ = "run: s -> { select: * }";

type Answer = {
   total?: number;
   from: string | null;
   error?: string;
   code?: string;
};

interface Options {
   versioned?: boolean;
   /** The stored table's column behind `total`. */
   column?: string;
}

async function fixture(model: string, options: Options = {}) {
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "connection-edit-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   const src = options.versioned
      ? path.join(root, "source")
      : path.join(envPath, "pkg");
   writePackageFiles(
      src,
      { "m.malloy": model },
      {
         manifest: {
            name: "pkg",
            description: "f",
            ...(options.versioned ? { version: "1.0.0" } : {}),
         },
      },
   );
   const db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      ["env-1", "e1", envPath],
   );
   const repo = createDuckDBRepository(db);
   const env = await Environment.create("e1", envPath, [connection("a")], []);
   const first = await env.getMalloyConnection("warehouse");
   await first.runSQL("CREATE TABLE t AS SELECT 'x' cat, 1::INTEGER amt");
   if (options.versioned) {
      env.bindVersions(repo, "env-1", {
         downloaderFor: (_p: unknown, l: string) => async (staging: string) => {
            await fs.promises.cp(l, staging, { recursive: true });
         },
      } as never);
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, "env-1"));
      await env.getVersionService()!.publish(
         "pkg",
         async (staging: string) => {
            await fs.promises.cp(src, staging, { recursive: true });
         },
         { sourceLocation: src, promotion: "on-publish" },
      );
   } else {
      await env.addPackage("pkg");
   }
   const pkg = await env.getPackage(
      parsePackageName("pkg"),
      false,
      options.versioned ? { versionId: VersionRef.parse("1.0.0") } : {},
   );
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const run = await service.createMaterialization(
      "e1",
      "pkg",
      (options.versioned ? { version: "1.0.0" } : {}) as never,
   );
   const running = (
      service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   let built = await repo.getMaterializationById(run.id);
   while (
      running.has(run.id) ||
      !["MANIFEST_FILE_READY", "FAILED"].includes(built?.status ?? "")
   ) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      built = await repo.getMaterializationById(run.id);
   }
   expect(built?.error ?? null).toBeNull();
   const table = Object.values(
      (
         built?.manifest as unknown as {
            entries: Record<string, { physicalTableName: string }>;
         }
      ).entries,
   )[0].physicalTableName;

   // The database the edited connection reaches: other rows, and a table of
   // the stored table's name whose columns fit.
   await first.runSQL(`UPDATE t SET amt = ${LIVE}`);
   await first.runSQL(
      `UPDATE "${table}" SET ${options.column ?? "total"} = ${WRONG}`,
   );

   // Hold every plan made after an edit until it is let go.
   const refresh = pkg.refreshBuildPlan.bind(pkg);
   let letGo: () => void = () => undefined;
   const held = new Promise<void>((resolve) => (letGo = resolve));
   pkg.refreshBuildPlan = async (...args) => {
      await held;
      return refresh(...args);
   };

   const ask = async (query = READ): Promise<Answer> => {
      try {
         const result = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         const rows = result.compactResult as unknown as { total: unknown }[];
         return {
            total: Number(rows[0].total),
            from: result.servedFrom ?? null,
         };
      } catch (error) {
         return {
            from: null,
            error: (error as Error).message,
            code: (error as { finding?: { code?: string } }).finding?.code,
         };
      }
   };
   return {
      env,
      pkg,
      first,
      ask,
      letGo: () => letGo(),
      /** Edit the connection; `drain` closes the one it replaced now. */
      edit: async (to: never, drain = true) => {
         await env.update({ name: "e1", connections: [to] } as never);
         if (drain) {
            await (
               env as unknown as {
                  releaseAllRetiredConnectionGenerations(): Promise<void>;
               }
            ).releaseAllRetiredConnectionGenerations();
         }
      },
      planned: async () => {
         letGo();
         await pkg.materialization().plan.whenCurrent(60_000);
      },
      close: async () => {
         letGo();
         await env.closeAllConnections().catch(() => undefined);
         await db.close();
         fs.rmSync(root, { recursive: true, force: true });
      },
   };
}

async function withFixture(
   model: string,
   options: Options,
   body: (f: Awaited<ReturnType<typeof fixture>>) => Promise<void>,
): Promise<void> {
   const f = await fixture(model, options);
   try {
      await body(f);
   } finally {
      await f.close();
   }
}

/** Poll until `ask` answers from the stored table, or give up. */
async function servedAgain(ask: () => Promise<Answer>): Promise<Answer> {
   let answer = await ask();
   for (let i = 0; i < 200 && answer.from !== "database"; i++) {
      await new Promise((resolve) => setTimeout(resolve, 25));
      answer = await ask();
   }
   return answer;
}

describe("a connection edit that moves stored-table addresses", () => {
   beforeAll(async () => {
      await freshLoadPool();
   });
   afterAll(async () => {
      await freshLoadPool();
   });

   const kinds: [string, string, string, Options][] = [
      ["an unversioned package's source", SOURCE, READ, {}],
      ["a version's source", SOURCE, READ, { versioned: true }],
      [
         "a rollup",
         ROLLUP,
         "run: s -> { group_by: cat; aggregate: total }",
         { column: "total__partial" },
      ],
      ["a stored view", VIEW, "run: s -> v", {}],
   ];
   for (const [kind, model, query, options] of kinds) {
      it(`answers ${kind} live while the new plan is held back, and after`, async () => {
         await withFixture(model, options, async (f) => {
            expect(await f.ask(query)).toEqual({
               total: WRONG,
               from: "database",
            });
            await f.edit(connection("b"));
            expect(f.pkg.materialization().plan.isStale()).toBe(true);
            for (let i = 0; i < 5; i++) {
               expect(await f.ask(query)).toEqual({ total: LIVE, from: null });
            }
            expect(f.pkg.materialization().plan.isStale()).toBe(true);
            await f.planned();
            expect(await f.ask(query)).toEqual({ total: LIVE, from: null });
         });
      }, 120_000);
   }

   it("refuses a source whose fallback is refuse, as a withdrawn table", async () => {
      await withFixture(REFUSING, {}, async (f) => {
         expect((await f.ask()).from).toBe("database");
         await f.edit(connection("b"));
         const answer = await f.ask();
         expect(answer.total).toBeUndefined();
         expect(answer.code).toBe("load-table-withdrawn");
      });
   }, 120_000);

   it("discards the rows of a query pinned before the edit that ran across it", async () => {
      for (const [model, expected] of [
         [SOURCE, { total: LIVE, from: "live_fallback" }],
         [REFUSING, { code: "load-table-withdrawn", from: null }],
      ] as const) {
         await withFixture(model, {}, async (f) => {
            const runSQL = f.first.runSQL.bind(f.first);
            let edited = false;
            f.first.runSQL = async (sql, ...rest) => {
               if (!edited && sql.includes("summary_t")) {
                  edited = true;
                  await f.edit(connection("b"), false);
               }
               return runSQL(sql, ...rest);
            };
            expect(await f.ask()).toMatchObject(expected);
            expect(edited).toBe(true);
         });
      }
   }, 120_000);

   it("binds the table again once a plan holds its address again", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         await f.edit(connection("b"));
         expect(await f.ask()).toEqual({ total: LIVE, from: null });
         await f.edit(connection("a"));
         // Back at the old address, but no plan has said so yet.
         expect(await f.ask()).toEqual({ total: LIVE, from: null });
         await f.planned();
         expect(await servedAgain(f.ask)).toEqual({
            total: WRONG,
            from: "database",
         });
      });
   }, 120_000);

   it("binds a manifest that arrived before the new plan once the plan is made", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const binding = f.pkg.materialization()
            .binding as unknown as BindingLifecycle;
         const given = binding.givenDatabase()!;
         expect(Object.keys(given)).toHaveLength(1);
         await f.edit(connection("b"));
         await f.edit(connection("a"));
         await binding.bindCompiled({ database: given });
         expect(await f.ask()).toEqual({ total: LIVE, from: null });
         await f.planned();
         expect(await servedAgain(f.ask)).toEqual({
            total: WRONG,
            from: "database",
         });
      });
   }, 120_000);

   it("unbinds nothing when only a credential changed", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         await f.edit(connection("a", "rotated"));
         expect(f.pkg.materialization().plan.isStale()).toBe(true);
         expect(await f.ask()).toEqual({ total: WRONG, from: "database" });
         await f.planned();
         expect(await f.ask()).toEqual({ total: WRONG, from: "database" });
      });
   }, 120_000);
});
