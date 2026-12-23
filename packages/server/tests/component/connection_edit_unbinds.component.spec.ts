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
import { locks } from "../../src/service/locks";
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
   const running = (
      service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   /** The run's record, once it has settled. */
   const settled = async (run: { id: string }) => {
      let row = await repo.getMaterializationById(run.id);
      while (
         running.has(run.id) ||
         !["MANIFEST_FILE_READY", "FAILED"].includes(row?.status ?? "")
      ) {
         await new Promise((resolve) => setTimeout(resolve, 20));
         row = await repo.getMaterializationById(run.id);
      }
      return row;
   };
   const built = await settled(
      await service.createMaterialization(
         "e1",
         "pkg",
         (options.versioned ? { version: "1.0.0" } : {}) as never,
      ),
   );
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

   const ask = async (query = READ, on = pkg): Promise<Answer> => {
      try {
         const result = await on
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
      envPath,
      src,
      service,
      settled,
      built,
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

/** `fn` as another request runs it, holding none of the caller's locks. */
function apart(fn: () => Promise<void>): Promise<void> {
   return new Promise((resolve, reject) => {
      locks.detach(() => fn().then(resolve, reject));
   });
}

/** Run `then` once, right after the first call of `target[method]` settles. */
function afterFirst(
   target: object,
   method: string,
   then: () => Promise<void>,
): void {
   const methods = target as Record<
      string,
      (...a: never[]) => Promise<unknown>
   >;
   const original = methods[method].bind(target);
   methods[method] = async (...args) => {
      methods[method] = original;
      const result = await original(...args);
      await apart(then);
      return result;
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

/** The version rows' store, whose writes a spec waits behind. */
function registryOf(versions: object): object {
   return (versions as { registry: object }).registry;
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

   it("applies an edit to a version that loaded before it and serves after it", async () => {
      await withFixture(SOURCE, { versioned: true }, async (f) => {
         const versions = f.env.getVersionService()!;
         const manifest = path.join(f.envPath, "host_manifest.json");
         fs.writeFileSync(manifest, JSON.stringify(f.built!.manifest));
         versions.cache.evict("pkg", "1.0.0");
         // The bind loads a copy off the cache, writes the row, then swaps
         // the copy in: the edit lands during the row write.
         afterFirst(registryOf(versions), "setVersionManifestPath", () =>
            f.edit(connection("b"), false),
         );
         const loaded = await versions.setManifest("pkg", "1.0.0", manifest);
         expect(versions.cache.peek("pkg", "1.0.0")).toBe(loaded);
         expect(await f.ask(READ, loaded)).toEqual({ total: LIVE, from: null });
         await loaded.materialization().plan.whenCurrent(60_000);
         expect(await f.ask(READ, loaded)).toEqual({ total: LIVE, from: null });
      });
   }, 120_000);

   it("applies an edit to a published version from the moment it is found", async () => {
      await withFixture(SOURCE, { versioned: true }, async (f) => {
         const versions = f.env.getVersionService()!;
         const next = path.join(path.dirname(f.src), "next");
         writePackageFiles(
            next,
            { "m.malloy": SOURCE },
            { manifest: { name: "pkg", description: "f", version: "1.0.1" } },
         );
         afterFirst(registryOf(versions), "commitPublish", () =>
            f.edit(connection("b"), false),
         );
         let found: Answer | undefined;
         f.env.setLatestMovedHook(async (_name: string, version: string) => {
            const copy = versions.cache.peek("pkg", version)!;
            found = await f.ask(READ, copy);
         });
         await versions.publish(
            "pkg",
            async (staging: string) => {
               await fs.promises.cp(next, staging, { recursive: true });
            },
            { sourceLocation: next, promotion: "on-publish" },
         );
         expect(found).toEqual({ total: LIVE, from: null });
      });
   }, 120_000);

   /** A run that `edits` overtook, once settled. */
   async function overtaken(
      f: Awaited<ReturnType<typeof fixture>>,
      edits: () => Promise<void>,
   ) {
      f.letGo();
      const runSQL = f.first.runSQL.bind(f.first);
      let edited = false;
      f.first.runSQL = async (sql, ...rest) => {
         if (!edited && /create.*table/i.test(sql)) {
            edited = true;
            await apart(edits);
         }
         return runSQL(sql, ...rest);
      };
      const run = await f.settled(
         await f.service.createMaterialization("e1", "pkg", {
            forceRefresh: true,
         }),
      );
      expect(edited).toBe(true);
      return run;
   }
   /** Set the environment's connections, as one edit. */
   const connections = (
      f: Awaited<ReturnType<typeof fixture>>,
      list: never[],
   ) => f.env.update({ name: "e1", connections: list } as never);

   it("fails a run that an edit overtook, and records none of its tables", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const run = await overtaken(f, () => f.edit(connection("b"), false));
         expect(run?.status).toBe("FAILED");
         expect(run?.error).toContain("edited to point elsewhere");
         expect((await f.ask()).total).toBe(LIVE);
      });
   }, 120_000);

   it("fails a run whose connection was deleted and created again", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const run = await overtaken(f, async () => {
            await connections(f, []);
            await connections(f, [connection("a")]);
         });
         expect(run?.status).toBe("FAILED");
         expect(run?.error).toContain("edited to point elsewhere");
      });
   }, 120_000);

   it("fails a run that a move and then many credential edits overtook", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const run = await overtaken(f, async () => {
            await connections(f, [connection("b")]);
            for (let i = 0; i < 70; i++) {
               await connections(f, [connection("b", `key${i}`)]);
            }
         });
         expect(run?.status).toBe("FAILED");
         expect(run?.error).toContain("edited to point elsewhere");
      });
   }, 120_000);

   // More edits than an environment keeps a record of, one by one.
   it("finishes a run that 70 credential edits overtook", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const run = await overtaken(f, async () => {
            for (let i = 0; i < 70; i++) {
               await connections(f, [connection("a", `key${i}`)]);
            }
         });
         expect(run?.error ?? null).toBeNull();
         expect(run?.status).toBe("MANIFEST_FILE_READY");
      });
   }, 120_000);

   it("finishes a run that edits to a connection it does not use overtook", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const other = (attached: string) =>
            ({
               ...(connection(attached) as object),
               name: "elsewhere",
            }) as never;
         const run = await overtaken(f, async () => {
            for (let i = 0; i < 70; i++) {
               await connections(f, [connection("a"), other(`o${i}`)]);
            }
            await connections(f, [connection("a")]);
         });
         expect(run?.error ?? null).toBeNull();
         expect(run?.status).toBe("MANIFEST_FILE_READY");
      });
   }, 120_000);

   it("answers live when a stored view's query fails after the edit", async () => {
      await withFixture(VIEW, {}, async (f) => {
         const runSQL = f.first.runSQL.bind(f.first);
         let edited = false;
         f.first.runSQL = async (sql, ...rest) => {
            if (!edited && sql.includes("summary_t")) {
               edited = true;
               await apart(() => f.edit(connection("b"), false));
               throw new Error("permission denied for table");
            }
            return runSQL(sql, ...rest);
         };
         expect(await f.ask("run: s -> v")).toEqual({
            total: LIVE,
            from: "live_fallback",
         });
         expect(edited).toBe(true);
      });
   }, 120_000);

   it("binds the table again after an edit that overtook its re-admission", async () => {
      await withFixture(SOURCE, {}, async (f) => {
         const binding = f.pkg.materialization()
            .binding as unknown as BindingLifecycle;
         await f.edit(connection("b"));
         await f.edit(connection("a"));
         await binding.bindCompiled({ database: binding.givenDatabase()! });
         // Hold the commits, so the re-admission waits behind one.
         let release: () => void = () => undefined;
         const chain = binding as unknown as { commitChain: Promise<unknown> };
         chain.commitChain = chain.commitChain.then(
            () => new Promise<void>((resolve) => (release = resolve)),
         );
         await f.planned();
         await f.edit(connection("b"));
         release();
         await f.pkg.materialization().plan.whenCurrent(60_000);
         await f.edit(connection("a"));
         await f.pkg.materialization().plan.whenCurrent(60_000);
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
