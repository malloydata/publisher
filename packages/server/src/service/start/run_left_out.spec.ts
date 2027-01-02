// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run does with the tables of a file that it goes without: it keeps those that
 * this file declared at their build, while its text is the same, and no other. So an
 * author who removes a declaration is never answered from the table that it left.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { DUCKLAKE } from "../connections/types/ducklake";
import { unrecordedAudit } from "../governance/access_record";
import { MaterializationScheduler } from "../materialization/run/materialization_scheduler";
import { pollUntil } from "../../test_helpers/poll";
import { parsePackageName, VersionRef } from "../core/identity";
import type { Package } from "../package/package";
import { internalErrorToHttpError } from "../../errors";
import type {
   ManifestEntry,
   SourceFailure,
} from "../materialization/domain/types";
import type {
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { serviceOverEnvironment } from "../../test_helpers/materialization_service_harness";
import { contractWithout, editVersion } from "../../test_helpers/left_out";
import { toApiRun } from "../../storage/mappers/run";

const WIDE = `#(materialize)
source: wide is warehouse.table('orders') -> { select: * }`;
const PEOPLE = `source: customers is warehouse.table('customers')
#(materialize)
source: people is customers -> { group_by: region; aggregate: n is count() }`;

let stand: HeldServer;
const store = () => stand.server.store as unknown as ResourceRepository;
const alter = async (...statements: string[]) => {
   for (const sql of statements) await stand.server.warehouse.runSQL(sql);
   stand.server.forgetSchemas();
};
const OTHER = `#(materialize)
source: other is warehouse.table('orders') -> { select: id }`;
const breaks = (text: string) => `${text}\nsource: broken is no_such_source`;

/** The last run, and the names of what its manifest holds. */
async function last(): Promise<
   Materialization & { names: string[]; failed: SourceFailure[] }
> {
   const [run] = await store().listMaterializations("env-1", "pkg");
   const { entries = {}, failures = {} } = (run!.manifest ?? {}) as {
      entries?: Record<string, ManifestEntry>;
      failures?: Record<string, SourceFailure>;
   };
   return {
      ...run!,
      names: Object.values(entries)
         .map(({ sourceName }) => sourceName!)
         .sort(),
      failed: Object.values(failures),
   };
}
const build = async (asked?: object) => {
   await stand.server.build(undefined, asked);
   return last();
};
/** Where the answer to `query` comes from, and its rows. */
async function ask(file: string, query: string, of?: Package) {
   const pkg = of ?? (await stand.server.loaded());
   const { servedFrom, compactResult } = await pkg["withModels"](
      [file],
      async ([model]) => model!.runQuery(unrecordedAudit(), { query }),
   );
   const rows = JSON.parse(
      JSON.stringify(compactResult, (_, value) =>
         typeof value === "bigint" ? Number(value) : value,
      ),
   ) as Record<string, unknown>[];
   return [servedFrom ?? "live", ...rows.map((row) => Object.values(row)[0])];
}

afterEach(() => stand.close());

describe("an extract", () => {
   const EXTRACT = `#(extract) into="lake.orders_x"
source: orders_x is warehouse.table('main.customers') -> { select: id }`;
   const SUM = "run: orders_x -> { aggregate: s is id.sum() }";
   const withoutNote = (text: string) => text.replace(/^#\(extract\).*\n/m, "");
   let lake: FileLake;
   let spies: { mockRestore(): void }[];
   beforeEach(async () => {
      lake = await fileLake();
      // The build writes the lake for real. The managed connection, which would read
      // it, holds nothing: a lake of files takes one session at a time. So an extract
      // that is bound answers an error here, and never live.
      const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
         async (session, alias) => {
            await session.runSQL(
               `ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`,
            );
            return true;
         },
      );
      stand = await heldServer(undefined, undefined, [
         { ...lake.destination, managed: true } as never,
      ]);
      const { environment } = stand.server;
      await lake.query("CREATE SCHEMA lake.extracts");
      await environment.update({
         storageDestinations: [
            {
               ...lake.destination,
               ducklakeConnection: {
                  ...lake.destination.ducklakeConnection!,
                  destinationSchema: "extracts",
               },
            },
         ],
      });
      // An extract reads no DuckDB connection that has `setupSQL`, as this one has.
      const own = environment.extractEnvironment();
      const extracts = spyOn(environment, "extractEnvironment").mockReturnValue(
         {
            ...own,
            connections: () =>
               own.connections!().map((each) =>
                  each.name === "warehouse"
                     ? { ...each, duckdbConnection: {} }
                     : each,
               ),
         },
      );
      spies = [attach, extracts];
      await stand.server.publish({
         "extract.malloy": EXTRACT,
         "wide.malloy": WIDE,
         "people.malloy": PEOPLE,
      });
      expect((await build()).names).toEqual(["orders_x", "people", "wide"]);
      await expect(ask("extract.malloy", SUM)).rejects.toThrow(
         "cannot be read now",
      );
   });
   afterEach(() => {
      for (const spy of spies) spy.mockRestore();
      lake.restore();
   });

   it("is not kept once its note is removed, while another file is left out", async () => {
      await editVersion(stand, {
         "extract.malloy": withoutNote,
         "people.malloy": breaks,
      });
      await alter("UPDATE customers SET id = id + 100");
      expect((await build()).names).toEqual(["wide"]);
      expect(await ask("extract.malloy", SUM)).toEqual(["live", 203]);
   }, 90_000);

   it("is not kept once its note is removed in the file that is left out", async () => {
      await editVersion(stand, {
         "extract.malloy": (text) => breaks(withoutNote(text)),
      });
      await alter("UPDATE customers SET id = id + 100");
      expect((await build()).names).toEqual(["people", "wide"]);
      await editVersion(stand, {
         "extract.malloy": (text) => text.replace(/\nsource: broken.*/, ""),
      });
      expect(await ask("extract.malloy", SUM)).toEqual(["live", 203]);
   }, 90_000);

   it("is kept while the text of its file is the same", async () => {
      await contractWithout(stand, "main.customers");
      await alter("ALTER TABLE customers RENAME TO gone");
      await stand.restart();
      expect((await build()).names).toContain("orders_x");
   }, 90_000);

   it("fails a run that can be tried again, where it fails for good beside a file whose table is away", async () => {
      await editVersion(stand, {
         "extract.malloy": (text) =>
            text.replace("select: id", "select: n is name::number"),
         "people.malloy": (text) => text.replace("#(materialize)\n", ""),
         // Another text, so that no table of it is kept.
         "wide.malloy": (text) => `${text}\n// edited`,
      });
      await contractWithout(stand, "orders");
      await alter("ALTER TABLE orders RENAME TO gone");
      await stand.restart();
      const { status, failed, metadata } = await build();
      expect(status).toBe("FAILED");
      expect(failed).toMatchObject([
         { sourceName: "orders_x", retryable: false },
      ]);
      expect(metadata).toMatchObject({
         errorRetryable: true,
         omittedFiles: [{ file: "wide.malloy", retryable: true }],
      });
   }, 90_000);
});

describe("a stored table", () => {
   const TABLES = `${PEOPLE} extend {
   #(rollup) grain=["region"]
   measure: total is n.sum()
}
source: with_view is customers extend {
   #(materialize)
   view: by_name is { group_by: name }
}`;
   const COUNT = "run: people -> { aggregate: s is n.sum() }";
   const FILES = { "wide.malloy": WIDE, "people.malloy": TABLES };
   const start = async (files: Record<string, string>, as?: object) => {
      await stand.server.publish(files, as);
      return (await build()).names;
   };
   /** Takes the table of `people.malloy` away, whose text stays the same. */
   const takeAway = async () => {
      await contractWithout(stand, "customers");
      await alter("ALTER TABLE customers RENAME TO gone");
      await stand.restart();
   };
   const bringBack = async () => {
      await alter("ALTER TABLE gone RENAME TO customers");
      await stand.restart();
      // As its first query has it do.
      await stand.held.tryNow({
         environmentName: "e1",
         packageName: "pkg",
         versionId: "1.0.0",
      });
   };
   beforeEach(async () => {
      stand = await heldServer();
   });

   it("is kept with its rollup and its view, and answers without a build once its file compiles", async () => {
      const names = await start(FILES);
      expect(names).toHaveLength(4);
      await takeAway();
      for (const asked of [{}, { forceRefresh: false }] as {
         forceRefresh?: boolean;
      }[]) {
         const run = await build(asked);
         expect([run.status, run.names, run.failed]).toEqual([
            "MANIFEST_FILE_READY",
            names,
            [],
         ]);
         // What rides on is counted as reused, as in a run of named sources.
         expect(run.metadata).toMatchObject(
            asked.forceRefresh === false
               ? { sourcesReused: 4 }
               : { sourcesBuilt: 1, sourcesReused: 3 },
         );
      }
      await bringBack();
      await alter("DELETE FROM customers WHERE id = 1");
      expect(await ask("people.malloy", COUNT)).toEqual(["database", 2]);
      expect((await build()).names).toEqual(names);
      expect(await ask("people.malloy", COUNT)).toEqual(["database", 1]);
   }, 90_000);

   describe("that declares refuse", () => {
      const REFUSE = PEOPLE.replace(
         "#(materialize)",
         "#(materialize) freshness.window=1h freshness.fallback=refuse",
      );
      const READS = `import "people.malloy"
source: reads is people extend { where: n > 0 }`;
      const REFUSING = {
         "wide.malloy": WIDE,
         "people.malloy": REFUSE,
         "reads.malloy": READS,
      };
      /** What the file and the one that imports it answer: rows, or an error's status and class. */
      const answers = () =>
         Promise.all(
            [
               ["people.malloy", COUNT],
               ["reads.malloy", COUNT.replace("people", "reads")],
            ].map(([file, query]) =>
               ask(file!, query!).catch(
                  (error) =>
                     `${internalErrorToHttpError(error).status} ${error.constructor.name}`,
               ),
            ),
         );
      const both = (answer: string | unknown[]) => [answer, answer];

      it("is kept while a table that its file reads is away, and answers 503 until the table is back", async () => {
         const names = await start(REFUSING);
         expect(await answers()).toEqual(both(["database", 2]));
         await takeAway();
         expect(await answers()).toEqual(both("503 ServiceUnavailableError"));
         expect((await build()).names).toEqual(names);
         expect(await answers()).toEqual(both("503 ServiceUnavailableError"));
         await bringBack();
         expect(await answers()).toEqual(both(["database", 2]));
      }, 90_000);

      it("answers 409 once its file is back, where no run had built it", async () => {
         await stand.server.publish(REFUSING);
         await takeAway();
         expect((await build()).names).toEqual(["wide"]);
         expect(await answers()).toEqual(both("503 ServiceUnavailableError"));
         await bringBack();
         expect(await answers()).toEqual(both("409 SourceRefusedError"));
      }, 90_000);

      it("answers 409 once its file is repaired, where a run went without the broken text", async () => {
         await start(REFUSING);
         await editVersion(stand, { "people.malloy": breaks });
         expect((await build()).names).toEqual(["wide"]);
         expect(await answers()).toEqual(both("409 ModelRefusedError"));
         await editVersion(stand, {
            "people.malloy": (text) => text.replace(/\nsource: broken.*/, ""),
         });
         expect(await answers()).toEqual(both("409 SourceRefusedError"));
         await build();
         expect(await answers()).toEqual(both(["database", 2]));
      }, 90_000);
   });

   it("is kept by a run of another source", async () => {
      const names = await start(FILES);
      await takeAway();
      expect((await build({ sourceNames: ["wide"] })).names).toEqual(names);
   }, 90_000);

   it("fails the run where it is all that the run could have built, and the manifest before stays", async () => {
      await start({ "people.malloy": TABLES });
      await takeAway();
      const { status, error, manifest } = await build();
      expect(status).toBe("FAILED");
      expect(manifest).toMatchObject({ entries: {}, failures: {} });
      expect(error).toMatch(/people\.malloy: Table "customers".*is gone/);
      await bringBack();
      expect(await ask("people.malloy", COUNT)).toEqual(["database", 2]);
   }, 90_000);

   it("is not kept where the run that wrote the manifest did not say which file declares it", async () => {
      await start(FILES);
      const { id, metadata } = await last();
      const { tableOwners, ...rest } = metadata!;
      expect(Object.keys(tableOwners as object)).toHaveLength(4);
      await store().updateMaterialization(id, { metadata: rest });
      await takeAway();
      expect((await build()).names).toEqual(["wide"]);
   }, 90_000);

   it.each([
      ["while another file is left out", (text: string) => text],
      ["in the file that is left out", breaks],
   ])(
      "is not kept once its note is removed %s",
      async (_, left) => {
         await start({
            "wide.malloy": WIDE,
            "people.malloy": PEOPLE,
            "other.malloy": OTHER,
         });
         const removed = (text: string) =>
            left(text.replace("#(materialize)\n", ""));
         await editVersion(stand, {
            "people.malloy": removed,
            ...(left === breaks ? {} : { "other.malloy": breaks }),
         });
         await alter("DELETE FROM customers WHERE id = 1");
         expect((await build()).names).toEqual(
            left === breaks ? ["other", "wide"] : ["wide"],
         );
         if (left === breaks) {
            await editVersion(stand, {
               "people.malloy": (text) =>
                  text.replace(/\nsource: broken.*/, ""),
            });
         }
         expect(await ask("people.malloy", COUNT)).toEqual(["live", 1]);
      },
      90_000,
   );

   it("is not kept under a name that the plan gives another table", async () => {
      const named = (text: string) =>
         text.replace("#(materialize)", '#(materialize) name="shared_name"');
      await start({ "wide.malloy": WIDE, "people.malloy": named(PEOPLE) });
      await takeAway();
      await editVersion(stand, { "wide.malloy": named });
      const { manifest, names } = await build();
      expect(names).toEqual(["wide"]);
      expect(JSON.stringify(manifest)).toContain("shared_name");
   }, 90_000);

   it("is not kept under a name that the plan gives a table which the run was not asked for", async () => {
      const named = (text: string) =>
         text.replace("#(materialize)", '#(materialize) name="shared_name"');
      await start({
         "wide.malloy": WIDE,
         "people.malloy": named(PEOPLE),
         "other.malloy": OTHER,
      });
      await takeAway();
      await editVersion(stand, { "wide.malloy": named });
      const { names } = await build({ sourceNames: ["other"] });
      expect(names).toContain("other");
      expect(names).not.toContain("people");
   }, 90_000);

   it("leaves the manifest with the first complete run over a repaired file, and the warehouse with its version", async () => {
      await start(FILES, { scope: "version" });
      await takeAway();
      const { names, manifest } = await build();
      expect(names).toHaveLength(4);
      const { entries } = manifest as {
         entries: Record<string, ManifestEntry>;
      };
      const ofPeople = Object.values(entries)
         .filter(({ sourceName }) => sourceName !== "wide")
         .map(({ physicalTableName }) => physicalTableName);
      const there = async () => {
         const { rows } = await stand.server.warehouse.runSQL(
            "SELECT table_name FROM information_schema.tables",
         );
         const tables = rows.map(
            (row) => (row as { table_name: string }).table_name,
         );
         return ofPeople.filter((name) =>
            tables.some((table) => name.replaceAll('"', "").endsWith(table)),
         );
      };
      expect(await there()).toEqual(ofPeople);
      await bringBack();
      await editVersion(stand, {
         "people.malloy": () =>
            "source: people is warehouse.table('customers')",
      });
      const after = await build();
      expect([after.names, after.metadata]).toMatchObject([["wide"], {}]);
      expect(after.metadata).not.toHaveProperty("omittedFiles");
      // They go with the version, as its other tables do, though its last run lacks them.
      const { environment } = stand.server;
      await stand.server.publish({ "wide.malloy": WIDE }, { version: "2.0.0" });
      await environment.getVersionService()!.setArchived("pkg", "1.0.0", true);
      await serviceOverEnvironment(
         store,
         () => environment,
      ).reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
      expect(await there()).toEqual([]);
   }, 90_000);

   it("rides beside a table that is still fresh and a source that fails, whose run ends as before", async () => {
      const bad = `#(materialize)
source: bad is warehouse.sql("SELECT CAST(region AS INTEGER) AS n FROM orders") -> { select: n }`;
      const names = await start({ ...FILES, "bad.malloy": bad });
      const before = await build({ forceRefresh: false });
      await takeAway();
      // One that fails by itself, beside tables that are all fresh, fails the run.
      const run = await build({ forceRefresh: false });
      expect([run.status, before.status]).toEqual(["FAILED", "FAILED"]);
      // Beside one that is built, it is a failure of its own.
      const built = await build();
      expect([built.status, built.names]).toEqual([
         "MANIFEST_FILE_READY",
         names,
      ]);
      for (const { failed, metadata } of [run, built]) {
         expect(failed.map(({ sourceName }) => sourceName)).toEqual(["bad"]);
         expect(metadata).toMatchObject({
            omittedFiles: [{ file: "people.malloy" }],
         });
      }
   }, 90_000);

   describe("under a schedule", () => {
      const schedule = "* * * * *";
      const fires = () => {
         const { environment } = stand.server;
         const scheduler = new MaterializationScheduler(
            { getLoadedEnvironments: () => [environment] } as never,
            serviceOverEnvironment(store, () => environment),
            { tickIntervalMs: 60_000, maxFiresPerTick: 10 },
         );
         let now = Date.now();
         return async () => {
            const before = (await store().listMaterializations("env-1", "pkg"))
               .length;
            // The first tick only arms it.
            for (let i = 0; i < 2; i++) {
               await scheduler.tick((now += 120_000));
               const runs = await store().listMaterializations("env-1", "pkg");
               if (runs.length > before) break;
            }
            const [run] = await store().listMaterializations("env-1", "pkg");
            await pollUntil(
               async () =>
                  (await store().getMaterializationById(run!.id))
                     ?.completedAt != null,
               60_000,
            );
            return last();
         };
      };

      it("is kept at each fire, whose run is a success that lists the file", async () => {
         const names = await start(FILES, { schedule });
         await takeAway();
         const fire = fires();
         const ids = new Set<string>();
         for (let i = 0; i < 2; i++) {
            const run = await fire();
            ids.add(run.id);
            expect(run.metadata).toMatchObject({
               trigger: "scheduler",
               omittedFiles: [
                  {
                     file: "people.malloy",
                     reason: "model_refused",
                     retryable: true,
                  },
               ],
            });
            expect([run.status, run.names]).toEqual([
               "MANIFEST_FILE_READY",
               names,
            ]);
         }
         expect(ids.size).toBe(2);
      }, 120_000);

      it("fails each fire where nothing else is stored", async () => {
         await start({ "people.malloy": TABLES }, { schedule });
         await editVersion(stand, { "people.malloy": breaks });
         const fire = fires();
         const ids = new Set<string>();
         for (let i = 0; i < 2; i++) {
            const { id, status, metadata } = await fire();
            ids.add(id);
            expect(status).toBe("FAILED");
            expect(metadata).toMatchObject({
               trigger: "scheduler",
               errorRetryable: false,
            });
         }
         expect(ids.size).toBe(2);
      }, 120_000);
   });

   it("goes on answering another version of the same text", async () => {
      // A run without instructions builds the shared tables of the latest alone.
      const { environment } = stand.server;
      await stand.server.publish(FILES, { scope: "package" });
      await stand.server.publish(FILES, { version: "1.1.0", scope: "package" });
      await environment.getVersionService()!.setLatest("pkg", "1.0.0");
      const { names } = await build();
      expect(names).toHaveLength(4);
      await takeAway();
      expect((await build()).names).toEqual(names);
      const other = await environment.getPackage(
         parsePackageName("pkg"),
         false,
         { versionId: VersionRef.parse("1.1.0") },
      );
      expect(await ask("people.malloy", COUNT, other)).toEqual(["database", 2]);
   }, 90_000);

   it("is a file's own: one that declares none fails no run", async () => {
      await start({ "wide.malloy": WIDE, "report.malloy": PEOPLE });
      await editVersion(stand, {
         "wide.malloy": (text) => text.replace("#(materialize)\n", ""),
         "report.malloy": (text) =>
            breaks(text.replace("#(materialize)\n", "")),
      });
      const { status, names } = await build();
      expect([status, names]).toEqual(["MANIFEST_FILE_READY", []]);
   }, 90_000);

   it.each([
      [
         "published",
         {},
         "The run goes without the file people.malloy, which declares the source of ",
      ],
      [
         "hidden",
         {
            "index.malloy": `import { wide } from "wide.malloy"\nexport { wide }`,
         },
         "The run goes without a file that the package does not publish, which declares the source of ",
      ],
   ])(
      "is told of without a line of its %s file",
      async (listed, index, says) => {
         const url = "https://acct.blob.core.windows.net/c/x.parquet?sv=1&sig=";
         const text = PEOPLE.replace(
            "group_by: region;",
            `where: region != '${url}FAKESIG123' and region != 'postgres://u:FAKEPW9@h/db'; group_by: region;`,
         );
         await start({ ...index, "wide.malloy": WIDE, "people.malloy": text });
         const held = await stand.server.loaded();
         const sources = Object.values(held.getBuildPlan().sources);
         await contractWithout(stand, "customers");
         await alter("ALTER TABLE customers RENAME COLUMN region TO region2");
         const asked = (...names: string[]) =>
            build({
               buildInstructions: names.map((name) => ({
                  sourceEntityId: sources.find((s) => s.name === name)!
                     .sourceEntityId,
                  materializedTableId: name,
                  physicalTableName: `host_${name}`,
                  generation: 1,
                  realization: "COPY",
               })),
            });
         const json = (value: unknown) =>
            JSON.stringify(value, (_, v) =>
               typeof v === "bigint" ? Number(v) : v,
            );
         const run = await asked("wide", "people");
         expect(run.names).toEqual(["wide"]);
         // Nothing else is asked for, so this run fails, and says why as its error.
         const alone = await asked("people");
         expect(alone.status).toBe("FAILED");
         const again = await stand.server.loaded();
         const summaries = [held, again].map((pkg) =>
            pkg.materialization().materializationSummary(),
         );
         const told = {
            run: json([run, toApiRun(run)]),
            alone: json([alone, toApiRun(alone)]),
            summaries: json(summaries),
            reload: json([again.getPackageMetadata(), again.inputsAnswer()]),
         };
         for (const [where, said] of Object.entries(told)) {
            expect([where, said.match(/FAKESIG123|FAKEPW9|group_by/g)]).toEqual(
               [where, null],
            );
         }
         const failed = summaries.flatMap((summary) =>
            summary!.items.flatMap(({ state, message }) =>
               state === "failed" ? [message] : [],
            ),
         );
         expect(failed.length).toBeGreaterThan(0);
         for (const reason of [
            run.failed[0]!.reason,
            alone.failed[0]!.reason,
            alone.error,
            ...failed,
         ]) {
            expect(reason).toContain(says);
            expect(reason).toContain("It does not compile.");
            if (listed === "hidden")
               expect(reason).not.toContain("people.malloy");
         }
      },
      90_000,
   );

   it("fails by its file's name where a host asks for it", async () => {
      await start(FILES);
      const pkg = await stand.server.loaded();
      const sources = Object.values(pkg.getBuildPlan().sources);
      const people = sources.find(({ name }) => name === "people")!;
      const wide = sources.find(({ name }) => name === "wide")!;
      await contractWithout(stand, "customers");
      await alter("ALTER TABLE customers RENAME TO gone");
      const { status, names, failed, metadata } = await build({
         buildInstructions: [wide, people].map(({ name, sourceEntityId }) => ({
            sourceEntityId,
            materializedTableId: name,
            physicalTableName: `host_${name}`,
            generation: 1,
            realization: "COPY",
         })),
      });
      expect([status, names]).toEqual(["MANIFEST_FILE_READY", ["wide"]]);
      expect(failed).toMatchObject([
         {
            sourceEntityId: people.sourceEntityId,
            code: "instruction_unresolved",
            reason: expect.stringContaining("the file people.malloy"),
         },
      ]);
      expect(metadata).not.toHaveProperty("tableOwners");
   }, 90_000);
});
