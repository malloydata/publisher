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
import { parsePackageName, VersionRef } from "../core/identity";
import type { Package } from "../package/package";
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
import { contractWithout, editVersion } from "../../test_helpers/left_out";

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
         const other = `#(materialize)
source: other is warehouse.table('orders') -> { select: id }`;
         await start({
            "wide.malloy": WIDE,
            "people.malloy": PEOPLE,
            "other.malloy": other,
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
