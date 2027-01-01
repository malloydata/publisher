// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The bind of a version from its file, with no model loaded and nothing compiled. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Malloy, type SQLSourceRequest } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { contractFor } from "../../test_helpers/contract_fixture";
import { logger } from "../../logger";
import * as metrics from "../../materialization_metrics";
import * as storedFacts from "../address/stored_facts";
import type { GivenInput } from "../compile/saves/given_schemas";
import type { MissingInput } from "../compile/saves/model_keys";
import { VersionFiles } from "../compile/saves/version_file";
import { makeWholeSaves, writeVersionFile } from "../compile/saves/whole_saves";
import { NO_PEERS } from "../connections/connection_digest_peers";
import type { BindFrom } from "./bind_version";
import { bindVersion } from "./binding_lifecycle";
import type { ObservedColumns } from "./domain/types";
import { planAtSettings } from "./plan/plan_at_settings";
import type { StoredTables } from "./plan/stored_tables";

const MODEL = `source: orders is duckdb.sql("SELECT 1 AS id, 'a' AS category")
#(materialize)
source: by_category is orders -> { group_by: category; aggregate: n is count() }
#(materialize)
source: ids is orders -> { group_by: id }
`;
const COLUMNS = {
   by_category: [
      { name: "category", type: "string" },
      { name: "n", type: "number" },
   ],
   ids: [{ name: "id", type: "number" }],
};
const AT = {
   environmentName: "env",
   packageName: "pkg",
   digestShared: {},
   connection: () => ({
      identity: "identity",
      type: "duckdb",
      managed: false,
   }),
};
const MANIFEST = {
   from: "manifest",
   location: "/manifests/one.json",
   digest: "d1",
} as const;

const duckdb = new DuckDBConnection("duckdb");
afterAll(() => duckdb.close());

async function schemaOf(input: MissingInput): Promise<GivenInput> {
   if (input.kind !== "sql") throw new Error("the model reads SQL alone");
   const { structDef, error } = await duckdb.fetchSchemaForSQLStruct(
      {
         type: "sql_select",
         name: input.sql,
         selectStr: input.sql,
         connection: input.connection,
         dialect: input.dialect,
         fields: [],
      } as unknown as SQLSourceRequest,
      {},
   );
   if (!structDef) throw new Error(error);
   return { ...input, schema: structDef };
}

let stored: StoredTables;
let addresses: Record<keyof typeof COLUMNS, string>;
beforeAll(async () => {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "bind-version-"));
   try {
      const folder = path.join(root, "package");
      fs.mkdirSync(folder);
      fs.writeFileSync(path.join(folder, "m.malloy"), MODEL);
      const saves = await makeWholeSaves(
         {
            folder,
            directory: path.join(root, "saves"),
            paths: ["m.malloy"],
            inputs: [],
            connections: [{ name: "duckdb", dialect: "duckdb" }],
            queriesLimited: false,
            storedTables: {
               materialization: null,
               versionScoped: false,
               extractReaderStored: [],
               version: {
                  id: "1.0.0",
                  files: { files: new Map(), refused: new Map() },
               },
            },
         },
         async (missing) => ({
            inputs: await Promise.all(missing.map(schemaOf)),
            connections: [],
         }),
      );
      const versions = new VersionFiles(path.join(root, "saves"));
      const written = await writeVersionFile(versions, {
         ...saves,
         contentHash: "content",
      });
      const file = await versions.get(written!.key);
      if (!file.found) throw new Error(file.reason);
      const tables = file.version.storedTables!;
      if ("failed" in tables) throw new Error(tables.failed);
      stored = tables;
      addresses = Object.fromEntries(
         Object.values(planAtSettings(stored, AT).plan!.sources!).map(
            ({ name, sourceEntityId }) => [name, sourceEntityId],
         ),
      ) as typeof addresses;
   } finally {
      fs.rmSync(root, { recursive: true, force: true });
   }
});

const spies: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const spy of spies.splice(0)) spy.mockRestore();
});

function bind(
   tables: BindFrom | null,
   {
      storedTables = stored,
      columns = {},
      connection = AT.connection,
      readFails,
   }: {
      /** Whose columns cannot be read, alone or with others'. */
      readFails?: keyof typeof COLUMNS;
      storedTables?: Parameters<typeof bindVersion>[0]["storedTables"];
      columns?: Partial<Record<keyof typeof COLUMNS, ObservedColumns>>;
      connection?: Parameters<typeof bindVersion>[0]["connection"];
   } = {},
) {
   const compiles = spyOn(Malloy, "compile");
   const declines = spyOn(metrics, "recordSourceDeclined");
   const binds = spyOn(metrics, "recordSourceBound");
   spies.push(compiles, declines, binds);
   return bindVersion({
      ...AT,
      connection,
      versionId: "1.0.0",
      storedTables,
      tables,
      digestShared: NO_PEERS,
      readColumns: async (entries) => {
         if (readFails && addresses[readFails] in entries) {
            throw new Error("the read failed");
         }
         return new Map(
            Object.keys(entries).map((address) => {
               const name = Object.entries(addresses).find(
                  ([, of]) => of === address,
               )![0] as keyof typeof COLUMNS;
               return [
                  address,
                  columns[name] ?? {
                     columns: COLUMNS[name],
                     dialect: "duckdb",
                  },
               ];
            }),
         );
      },
      mode: "published",
   }).then((bound) => {
      expect(compiles).not.toHaveBeenCalled();
      return {
         ...bound,
         serves: bound.snapshot.bindings.map((b) => b.sourceName).sort(),
         counted: declines.mock.calls.map(([reason]) => reason),
         boundCount: binds.mock.calls.length,
      };
   });
}

const entriesOf = (...names: (keyof typeof COLUMNS)[]) =>
   Object.fromEntries(
      names.map((name) => [
         addresses[name],
         {
            tableName: `s.${name}`,
            connectionName: "duckdb",
            contract: contractFor(
               COLUMNS[name].map((column) => ({
                  name: column.name,
                  type: column.type === "number" ? "BIGINT" : "VARCHAR",
               })),
            ),
         },
      ]),
   );

describe("a version's bind", () => {
   it("serves each table that the manifest names, and reports it", async () => {
      const tables = entriesOf("by_category", "ids");
      const bound = await bind({ ...MANIFEST, tables, extracts: {} });
      expect(bound.serves).toEqual(["by_category", "ids"]);
      expect(bound.status).toEqual({
         manifestBindingStatus: "bound",
         manifestEntryCount: 2,
         boundManifestUri: MANIFEST.location,
         boundManifestDigest: MANIFEST.digest,
      });
      expect(bound.row).toEqual({
         location: MANIFEST.location,
         digest: MANIFEST.digest,
         tables,
         extracts: {},
      });
      expect(bound.boundCount).toBe(2);
      expect(bound.outcome.declined).toEqual([]);
   });

   it("says and counts each table that it leaves out", async () => {
      const bound = await bind({
         ...MANIFEST,
         tables: {
            ...entriesOf("ids"),
            gone: { tableName: "s.gone", connectionName: "duckdb" },
         },
         extracts: {
            copy: {
               extract: { address: "copy" },
               physicalTableName: "c",
            } as never,
            old: { destination: "lake", physicalTableName: "t" } as never,
         },
      });
      expect(bound.serves).toEqual(["ids"]);
      expect(bound.outcome.declined.map((d) => d.address)).toEqual([
         "gone",
         "old",
      ]);
      expect(bound.counted).toEqual(
         bound.outcome.declined.map(({ reason }) => reason),
      );
      expect(
         [...bound.snapshot.handles.values()].map((h) => [h.kind, h.address]),
      ).toEqual([
         ["stored", addresses.ids],
         ["extract", "copy"],
      ]);
      expect(bound.outcome.notFound).toHaveLength(1);
      expect(bound.outcome.notFound[0]).toStartWith("by_category@");
   });

   it("logs a table that it leaves out by a code, never by a name that its host gave it", async () => {
      const warn = spyOn(logger, "warn");
      spies.push(warn);
      await bind({
         ...MANIFEST,
         tables: {
            gone: {
               tableName: "public.secret_host_table",
               connectionName: "duckdb",
            },
         },
         extracts: {},
      });
      const fields = (warn.mock.calls as unknown[][]).flatMap(
         ([message, more]) =>
            String(message).includes("is not bound") ? [more] : [],
      ) as { sourceEntityId: string; reason: string }[];
      expect(fields).toHaveLength(1);
      expect(fields[0]!.sourceEntityId).toBe("gone");
      expect(fields[0]!.reason).toMatch(/^[a-z_]+$/);
      expect(JSON.stringify(warn.mock.calls)).not.toContain(
         "secret_host_table",
      );
   });

   it("tells of a table not found only where the manifest names one that it does not know", async () => {
      const bound = await bind({
         ...MANIFEST,
         tables: entriesOf("ids"),
         extracts: {},
      });
      expect(bound.outcome.notFound).toEqual([]);
   });

   it("logs each table that is not found, with the source and the way out", async () => {
      const warn = spyOn(logger, "warn");
      try {
         await bind({
            ...MANIFEST,
            tables: {
               other: { tableName: "s.other", connectionName: "duckdb" },
            },
            extracts: {},
         });
         const calls = warn.mock.calls as unknown as [
            string,
            Record<string, string>,
         ][];
         const logged = calls.flatMap(([message, fields]) =>
            message.startsWith("The manifest has no entry") ? [fields] : [],
         );
         expect(logged.map(({ sourceName }) => sourceName).sort()).toEqual([
            "by_category",
            "ids",
         ]);
         expect(logged[0]).toMatchObject({
            packageName: "pkg",
            code: "load-table-entry-missing",
            why: expect.stringContaining(
               "publish the version again and build it",
            ),
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("serves what the row holds when the manifest cannot be read, and keeps the row", async () => {
      const bound = await bind({
         ...MANIFEST,
         from: "row",
         tables: entriesOf("ids"),
         extracts: {},
      });
      expect(bound.serves).toEqual(["ids"]);
      expect(bound.status).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestDigest: "d1",
      });
      expect(bound.row).toBeUndefined();
   });

   it("reports a failed bind when neither the manifest nor a row can be read", async () => {
      const bound = await bind(null);
      expect(bound.serves).toEqual([]);
      expect(bound.status).toEqual({
         manifestBindingStatus: "bind_failed",
         manifestEntryCount: 0,
         boundManifestUri: null,
         boundManifestDigest: null,
      });
      expect(bound.row).toBeUndefined();
      // What the version stores is still known, so what may answer live is.
      expect(Object.keys(bound.plan!.plan!.sources!)).toHaveLength(2);
      expect(bound.snapshot.manifestUnread).toBe(true);
      const read = await bind({ ...MANIFEST, tables: {}, extracts: {} });
      expect(read.snapshot.manifestUnread).toBeUndefined();
   });

   it("binds the tables of this server's own runs, which no row holds", async () => {
      const from = { from: "runs", extracts: {} } as const;
      const bound = await bind({ ...from, tables: entriesOf("ids") });
      expect(bound.serves).toEqual(["ids"]);
      expect(bound.status).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestDigest: null,
      });
      expect(bound.row).toBeUndefined();
      const none = await bind({ ...from, tables: {} });
      expect(none.status.manifestBindingStatus).toBe("unbound");
   });

   it("declines every table, and says so, when the tables could not be planned", async () => {
      const bound = await bind(
         { ...MANIFEST, tables: entriesOf("by_category", "ids"), extracts: {} },
         {
            storedTables: {
               failed: "no plan",
               refusing: [
                  { sourceID: "ids@m", name: "ids" },
                  { modelPath: "m.malloy", name: "asked" },
               ],
               sourceBases: { "far@n": [{ base: "ids@m", by: "extend" }] },
            },
         },
      );
      expect(bound.serves).toEqual([]);
      expect(bound.planFailed).toBe("no plan");
      // One whose author asked that it is never answered live is still held.
      expect(
         [...bound.snapshot.handles.values()].map((h) =>
            h.kind === "stored" ? h.refusing : undefined,
         ),
      ).toEqual([
         { sourceName: "ids", sourceIDs: ["ids@m"], built: false },
         {
            sourceName: "asked",
            sourceIDs: [],
            query: { modelPath: "m.malloy", name: "asked" },
            built: false,
         },
      ]);
      // And so is one that is written over it in another file.
      expect(bound.snapshot.saved).toEqual({
         bases: { "far@n": [{ base: "ids@m", by: "extend" }] },
         known: new Set(["ids@m", "far@n"]),
      });
      expect(bound.counted).toEqual([
         "build_plan_unavailable",
         "build_plan_unavailable",
      ]);
   });

   describe("leaves out one table that a step fails on, with its reason, and binds the others", () => {
      const all = () => entriesOf("by_category", "ids");
      const at = (name: keyof typeof COLUMNS) => addresses[name];
      const ids = () =>
         Object.keys(stored.tables).find((of) => of.startsWith("ids@"))!;
      const withIds = (change: object): StoredTables => ({
         ...stored,
         tables: {
            ...stored.tables,
            [ids()]: { ...stored.tables[ids()]!, ...change },
         },
      });
      const entry = (change: object) => ({
         ...all(),
         [at("ids")]: { ...all()[at("ids")]!, ...change },
      });
      const STEPS: Record<
         string,
         () => {
            tables?: ReturnType<typeof entriesOf>;
            extracts?: Record<string, never>;
            given?: Parameters<typeof bind>[1];
            declined: string[];
            unread?: number;
         }
      > = {
         "asking for its connection": () => ({
            given: {
               storedTables: {
                  ...withIds({
                     address: {
                        ...stored.tables[ids()]!.address,
                        connectionName: "other",
                     },
                  }),
                  connections: ["duckdb", "other"],
               },
               connection: (name: string) => {
                  if (name === "other") throw new Error("no such connection");
                  return AT.connection();
               },
            },
            declined: ["refused"],
         }),
         "reading its facts": () => ({
            given: { storedTables: withIds({ address: undefined }) },
            declined: ["refused"],
         }),
         "computing its address": () => {
            const real = storedFacts.storedAddressOfFacts;
            const theirs = stored.tables[ids()]!.address;
            spies.push(
               spyOn(storedFacts, "storedAddressOfFacts").mockImplementation(
                  (facts, of) => {
                     if (facts === theirs) throw new Error("no address");
                     return real(facts, of);
                  },
               ),
            );
            return { declined: ["refused"] };
         },
         "reading its contract": () => ({
            tables: entry({
               contract: new Proxy(
                  {},
                  {
                     get: () => {
                        throw new Error("not a contract");
                     },
                  },
               ),
            }) as never,
            declined: ["bind_failed"],
         }),
         "admitting it": () => ({
            tables: entry({ tableName: 7 }) as never,
            declined: ["bind_failed"],
         }),
         "reading its columns": () => ({
            given: { readFails: "ids" },
            declined: [],
            unread: 1,
         }),
         "holding it to its columns": () => ({
            given: { columns: { ids: { columns: null } as never } },
            declined: ["bind_failed"],
         }),
         "reading an extract's entry": () => ({
            extracts: { copy: null as never },
            declined: ["bind_failed"],
         }),
      };
      for (const [step, make] of Object.entries(STEPS)) {
         if (make !== STEPS["reading an extract's entry"]) {
            it(`${step}: refused, not answered live, where it is declared so`, async () => {
               const { tables, given } = make();
               const from = (given?.storedTables ?? stored) as StoredTables;
               const plan = from.plan.plan!;
               const refusing = {
                  ...from,
                  plan: {
                     ...from.plan,
                     plan: {
                        ...plan,
                        sources: {
                           ...plan.sources,
                           [ids()]: {
                              ...plan.sources![ids()]!,
                              freshness: { fallback: "refuse" as const },
                           },
                        },
                     },
                  },
               } as StoredTables;
               const bound = await bind(
                  { ...MANIFEST, tables: tables ?? all(), extracts: {} },
                  { ...given, storedTables: refusing },
               );
               expect(bound.serves).toEqual(["by_category"]);
               expect(
                  [...bound.snapshot.handles.values()].flatMap((h) =>
                     h.kind === "stored" ? (h.refusing?.sourceName ?? []) : [],
                  ),
               ).toEqual(["ids"]);
            });
         }
         it(step, async () => {
            const { tables, extracts, given, declined, unread } = make();
            const bound = await bind(
               {
                  ...MANIFEST,
                  tables: tables ?? all(),
                  extracts: extracts ?? {},
               },
               given,
            );
            expect(bound.serves).toEqual(
               extracts ? ["by_category", "ids"] : ["by_category"],
            );
            expect(bound.counted).toEqual(declined as never);
            expect(
               bound.outcome.declined
                  .filter(({ reason }) => reason === "bind_failed")
                  .every(({ code }) => code !== undefined),
            ).toBe(true);
            expect(bound.outcome.unread).toHaveLength(unread ?? 0);
            // A table that is refused counts: the host wrote its entry.
            expect(bound.boundCount).toBe(
               extracts || !declined.includes("bind_failed") ? 2 : 1,
            );
         });
      }
   });

   for (const reason of ["not_found", "catalog_query_failed"] as const) {
      it(`leaves out a table that cannot be read, also for a missing right: ${reason}`, async () => {
         const bound = await bind(
            {
               ...MANIFEST,
               tables: entriesOf("by_category", "ids"),
               extracts: {},
            },
            { columns: { ids: { unread: reason } as ObservedColumns } },
         );
         expect(bound.serves).toEqual(["by_category"]);
         expect(bound.outcome.unread).toHaveLength(1);
         // Not read is not incompatible: a later bind may read it.
         expect(bound.outcome.incompatible).toEqual([]);
      });
   }

   it("binds no table of a connection that does not resolve", async () => {
      const bound = await bind(
         { ...MANIFEST, tables: entriesOf("ids"), extracts: {} },
         { connection: () => undefined },
      );
      expect(bound.serves).toEqual([]);
      expect(bound.counted).toHaveLength(1);
   });

   it("addresses a table by its connection's type, not by its Malloy dialect", async () => {
      const facts = spyOn(storedFacts, "storedAddressOfFacts");
      spies.push(facts);
      await bind(
         { ...MANIFEST, tables: {}, extracts: {} },
         { connection: () => ({ ...AT.connection(), type: "motherduck" }) },
      );
      expect(facts.mock.calls.map(([, { dialect }]) => dialect)).toEqual([
         "motherduck",
         "motherduck",
      ]);
   });

   it("binds no table of SQL its author wrote on a managed connection, nor one built over it", async () => {
      const id = (name: string) =>
         Object.keys(stored.tables).find((of) => of.startsWith(`${name}@`))!;
      const storedTables = {
         ...stored,
         tables: {
            ...stored.tables,
            [id("ids")]: { ...stored.tables[id("ids")]!, authorSql: "its SQL" },
            [id("by_category")]: {
               ...stored.tables[id("by_category")]!,
               builtOver: [id("ids")],
            },
         },
      };
      const tables = entriesOf("by_category", "ids");
      const from = { ...MANIFEST, tables, extracts: {} };
      const open = await bind(from, { storedTables });
      expect(open.serves).toEqual(["by_category", "ids"]);
      const managed = await bind(from, {
         storedTables,
         connection: () => ({ ...AT.connection(), managed: true }),
      });
      expect(managed.serves).toEqual([]);
      expect(managed.counted).toEqual(["refused", "refused"]);
      expect(
         Object.values(managed.plan!.plan!.refusedSources!).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([
         ["ids", "managed_author_sql"],
         ["by_category", "upstream_table_unusable"],
      ]);
   });
});
