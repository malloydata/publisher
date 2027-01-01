// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A table's address from its recorded facts (service/address/stored_facts.ts)
 * is the address its plan gives it, for each kind of table, on DuckDB,
 * BigQuery and Postgres, and over the example packages. The addresses are
 * pinned: a hash that changes here is a table rebuilt by every deployment.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as path from "path";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { storedTextKey } from "../../address/stored_address";
import { storedAddressOfFacts } from "../../address/stored_facts";
import {
   storedIdentity,
   UnknownConnectionKeys,
} from "../../address/stored_identity";
import { recordConnectionType } from "../../connections/connection_type";
import { storedAddressPortOf } from "../../package/stored_address_port";
import { hashPackageTreeWithFiles } from "../../versions/package_content_hash";
import type { StoredTextData } from "../domain/plan_input";
import type { TablePlan } from "../domain/table_plans";
import { readUpstreamSchemas } from "../run/upstream_schema_read";
import { compilePackageBuildPlan } from "./build_plan_compile";
import { fixedAddressInputs } from "../../../test_helpers/corpus_plan";
import {
   type AddressReads,
   storedTableFactsOf,
   textAddressesOf,
} from "./text_addresses";

const quiet = new UnknownConnectionKeys(() => {});
const reread = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

/** Each connection's configuration, and an upstream table's types on it. */
const CONNECTIONS = {
   duckdb: {
      config: { name: "duckdb", type: "duckdb" as const },
      types: ["DECIMAL(12,4)", "VARCHAR"],
   },
   bigquery: {
      config: {
         name: "bq",
         type: "bigquery" as const,
         bigqueryConnection: { defaultProjectId: "sales" },
      },
      types: ["NUMERIC(12, 4)", "STRING"],
   },
   postgres: {
      config: {
         name: "pg",
         type: "postgres" as const,
         postgresConnection: { host: "db", port: 5432, databaseName: "sales" },
      },
      types: ["numeric(12,4)", "character varying"],
   },
};

const id = (name: string) => `${name}@${testFileURL("pkg/m.malloy")}`;

const text = (kind: StoredTextData["kind"], body: string): StoredTextData => ({
   kind,
   body,
   ancestors: [["base", "base is t"]],
   aliases: ["b is base"],
   givens: ["K :: number is 1"],
   flags: ["experimental.givens"],
});

/** A plan of one table of each kind on `dialect`'s connection. */
function planOn(dialect: keyof typeof CONNECTIONS) {
   const { config, types } = CONNECTIONS[dialect];
   const connectionName = config.name;
   const table = (name: string, plan: object) => ({
      modelPath: "m.malloy",
      source: { sourceID: id(name), name, connectionName },
      ...plan,
   });
   const tables = {
      persist: table("persist", { kind: "persist" }),
      view: table("view", { kind: "persist" }),
      inherited_view: table("inherited_view", { kind: "persist" }),
      query: table("query", { kind: "persist", readsOriginals: true }),
      materialize: table("materialize", {
         kind: "materialize",
         materialize: { sourceName: "persist", inline: ["items"] },
      }),
      pair: table("pair", {
         kind: "pair",
         materialize: {
            sourceName: "persist",
            inline: ["items", "refunds"],
            pairBlocks: {
               blocks: [
                  { join: "items", hops: [{ join: "options" }] },
                  { join: "refunds" },
               ],
            },
         },
      }),
      rollup: table("rollup", {
         kind: "rollup",
         rollup: {
            baseSourceName: "persist",
            grainDimensions: ["month", "category"],
            measures: [{ name: "total" }, { name: "n" }],
         },
      }),
      folded: table("persist", { kind: "persist" }),
      sql: table("sql", { kind: "persist" }),
      files: table("files", { kind: "persist" }),
      unlisted: table("persist", { kind: "persist" }),
   };
   const read = (handle: string, columns: string[] | "all" = ["a", "b"]) => ({
      connectionName,
      kind: "table" as const,
      handle,
      columns,
   });
   const orders: AddressReads = { reads: [read("s.orders")], sqlOutputs: {} };
   const reads: Record<string, AddressReads> = Object.fromEntries(
      Object.keys(tables).map((name) => [name, orders]),
   );
   reads.query = { ...orders, input: "base" };
   reads.sql = {
      reads: [
         { connectionName, kind: "sql", handle: "sql:q", columns: "all" },
         read("s.orders", "all"),
      ],
      sqlOutputs: {
         "sql:q": {
            columns: [{ name: "x", nativeType: types[0]! }],
            dialect,
            selectStr: "SELECT 1 AS x",
         },
      },
   };
   reads.files = { reads: [read("data/*.csv", "all")], sqlOutputs: {} };
   reads.unlisted = { reads: [read("s.gone")], sqlOutputs: {} };
   const plan = {
      tables: tables as unknown as Record<string, TablePlan>,
      persistedViews: {
         view: { sourceName: "persist", viewName: "by_month" },
         inherited_view: { sourceName: "persist", viewName: "by_day" },
      },
      persistedQueries: { query: { queryName: "query" } },
      tableFolds: { folded: "sales.orders_two" },
      connectionTypes: { [connectionName]: dialect },
      addressReads: reads,
      upstreamSchemas: {
         [JSON.stringify([connectionName, "s.orders"])]: {
            columns: [
               { name: "b", nativeType: types[1]! },
               { name: "a", nativeType: types[0]! },
               { name: "unread_column", nativeType: types[0]! },
            ],
            dialect,
         },
         [JSON.stringify([connectionName, "s.gone"])]: {
            unread: "not_found" as const,
         },
      },
   };
   const inputs = {
      port: {
         environmentName: "env",
         packageName: "pkg",
         packageConnection: "duckdb",
         texts: new Map([
            [storedTextKey("m.malloy", "persist"), text("source", "p is base")],
            [storedTextKey("m.malloy", "sql"), text("source", "s is sql")],
            [storedTextKey("m.malloy", "files"), text("source", "f is files")],
            [storedTextKey("m.malloy", "query"), text("query", "q is base")],
            [
               storedTextKey("m.malloy", "persist.by_month"),
               text("view", "by_month is { }"),
            ],
            [
               storedTextKey("m.malloy", "base.by_day"),
               text("view", "by_day is { }"),
            ],
         ]),
         manifestFiles: [{ path: "data/a.csv", size: 5, sha256: "aa" }],
      },
      identities: {
         [connectionName]: storedIdentity(config, {
            driverDigest: () => "digest",
            unknownKeys: quiet,
         }),
      },
      packageFiles: new Map([
         [
            JSON.stringify([connectionName, "data/*.csv"]),
            [
               { path: "data/b.csv", refused: true as const },
               { path: "data/a.csv", size: 5, sha256: "aa" },
            ],
         ],
      ]),
   };
   return { plan, inputs, connectionName };
}

/** Each table's address from `facts` as a save gives them back. */
function addressesOfFacts(
   plan: Parameters<typeof storedTableFactsOf>[0] & {
      tableFolds?: Readonly<Record<string, string>>;
      connectionTypes?: Readonly<Record<string, string>>;
   },
   inputs: Parameters<typeof textAddressesOf>[1],
) {
   const { environmentName, packageName } = inputs.port;
   return Object.fromEntries(
      Object.entries(reread(storedTableFactsOf(plan, inputs))).map(
         ([sourceID, facts]) => [
            sourceID,
            "untextable" in facts
               ? facts
               : storedAddressOfFacts(facts, {
                    environmentName,
                    packageName,
                    connectionIdentity:
                       inputs.identities[facts.connectionName]!,
                    dialect: plan.connectionTypes?.[facts.connectionName] ?? "",
                    tableFold: plan.tableFolds?.[sourceID],
                 }),
         ],
      ),
   );
}

describe("a stored table's address", () => {
   for (const dialect of ["duckdb", "bigquery", "postgres"] as const) {
      it(`is pinned for each kind of table on ${dialect}, planned or from its facts`, () => {
         const { plan, inputs } = planOn(dialect);
         // The catalog does not list a table: a version published before 0.31.0
         // keeps the address it has, and a later one has none.
         const port = { ...inputs.port, keepsUntyped: true as const };
         for (const [at, pinned] of [
            [{ ...inputs, port }, PINNED[dialect]],
            [
               inputs,
               {
                  ...PINNED[dialect],
                  unlisted: { untextable: expect.stringContaining('"s.gone"') },
               },
            ],
         ] as const) {
            expect(textAddressesOf(plan, at)).toEqual(pinned);
            expect(addressesOfFacts(plan, at)).toEqual(pinned);
         }
      });
   }

   it("is pinned for a version whose id stands for its files", () => {
      const { plan, inputs } = planOn("duckdb");
      const port = { ...inputs.port, foldVersionId: "1.0.0" };
      const { files, sql } = textAddressesOf(plan, { ...inputs, port });
      expect({ files, sql }).toEqual(PINNED.version);
      expect(addressesOfFacts(plan, { ...inputs, port })).toMatchObject(
         PINNED.version,
      );
   });
});

describe("a stored table's facts", () => {
   it("hold no connection's identity, configuration or digest", () => {
      const { plan, inputs } = planOn("postgres");
      const saved = JSON.stringify(storedTableFactsOf(plan, inputs));
      expect(saved).not.toContain("storedIdentity");
      expect(saved).not.toContain("5432");
   });

   it("hold the types of the columns read, and no others", () => {
      const { plan, inputs } = planOn("duckdb");
      const saved = JSON.stringify(storedTableFactsOf(plan, inputs).persist);
      expect(saved).toContain("DECIMAL(12,4)");
      expect(saved).not.toContain("unread_column");
   });

   it("give another address on another connection, environment or package", () => {
      const { plan, inputs } = planOn("duckdb");
      const facts = storedTableFactsOf(plan, inputs).persist!;
      if ("untextable" in facts) throw new Error(facts.untextable);
      const at = {
         environmentName: "env",
         packageName: "pkg",
         connectionIdentity: "one",
         dialect: "duckdb",
      };
      const addresses = [
         at,
         { ...at, connectionIdentity: "two" },
         { ...at, environmentName: "other" },
         { ...at, packageName: "other" },
         { ...at, tableFold: "t" },
      ].map((where) => storedAddressOfFacts(facts, where));
      expect(new Set(addresses).size).toBe(addresses.length);
   });

   it("are not recorded for a table with no address, which says why", () => {
      const { plan, inputs } = planOn("duckdb");
      const facts = storedTableFactsOf(
         { ...plan, addressReads: { ...plan.addressReads, sql: undefined! } },
         inputs,
      );
      expect(facts.sql).toEqual({
         untextable: "what its build reads was not read",
      });
   });
});

/**
 * The example packages, every source, view and query of them that can be
 * stored declared stored, so real models over real files are planned.
 */
describe("the example packages' addresses", () => {
   const EXAMPLES = path.resolve(import.meta.dir, "../../../../../../examples");
   const packages = tempBuildPlanPackages();
   const opened: DuckDBConnection[] = [];
   afterEach(async () => {
      for (const c of opened.splice(0)) await c.close().catch(() => {});
      await packages.cleanup();
   });

   /** `example`'s plan as a published version's, and what its addresses read. */
   const planExample = async (example: string, versionId?: string) => {
      const from = path.join(EXAMPLES, example);
      const models: Record<string, string> = {};
      for (const file of await fs.readdir(from)) {
         if (!file.endsWith(".malloy")) continue;
         models[file] = (await fs.readFile(path.join(from, file), "utf8"))
            .replace(/^(source|query): /gm, "#(materialize)\n$1: ")
            .replace(/^( +)(view: )/gm, "$1#(materialize)\n$1$2");
      }
      const pkg = await packages.create(models);
      const dir = pkg.getPackagePath();
      await fs.cp(from, dir, { recursive: true, force: false });
      const duckdb = recordConnectionType(
         new DuckDBConnection("duckdb", ":memory:", dir),
         "duckdb",
      );
      opened.push(duckdb);
      const config = new MalloyConfig({ connections: {} });
      const map = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      config.wrapConnections(() => map);
      const port = await storedAddressPortOf({
         packagePath: dir,
         environmentName: "examples",
         packageName: example,
         versionId,
         ...(versionId
            ? { files: (await hashPackageTreeWithFiles(dir)).files }
            : {}),
         unknownKeys: quiet,
      });
      const compiled = await compilePackageBuildPlan({
         ...pkg,
         getMalloyConfig: () => config,
         getMalloyConnection: async () => duckdb,
         readUpstreamSchemas: (tables) =>
            readUpstreamSchemas({
               tables,
               connection: async () => duckdb,
               refresh: true,
            }),
         getVersionId: () => versionId,
         storedAddressPort: async () => port,
      });
      const inputs = await fixedAddressInputs(compiled, port);
      const identity = port.connectionIdentity("duckdb", duckdb);
      return {
         compiled,
         inputs: { ...inputs, identities: { duckdb: identity } },
      };
   };

   for (const [example, atLeast] of [
      ["storefront", 10],
      ["governed-analytics", 1],
      ["clinical-records", 5],
      ["html-data-app", 1],
   ] as const) {
      for (const versionId of [undefined, "1.0.0"]) {
         it(`${example}${versionId ? ", published" : ""}: from facts, each is the plan's`, async () => {
            const { compiled, inputs } = await planExample(example, versionId);
            const planned = compiled.textAddresses ?? {};
            expect(Object.keys(planned).length).toBeGreaterThanOrEqual(atLeast);
            const tables = Object.keys(compiled.tables);
            const fromFacts = addressesOfFacts(compiled, inputs);
            // A table withdrawn after its address was computed (it reads a
            // refused one) keeps that address in the plan, and has no facts.
            expect(Object.keys(fromFacts)).toEqual(tables);
            expect(planned).toMatchObject(fromFacts);
            for (const sourceID of tables) {
               expect(planned[sourceID]).toMatch(/^[0-9a-f]{64}$/);
            }
         }, 180_000);
      }
   }
});

/** Recorded before addresses were computed from facts; never edited in place. */
const PINNED = {
   duckdb: {
      persist:
         "ceb2fb382e4cb4a90bfbdeaafab60429fcaf5a5fa6a6ac87ba85dbb9de59f3d8",
      view: "b9175434892936d21641d68358972abd6969f37ca2aca5b423d8dc09bb628c7e",
      inherited_view:
         "a59f2c67383f716fbf138d2da91703062f75f30e36dd0976571984e9016329f8",
      query: "b414185c8d9d02f596e9c2c9690c2e4e9952ce1b054e2b4ae3ca1adbde5d218c",
      materialize:
         "127103ceb86428efde768798b9d6422c63e54ba9fc5387348251b96eb055b106",
      pair: "73fd7f5eaeb96f5bc61e60da3277d361c6d05c3ef7aef5d3827bfd61e542a660",
      rollup:
         "590516ceb71a9e65e4fd15e6f3d558ef85ba78e047c7276d25f2bd525be41567",
      folded:
         "126891cedb354aeed63bc59513c4334cb6fb360f41a7379272bb028475c12452",
      sql: "6c60e4e09e13a91be3ce0a55de897f2b1cb21d6a0087cb3dcb52094b56043d08",
      files: "31e0539b68c4a64efcc55356ef57cd975a2c30d72f4a0a1ace1460bd71ded0b0",
      unlisted:
         "5981be7a2c4d5e81a34b188e68e07801336be6c02dfa796d57aa81cd4d263e8d",
   },
   bigquery: {
      persist:
         "70384d2a90c868bd1b1bc1f5a9b84d62d3d72ae648335448e3d7880c6fb8a7b8",
      view: "2d644208b660ad5c6f62ed3c6a8e2af4ba415bc0a984416f2e77a218c1a8f96b",
      inherited_view:
         "8102b3c8ed063a1c890c6178315053622b12dc4a67a9e97dd87951dc7921fab7",
      query: "2cc16b3f8503e049facdc042965022a1dd82d357285c0c91c0d0afd9694711d6",
      materialize:
         "9ab39698c963343af049ed9f74fddbe852574eb7b70d8148cb5238a0e8f3199c",
      pair: "97298dac838a5d0ad0a83b33461441a1279c2b3c7f963cf76040fb2162ebba90",
      rollup:
         "fb2a76c6a966798ac5eed2f43173327e830745d408ed2991dbc55061003dfa37",
      folded:
         "893687f7dd1ef849f85db397aad616ea9d70b8a06104c312eb58a3f1a6841f27",
      sql: "d723be9dc8e4515be1cc37509aa9262e6bcc0f43a394a9adc9631c67dc741eb7",
      files: "a8b34f6970f856979e36e4d2f2608bd01089d40d2d68ae07dc45616edb7e8590",
      unlisted:
         "137fc40e78750dd887b616cff4def68aacf90ab531dd217824c37f7c86fe0134",
   },
   postgres: {
      persist:
         "e3c777c9956607c3b8958aa9d628bfa274657f9a4c04900831fb1f5724e65d53",
      view: "10079e50e33ad6b9a43a61423e8c2b27f69c38cfb883be4aa81e92f50aec6cad",
      inherited_view:
         "4132a212cc029dad78a34a2bf1a0ee13cc7a540ff170e85de4c5abdfe8fdbba2",
      query: "34bb9b3d78a4a19aafa573314cae9abbc16a088b10853235813c70ac8349d427",
      materialize:
         "1d5b4df13e34c119a4c970016582ff3ec3908ea8f4097eafe882733b5102e4d5",
      pair: "9776bdcacb6f1898e31972f98d89e08e9a59ec7dfcd9541bc581d6b581d30360",
      rollup:
         "06ba9533676fa8066e46aa29cc32f8ad5b21d26c80a3772b3d29f75114637322",
      folded:
         "4d89b7dde4d09e510d75843bbeab3ea78094f996ec2e43237ed70b63c4b4c6c7",
      sql: "4ee80f4ffe4e5060d9330fe69853dad025cc3ab8ca8752ebcd27ac01137ee745",
      files: "ba694e9704dce2850df6a93f993753005ee219e2c4ab5a2efa4532e50428f4b9",
      unlisted:
         "3996bb339592d1eab387f3a870fada3e8a80e1ff10a78ee60ef089b8de16c496",
   },
   version: {
      files: "9fac0ef33006abb96565e9db0c214e3c864927df5e737d7cd4917d9670bddcbf",
      sql: "8c32756bc4064e288b562733a226f669cc12681b5a641c25d858cf055dcde592",
   },
};
