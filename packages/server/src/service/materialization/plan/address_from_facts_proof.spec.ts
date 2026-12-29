// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every stored table's address in a package's build plan is the address its
 * recorded facts give after a round trip through JSON, and a table with no
 * address has no facts, for the same reason: over every package of the
 * repository that stores a table, the persist corpus, the example packages
 * with everything declared stored, and one model on each dialect that stores a table.
 *
 * The facts follow from the package's content and inputs alone: the
 * environment's name, the package's folder and its connections' hosts move
 * only the addresses.
 *
 * A dialect is DuckDB compiling as it, its catalog's types given, so no
 * warehouse is asked.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   FixedConnectionMap,
   MalloyConfig,
} from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { planCorpusModel } from "../../../test_helpers/corpus_plan";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import {
   DialectConnection,
   EVERY_KIND,
   nativeTypesOf,
   type StoredDialect,
   WAREHOUSES,
} from "../../../test_helpers/dialect_connection";
import {
   closeCorpus,
   type CorpusModel,
   fixtureModels,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../test_helpers/persist_corpus";
import {
   lacksItsData,
   malloyFilesOf,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import {
   storedAddressOfFacts,
   type StoredTableFacts,
} from "../../address/stored_facts";
import { TYPE_CONFIG_FIELD } from "../../address/connection_classes";
import { UnknownConnectionKeys } from "../../address/stored_identity";
import { recordConnectionType } from "../../connections/connection_type";
import { storedAddressPortOf } from "../../package/stored_address_port";
import { hashPackageTreeWithFiles } from "../../versions/package_content_hash";
import type { UnreadReason } from "../domain/types";
import { upstreamTableKey } from "../domain/upstream_schemas";
import { readUpstreamSchemas } from "../run/upstream_schema_read";
import type { FinishedBuildPlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";
import * as textAddresses from "./text_addresses";

type Addresses = Record<string, string | { untextable: string }>;
type Facts = Record<string, StoredTableFacts | { untextable: string }>;

/** Each plan's text-address inputs, as the plan handed them over. */
const calls = spyOn(textAddresses, "textAddressesOf");
const packages = tempBuildPlanPackages();
const opened: DuckDBConnection[] = [];
beforeEach(() => void calls.mockClear());
afterEach(async () => {
   for (const c of opened.splice(0)) await c.close().catch(() => {});
   await packages.cleanup();
});
afterAll(async () => {
   calls.mockRestore();
   await closeCorpus();
});

/** The facts of every table of the last plan made, as a save gives them back. */
function savedFacts(): { facts: Facts; fromFacts: Addresses } {
   const [plan, inputs] = calls.mock.lastCall!;
   const facts = JSON.parse(
      JSON.stringify(textAddresses.storedTableFactsOf(plan, inputs)),
   ) as Facts;
   const { environmentName, packageName } = inputs.port;
   const fromFacts = Object.fromEntries(
      Object.entries(facts).map(([id, f]) => {
         if ("untextable" in f) return [id, f];
         const connectionIdentity = inputs.identities[f.connectionName];
         if (connectionIdentity === undefined) {
            throw new Error(`${id}: ${f.connectionName} has no identity`);
         }
         const address = storedAddressOfFacts(f, {
            environmentName,
            packageName,
            connectionIdentity,
            dialect: plan.connectionTypes?.[f.connectionName] ?? "",
            tableFold: plan.tableFolds?.[id],
         });
         return [id, address];
      }),
   );
   return { facts, fromFacts };
}

/** Plan with `make`, and hold its addresses to its facts'. */
async function proven(make: () => Promise<FinishedBuildPlan>) {
   calls.mockClear();
   const plan = await make();
   if (calls.mock.calls.length === 0) {
      expect(Object.keys(plan.tables)).toEqual([]);
      return { plan, facts: {} as Facts, addresses: {} as Addresses };
   }
   const { facts, fromFacts } = savedFacts();
   expect(fromFacts).toEqual(plan.textAddresses as Addresses);
   return { plan, facts, addresses: fromFacts };
}

/** What a package is planned as, and where. */
interface Where {
   environmentName?: string;
   versionId?: string;
   /** The published version keeps no hashes of its files. */
   noManifest?: true;
   connection?: (dir: string) => DuckDBConnection;
   /** What each upstream table's reading is, in place of its types. */
   reading?: { unread: UnreadReason };
   /** The version was published before 0.31.0. */
   keepsUntyped?: true;
   nativeTypes?: { dialect: string; types: Record<string, string> };
}

/** A package of `models`, with every other file of `from`, planned. */
async function planPackage(
   models: Record<string, string>,
   where: Where = {},
   from?: string,
): Promise<FinishedBuildPlan> {
   const pkg = await packages.create(models);
   const dir = pkg.getPackagePath();
   if (from) fs.cpSync(from, dir, { recursive: true, force: false });
   const duckdb = recordConnectionType(
      new DuckDBConnection("duckdb", ":memory:", dir),
      "duckdb",
   );
   opened.push(duckdb);
   const byName = new Map<string, Connection>([["duckdb", duckdb]]);
   const other = where.connection?.(dir);
   if (other) {
      opened.push(other);
      byName.set(other.name, other);
   }
   const config = new MalloyConfig({ connections: {} });
   const map = new FixedConnectionMap(byName, "duckdb");
   config.wrapConnections(() => map);
   const connection = async (name: string) => byName.get(name)! as never;
   const { versionId, nativeTypes, reading } = where;
   return compilePackageBuildPlan(
      {
         ...pkg,
         getMalloyConfig: () => config,
         getMalloyConnection: connection,
         getVersionId: () => versionId,
         readUpstreamSchemas: async (tables) =>
            nativeTypes
               ? Object.fromEntries(
                    tables.map((t) => [
                       upstreamTableKey(t),
                       reading ?? {
                          columns: Object.entries(nativeTypes.types).map(
                             ([name, nativeType]) => ({ name, nativeType }),
                          ),
                          dialect: nativeTypes.dialect,
                       },
                    ]),
                 )
               : readUpstreamSchemas({ tables, connection, refresh: true }),
         storedAddressPort: async () =>
            storedAddressPortOf({
               packagePath: dir,
               environmentName: where.environmentName ?? "env",
               packageName: "pkg",
               versionId,
               keepsUntyped: where.keepsUntyped,
               ...(versionId && !where.noManifest
                  ? { files: (await hashPackageTreeWithFiles(dir)).files }
                  : {}),
               unknownKeys: new UnknownConnectionKeys(() => {}),
            }),
      },
      undefined,
      { keepIncrementalUnbuildable: true },
   );
}

const modelsIn = (dir: string, edit = (text: string) => text) =>
   Object.fromEntries(
      malloyFilesOf(dir).map((f) => [
         f,
         edit(fs.readFileSync(path.join(dir, f), "utf8")),
      ]),
   );

/** `text` with every source, query and view of it declared stored. */
const allStored = (text: string) =>
   text
      .replace(/^(source|query): /gm, "#(materialize)\n$1: ")
      .replace(/^( +)(view: )/gm, "$1#(materialize)\n$1$2");

describe("a package of the repository", () => {
   const storing = REPOSITORY_PACKAGES.filter(
      (dir) =>
         !lacksItsData(dir) &&
         Object.values(modelsIn(dir)).some((text) => materializes(text)),
   );
   it("stores a table in more than one", () => {
      expect(storing.length).toBeGreaterThan(5);
   });
   for (const dir of storing) {
      for (const versionId of [undefined, "1.0.0"]) {
         it(`${path.relative(REPOSITORY, dir)}${versionId ? ", published" : ""}`, async () => {
            const { facts } = await proven(() =>
               planPackage(modelsIn(dir), { versionId }, dir),
            );
            // Its one stored source carries an invalid annotation.
            const stores = !dir.endsWith("persist-advisory-test");
            expect(Object.keys(facts).length > 0).toBe(stores);
         }, 180_000);
      }
   }
   const EXAMPLES = [
      ["storefront", 10],
      ["governed-analytics", 1],
      ["clinical-records", 5],
      ["html-data-app", 1],
   ] as const;
   for (const [example, atLeast] of EXAMPLES) {
      for (const where of [
         {},
         { versionId: "1.0.0" },
         { versionId: "1.0.0", noManifest: true as const },
      ]) {
         it(`examples/${example} with all it can store, ${JSON.stringify(where)}`, async () => {
            const dir = path.join(REPOSITORY, "examples", example);
            const { facts, addresses } = await proven(() =>
               planPackage(modelsIn(dir, allStored), where, dir),
            );
            expect(Object.keys(facts).length).toBeGreaterThanOrEqual(atLeast);
            const elsewhere = await proven(() =>
               planPackage(
                  modelsIn(dir, allStored),
                  { ...where, environmentName: "other" },
                  dir,
               ),
            );
            expect(JSON.stringify(elsewhere.facts)).toBe(JSON.stringify(facts));
            for (const [id, address] of Object.entries(addresses)) {
               if (typeof address !== "string") continue;
               expect(elsewhere.addresses[id]).not.toBe(address);
            }
         }, 180_000);
      }
   }
});

it("the persist corpus: each table's address is its facts'", async () => {
   const hammer = await hammerModels(materializes);
   const corpus: CorpusModel[] = [...fixtureModels(), ...hammer.models];
   const uncompiled = [...hammer.skipped];
   const root = fs.mkdtempSync(path.join(packagesRoot(), "facts-corpus-"));
   const seen = new Map<FinishedBuildPlan, true>();
   let tables = 0;
   let none = 0;
   try {
      for await (const model of releasingEach(corpus)) {
         calls.mockClear();
         let plan: FinishedBuildPlan;
         try {
            plan = await planCorpusModel(model, root);
         } catch (error) {
            uncompiled.push(`${model.label}: ${(error as Error).message}`);
            continue;
         }
         if (seen.has(plan) || calls.mock.calls.length === 0) continue;
         seen.set(plan, true);
         const { fromFacts } = savedFacts();
         expect({ model: model.label, ...fromFacts }).toEqual({
            model: model.label,
            ...(plan.textAddresses as Addresses),
         });
         for (const a of Object.values(fromFacts)) {
            tables++;
            if (typeof a !== "string") none++;
         }
      }
   } finally {
      fs.rmSync(root, { recursive: true, force: true });
   }
   console.log(
      `address facts: ${tables} tables, ${none} with no address, in ${seen.size} plans; ${uncompiled.length} models not planned\n${uncompiled.map((u) => u.slice(0, 200).replace(/\n/g, " ")).join("\n")}`,
   );
   expect(tables).toBeGreaterThan(100);
}, 180_000);

function packagesRoot(): string {
   return fs.realpathSync(os.tmpdir());
}

function onDialect(dialect: StoredDialect, place: string): Where {
   const { type, at } = WAREHOUSES[dialect];
   return {
      connection: (dir) =>
         recordConnectionType(new DialectConnection(dialect, dir), type, {
            config: {
               name: "wh",
               type,
               [TYPE_CONFIG_FIELD[type]]: at ? { [at]: place } : {},
            },
         }),
      nativeTypes: { dialect, types: nativeTypesOf(dialect) },
   };
}

describe("a model of every kind of stored table", () => {
   for (const dialect of Object.keys(WAREHOUSES) as StoredDialect[]) {
      it(`on ${dialect}`, async () => {
         const one = await proven(() =>
            planPackage({ "m.malloy": EVERY_KIND }, onDialect(dialect, "one")),
         );
         expect(
            [
               ...new Set(Object.values(one.plan.tables).map((t) => t.kind)),
            ].sort(),
         ).toEqual(["materialize", "pair", "rollup", "view"]);
         const two = await proven(() =>
            planPackage(
               { "m.malloy": EVERY_KIND },
               { ...onDialect(dialect, "two"), environmentName: "other" },
            ),
         );
         expect(JSON.stringify(two.facts)).toBe(JSON.stringify(one.facts));
         const sameEnvironment = await proven(() =>
            planPackage({ "m.malloy": EVERY_KIND }, onDialect(dialect, "two")),
         );
         for (const [id, address] of Object.entries(one.addresses)) {
            if (typeof address !== "string") continue;
            expect(two.addresses[id]).not.toBe(address);
            // A DuckDB in memory has no host to move to.
            if (dialect === "duckdb") {
               expect(sameEnvironment.addresses[id]).toBe(address);
            } else expect(sameEnvironment.addresses[id]).not.toBe(address);
         }
      }, 180_000);
   }
});

describe("a table with no address", () => {
   const MODEL = `#(materialize) name="s.a"
source: a is wh.table('s.orders') -> { group_by: category }
`;
   for (const [why, reading, old] of [
      [
         "its upstream's columns could not be read",
         { unread: "connection_failed" },
      ],
      ["its upstream is not in the catalog", { unread: "not_found" }],
      [
         "but one of a version published before 0.31.0 keeps its address",
         { unread: "not_found" },
         { keepsUntyped: true },
      ],
   ] as const) {
      it(why, async () => {
         const { facts, addresses } = await proven(() =>
            planPackage(
               { "m.malloy": MODEL },
               { ...onDialect("postgres", "one"), reading, ...old },
            ),
         );
         const [address] = Object.values(addresses);
         const [fact] = Object.values(facts);
         if (old) expect(address).toMatch(/^[0-9a-f]{64}$/);
         else {
            expect(fact).toEqual(address as never);
            expect(fact).toHaveProperty("untextable");
         }
      });
   }
});
