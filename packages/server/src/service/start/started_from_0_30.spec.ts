// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store of 0.30.0, started by this release: each stored table that 0.30.0 built is
 * found by the address that it was built under, so nothing is built again. The
 * warehouse is away, so the bind ends where it reads the columns of each.
 * Its addresses and its contract were made by the code of v0.30.0 (see
 * compile/saves/testdata/addresses_0_30).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { Version } from "../../storage/DatabaseInterface";
import recorded from "../compile/saves/testdata/addresses_0_30/recorded.json";
import { NO_CHECKS, modelsIn } from "../../test_helpers/held_checks";
import { RecordedBigQuery } from "../../test_helpers/recorded_bigquery";
import type { BindFrom } from "../materialization";
import { HeldVersions } from "./held_versions";
import { VersionMaker } from "../compile/saves/version_maker";
import { NO_PEERS } from "../connections/connection_digest_peers";
import { recordConnectionType } from "../connections/connection_type";
import type { StartingEnvironment } from "../environment/environment";
import { decodeContract } from "../inputs/contract";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { hashPackageTreeWithFiles } from "../versions/package_content_hash";
import { bindAtStart } from "./bind_at_start";
import { type HeldChecks, liveChecks } from "./live_checks";
import { startVersions } from "./start_versions";

const FILES = path.join(__dirname, "../compile/saves/testdata/addresses_0_30");
const BUILT = Object.values(recorded.addresses).sort();

const BIGQUERY = {
   name: "bq",
   type: "bigquery",
   bigqueryConnection: { defaultProjectId: "p" },
};

/** It opens, and names its dialect. It holds no table, and answers no query. */
class BigQuery extends DuckDBConnection {
   constructor() {
      super("bq", ":memory:");
   }
   get dialectName(): string {
      return "standardsql";
   }
   override async runSQL(): Promise<never> {
      throw new Error("The warehouse is away.");
   }
}

let root: string;
let folder: string;
let pool: PackageLoadPool;
let bigquery: Connection;
beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "from-0-30-"));
   folder = path.join(root, "pkg");
   fs.mkdirSync(folder);
   for (const file of ["model.malloy", "data.csv"]) {
      fs.copyFileSync(path.join(FILES, file), path.join(folder, file));
   }
   fs.writeFileSync(
      path.join(folder, "publisher.json"),
      '{"name":"pkg","version":"1.0.0"}',
   );
   pool = new PackageLoadPool(1);
   bigquery = recordConnectionType(new BigQuery(), "bigquery", {
      config: BIGQUERY,
   });
});
afterAll(async () => {
   await pool.shutdown();
   await bigquery.close();
   fs.rmSync(root, { recursive: true, force: true });
});

let directory: string;
let row: { contract: string; inputsHash?: string };
/** What the last check of 0.30.0 kept. */
let checkState: string | undefined;
let made = 0;
beforeEach(() => {
   directory = fs.mkdtempSync(path.join(root, "saves-"));
   made = 0;
   checkState = undefined;
});

const environment = async (): Promise<StartingEnvironment> => {
   const { files } = await hashPackageTreeWithFiles(folder);
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({ lookupConnection: async () => bigquery }));
   const tables = Object.fromEntries(
      Object.entries(recorded.addresses).map(([name, address]) => [
         address,
         {
            tableName: `d.${name}`,
            contract: { v: 1, columns: [{ name: "id", nativeType: "INT64" }] },
         },
      ]),
   );
   return {
      environmentName: "env",
      versions: async () => [
         {
            environmentId: "env-1",
            packageName: "pkg",
            versionId: "1.0.0",
            contentHash: "content",
            manifestPath: null,
         } as Version,
      ],
      unversioned: () => [],
      contractOf: async () => ({
         state: "held",
         contract: decodeContract(JSON.parse(row.contract)),
         skipped: [],
      }),
      loginOf: () => undefined,
      connectionSettings: () => ({}),
      contracts: {
         getWholeVersionContract: async () =>
            row.inputsHash === undefined
               ? null
               : {
                    file: `{"schema":${row.contract}}`,
                    inputsHash: row.inputsHash,
                    named: false,
                 },
         getVersionInputChecks: async () =>
            checkState && { contentHash: "content", checkState },
         getVersionContract: async () => ({
            contentHash: "content",
            contract: row.contract,
            contractLocation: null,
         }),
         keepWholeVersionContract: async (
            _environmentId: string,
            _packageName: string,
            _versionId: string,
            _contentHash: string,
            { text, inputsHash }: { text: string; inputsHash: string },
         ) => {
            row = { contract: text, inputsHash };
            return true;
         },
      } as never,
      folderOf: async () => folder,
      fileHashesOf: () => files,
      isHostOwned: () => false,
      folderPath: () => folder,
      manifestTables: async () => undefined,
      runTables: async () => ({ from: "runs", tables, extracts: {} }),
      keepBound: async () => true,
      isBoundTo: () => {},
      digestShared: async () => NO_PEERS,
      connections: () => [{ name: "bq", type: "bigquery" }],
      malloyConfig: () => config,
      configOf: () => undefined,
      serve: async () => {},
      extracts: () => ({}) as never,
   };
};

const start = async (hold: HeldChecks["hold"] = NO_CHECKS.hold) => {
   const maker = new VersionMaker(pool);
   const { started } = await startVersions({
      hold,
      environments: [await environment()],
      inStore: undefined,
      directory,
      maker: {
         make: (version) => (made++, maker.make(version)),
         write: maker.write.bind(maker),
      },
      workers: 1,
      bind: bindAtStart,
      progress: () => {},
   });
   const [version] = started;
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   const { bound } = version.record.current.binding;
   return {
      missing: version.missing.map(({ asked }) => asked).sort(),
      // The addresses of what it plans, and those that it asked the warehouse for.
      planned: Object.values(bound!.plan?.plan?.sources ?? {})
         .map(({ sourceEntityId }) => sourceEntityId)
         .sort(),
      read: bound!.outcome.unread.map((table) => table.sourceEntityId).sort(),
   };
};

it("finds each of its tables by the types that its contract holds", async () => {
   row = { contract: JSON.stringify(recorded.contract) };
   expect(await start()).toEqual({ missing: [], planned: BUILT, read: BUILT });
   expect(await start()).toEqual({ missing: [], planned: BUILT, read: BUILT });
   expect(made).toBe(1);
}, 60_000);

it("goes on refusing what 0.30.0 refused while the warehouse cannot be read", async () => {
   row = { contract: JSON.stringify(recorded.contract) };
   const at = "2026-12-25T00:00:00.000Z";
   checkState = JSON.stringify({
      format: 1,
      checkedAt: at,
      findings: [],
      extracts: {},
      verdicts: recorded.contract.inputs.map(({ connectionName, handle }) => {
         const isRefused = handle === "p.d.orders";
         return {
            connectionName,
            handle,
            verdict: isRefused ? "refused" : "bound",
            reason: isRefused ? "refused" : "runtime-default",
            findings: isRefused
               ? [{ code: "load-type-field-mismatch", cause: "origin" }]
               : [],
            at,
         };
      }),
   });
   const away = async (): Promise<never> => {
      throw new Error("The warehouse is away.");
   };
   const { checks, held } = await liveChecks(
      {
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      },
      () => [
         {
            catalogId: () => "env-1",
            checkedConnections: () => ({
               names: () => ["bq", "duckdb"],
               settings: (name) => ({
                  config: name === "bq" ? BIGQUERY : { name, type: "duckdb" },
                  editedAt: new Date(0),
               }),
               open: away,
            }),
         } as ReturnType<Parameters<typeof liveChecks>[1]> extends Iterable<
            infer Each
         >
            ? Each
            : never,
      ],
   );
   expect(await start(held.hold)).toMatchObject({ planned: BUILT });
   const version = {
      environmentId: "env-1",
      packageName: "pkg",
      versionId: "1.0.0",
   };
   const broken = () =>
      checks
         .standing(version)!
         .filter(({ state }) => state === "broken")
         .map(({ handle }) => handle);
   expect(broken()).toEqual(["p.d.orders"]);
   await checks.check(version, away);
   expect(broken()).toEqual(["p.d.orders"]);
   checks.release(version);
}, 60_000);

it("finds the same tables once the types that its contract lacks are read", async () => {
   const { upstreamSchemas, ...contract } = recorded.contract as Record<
      string,
      unknown
   >;
   row = { contract: JSON.stringify(contract) };
   const lacking = await start();
   expect(lacking.missing).toEqual(
      recorded.asked.map((key) => JSON.parse(key)[1]).sort(),
   );
   // What reads one of them has no address, so no other table is taken for its own.
   // The types of what lone_joined reads, 0.30.0 did not ask for.
   expect(lacking.planned).toEqual([recorded.addresses.lone_joined]);
   expect(lacking.read).toEqual(lacking.planned);
   expect(await start()).toEqual(lacking);
   expect(row.inputsHash).toBeUndefined();

   // As a capture keeps them.
   row = { contract: JSON.stringify({ ...contract, upstreamSchemas }) };
   expect(await start()).toEqual({ missing: [], planned: BUILT, read: BUILT });
   made = 0;
   expect(await start()).toEqual({ missing: [], planned: BUILT, read: BUILT });
   expect(made).toBe(0);
}, 60_000);

it("finds them on a server that has nothing of the version, by the manifest that its host names", async () => {
   // Its describes, which the types of a wildcard and of an SQL text come from.
   let describes = true;
   const dryRunSQLQuery = async (sql: string) => {
      if (!describes) throw new Error("connect ETIMEDOUT");
      return {
         metadata: {
            statistics: {
               query: {
                  statementType: "SELECT",
                  schema: {
                     fields: sql.includes("events_")
                        ? [
                             { name: "id", type: "INT64" },
                             { name: "amount", type: "NUMERIC" },
                          ]
                        : [
                             { name: "id", type: "INT64" },
                             { name: "label", type: "STRING" },
                          ],
                  },
               },
            },
         },
      };
   };
   const answers = recordConnectionType(
      Object.assign(new RecordedBigQuery(folder), { dryRunSQLQuery }),
      "bigquery",
      { config: BIGQUERY },
   );
   const base = await environment();
   const { tables } = (await base.runTables({} as never, {
      versionScoped: false,
   })) as Extract<BindFrom, { from: "runs" }>;
   const config = new MalloyConfig({ connections: {} });
   let isAway = false;
   config.wrapConnections(() => ({
      lookupConnection: async () => {
         if (isAway) throw new Error("It is away.");
         return answers;
      },
   }));
   let manifest: BindFrom | "away" = "away";
   let onManifest = () => {};
   let kept: { text: string; inputsHash: string } | undefined;
   let requests: string | undefined;
   const empty: StartingEnvironment = {
      ...base,
      contractOf: async () => ({ state: "none" }),
      // What the last placement kept, until the version is removed.
      contracts: {
         getWholeVersionContract: async () =>
            kept && {
               file: `{"schema":${kept.text}}`,
               inputsHash: kept.inputsHash,
               named: false,
            },
         getCaptureRequests: async () => requests ?? null,
         putCaptureRequests: async (...of: string[]) => {
            requests = of[4];
            return true;
         },
         keepWholeVersionContract: async (
            ...of: [string, string, string, string, NonNullable<typeof kept>]
         ) => {
            kept = of[4];
            return { inputsHash: kept.inputsHash, named: false };
         },
      } as never,
      versions: async () =>
         (await base.versions()).map((row) => ({
            ...row,
            manifestPath: "/m.json",
         })),
      malloyConfig: () => config,
      extracts: () => ({ destinations: () => [] }) as never,
      manifestTables: async () => {
         onManifest();
         return manifest;
      },
   };
   const held = new HeldVersions({
      models: modelsIn(directory),
      directory,
      maker: new VersionMaker(pool),
      pool,
      bind: bindAtStart,
      checks: () => NO_CHECKS,
      inStore: async () => undefined,
      environment: () => empty,
   });
   const [version] = await empty.versions();
   /** What it plans once it is placed with `now` as its manifest, or with none. */
   const placedWith = async (now: typeof manifest | null) => {
      manifest = now ?? "away";
      const placed = await held.prepare(
         "env",
         { ...version!, manifestPath: now === null ? null : "/m.json" },
         {
            publish: { folder, accepted: true },
            signal: new AbortController().signal,
         },
      );
      await placed.hold(version!);
      if (placed.version.state !== "loaded") throw new Error("not loaded");
      const { bound } = placed.version.record.current.binding;
      expect(placed.version.missing).toEqual([]);
      return {
         addresses: Object.values(bound!.plan?.plan?.sources ?? {})
            .map(({ sourceEntityId }) => sourceEntityId)
            .sort(),
         commit: Object.keys(placed.commit),
         requests: placed.commit,
         wholeContract: placed.commit.wholeContract,
      };
   };
   const naming = (named: typeof tables): BindFrom => ({
      from: "manifest",
      location: "/m.json",
      digest: null,
      tables: named,
      extracts: {},
   });
   const isWhole = ["wholeContract"];
   /** The next captures of what was placed with `commit`, the first with no describe. */
   const capturedLater = async ({
      captureRequests,
   }: {
      captureRequests?: string;
   }) => {
      requests = captureRequests;
      const name = {
         environmentName: "env",
         packageName: "pkg",
         versionId: "1.0.0",
      };
      for (describes of [false, true]) {
         await held.tryNow(name);
         expect(kept !== undefined).toBe(describes);
      }
      const now = held.get(name);
      if (now?.state !== "loaded") throw new Error("not loaded");
      [kept, requests] = [undefined, undefined];
      const { sources } = now.record.current.binding.bound!.plan!.plan!;
      return Object.values(sources ?? {})
         .map(({ sourceEntityId }) => sourceEntityId)
         .sort();
   };
   expect(await placedWith(naming(tables))).toMatchObject({
      addresses: BUILT,
      commit: isWhole,
   });

   // Until the manifest can be read, nothing tells, and no contract is kept.
   const unread = await placedWith("away");
   expect(unread.commit).toEqual(["captureRequests"]);
   // Then it tells, and what was read by the other rule is not taken.
   manifest = naming(tables);
   expect(await capturedLater(unread.requests)).toEqual(BUILT);
   // Nor while a connection is away: its tables are found by neither rule.
   onManifest = () => (isAway = true);
   const away = await placedWith(naming(tables));
   expect(away.commit).toEqual(["captureRequests"]);
   [isAway, onManifest] = [false, () => {}];
   expect(await capturedLater(away.requests)).toEqual(BUILT);

   // One that this release built holds other addresses, and keeps those.
   const { addresses: ours } = await placedWith(null);
   expect(ours).not.toEqual(BUILT);
   const [table] = Object.values(tables);
   expect(
      await placedWith(
         naming(Object.fromEntries(ours.map((address) => [address!, table!]))),
      ),
   ).toMatchObject({ addresses: ours, commit: isWhole });

   // Placed with no manifest, it goes by the rule of this release, and one that is
   // bound later finds only the tables that both rules name alike.
   kept = (await placedWith(null)).wholeContract;
   const row = { ...version!, manifestPath: "/m.json" };
   manifest = naming(tables);
   const signal = new AbortController().signal;
   const later = await held.prepare("env", row, { signal });
   await later.hold(row);
   const outcomeOf = ({ version: of }: typeof later) => {
      if (of.state !== "loaded") throw new Error("not loaded");
      const { unread, notFound } = of.record.current.binding.bound!.outcome;
      return {
         asked: unread.map((table) => table.sourceEntityId).sort(),
         notFound: notFound.map((id) => id.split("@")[0]).sort(),
      };
   };
   const lacking = outcomeOf(later);
   expect(lacking.asked.length).toBeLessThan(BUILT.length);
   expect(lacking.notFound).toContain("wildcard");
   // Removed, and placed again with its manifest, it finds each of them.
   held.release({
      environmentName: "env",
      packageName: "pkg",
      versionId: "1.0.0",
   });
   kept = undefined;
   const again = await held.prepare("env", row, {
      publish: { folder, accepted: true },
      signal,
   });
   await again.hold(row);
   expect(outcomeOf(again)).toEqual({ asked: BUILT, notFound: [] });
   await answers.close();
}, 60_000);
