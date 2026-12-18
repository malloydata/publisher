// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Retired `storage=` declarations on a real server, over a Postgres origin
 * and a DuckLake destination in Postgres (docs/extracts.md, "Rewritten
 * `storage=` declarations"): each is planned as a generated extract into the
 * managed connection over its destination's catalog (`generatedFrom`), with
 * what it inferred from the origin's describe in its `storage-rewritten`
 * warning; its readers answer 409 EXTRACT_AWAITING_BUILD before its first
 * generation, and from that generation once a host builds and binds it,
 * never live; a chain of rewritten sources is built link by link, each from
 * its upstream's copy; a declaration the rewrite cannot convert fails the
 * load; and a publish dry run shows the rewrite.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { generatedTableName } from "../../../src/service/extracts/storage_rewrite";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

/** A query-shaped source, `#@ persist storage=`, and a source, `#(materialize) storage=`, over one table. */
const RETIRED = `#@ persist storage="lake" freshness.window="1h"
source: order_rows is pg.table('public.orders') -> { select: id, amount, code, total }

#(materialize) storage="lake" freshness.fallback="live"
source: orders is pg.table('public.amounts') -> { select: id, amount } extend {
  measure: n is count()
}

source: order_totals is order_rows extend { measure: n is count() }
`;

/**
 * A chain of storage= sources: a bare alias of a query, an extension of it,
 * and an extension of that.
 */
const CHAINED = `query: base is pg.table('public.amounts') -> { select: id, amount }

#(materialize) storage="lake"
source: step_one is base

#@ persist storage="lake"
source: step_two is step_one extend { dimension: twice is id * 2 }

#(materialize) storage="lake"
source: step_three is step_two extend { measure: n is count() }
`;

/**
 * Three rollups over storage=, as a package loads them:
 * a rollup over a persisted base with storage= (the base becomes an extract,
 * the rollup is refused over its reader), and two whose own storage= is
 * dropped (beside name=, and two destinations at one grain).
 */
const SPELLINGS = `#@ persist storage="lake"
source: base is pg.table('public.orders') -> { select: id, code, amount } extend {
  measure:
    #(rollup) grain=["code"] name="ns_a.by_code"
    revenue is amount.sum()
}

source: named is pg.table('public.orders') extend {
  measure:
    #(rollup) grain=["code"] name="ns_a.by_code" storage="lake"
    revenue is amount.sum()
}

source: split is pg.table('public.orders') extend {
  measure:
    #(rollup) grain=["code"] storage="lake"
    revenue is amount.sum()
    #(rollup) grain=["code"] storage="other"
    n is count()
}
`;

/** A storage= source a standalone run builds and binds, with no host manifest. */
const STANDALONE = `#(materialize) storage="lake"
source: kept is pg.table('public.standalone') -> { select: id, amount } extend {
  measure: n is count()
}

#(materialize) storage="lake"
source: kept_base is pg.table('public.standalone') -> { select: id, amount }

#(materialize) storage="lake"
source: kept_over is kept_base extend { measure: m is count() }
`;

/** A rollup over a rewritten source: refused alone, as a rollup. */
const ROLLED = `#(materialize) storage="lake"
source: rolled is pg.table('public.amounts') -> { select: id, amount } extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}
`;

/** A storage= destination with no managed connection over its catalog. */
const ORPHANED = `#(materialize) storage="elsewhere"
source: orders is pg.table('public.orders') -> { select: id }
`;

/** Keys its own route accepted, in a form #(extract) writes otherwise: translated, with a warning. */
const KEYS = `#@ persist storage="lake" refresh="incremental" watermark="id" merge_key="id" queryMetadata.team="growth"
source: keyed is pg.table('public.amounts') -> { select: id, amount }
`;

/**
 * camelCase queryMetadata on a storage= source, written inside `#@ persist { … }`
 * and on `#(materialize)`: read as query_metadata by the rewrite, with a
 * warning, never failing the load as an old key form.
 */
const CAMEL_METADATA = `#@ persist { storage="lake" queryMetadata.team="growth" }
source: in_block is pg.table('public.amounts') -> { select: id, amount }

#(materialize) storage="lake" queryMetadata.team="growth"
source: on_materialize is pg.table('public.amounts') -> { select: id, amount }
`;

/** A key with more than one reading on its extract: the load fails, naming the declaration as written. */
const KEYS_REFUSED = `#@ persist storage="lake" refresh="incremental" watermark="id" merge_key=["id","amount"]
source: keyed is pg.table('public.amounts') -> { select: id, amount }
`;

/** storage= declarations with fallbacks the grammar refuses, over a configured destination. */
const BAD_FALLBACK = `#@ persist storage="lake" freshness.fallback="fail"
source: retired_rows is pg.table('public.orders') -> { select: id }

#(materialize) storage="lake" freshness.fallback="bogus"
source: bogus_rows is pg.table('public.amounts') -> { select: id }
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: { entries?: Record<string, Record<string, unknown>> };
}

type Entry = Record<string, unknown> & {
   physicalTableName: string;
   generation: number;
   extract: { address: string };
};

describe.skipIf(!url)("retired storage= declarations, end to end", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `storage_rewrite_catalog_${token}`;
   const originDb = `storage_rewrite_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   const dirs: Record<string, string> = {};
   let server: SpawnedServer;
   let spawnOptions: Parameters<typeof spawnServer>[0];

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function until(
      predicate: () => Promise<boolean>,
      message: string,
   ): Promise<void> {
      if (!(await pollUntil(predicate, 60_000))) throw new Error(message);
   }

   async function run(pkg: string, body: unknown): Promise<Run> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      const created = (await res.json()) as Record<string, unknown>;
      expect([res.status, created.message ?? null]).toEqual([201, null]);
      let settled: Run | undefined;
      await until(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${String(created.id)}`)
         ).json()) as Run;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(settled.status);
      }, "the run did not settle");
      return settled!;
   }

   async function query(pkg: string, malloy: string) {
      const res = await fetch(`${api(pkg)}/models/${pkg}.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      });
      const body = (await res.json()) as Record<string, unknown>;
      return {
         status: res.status,
         body,
         rows:
            res.status === 200
               ? (JSON.parse(String(body.result)) as Record<string, unknown>[])
               : [],
      };
   }

   async function status() {
      return (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as {
         environments?: {
            name: string;
            packages?: { name: string; extracts?: Record<string, unknown>[] }[];
         }[];
         loadErrors?: { package?: string; message?: string; error?: string }[];
      };
   }

   const table = (pkg: string, name: string) =>
      generatedTableName(`${pkg}.malloy`, { name });

   beforeAll(async () => {
      const parsed = new URL(url!);
      pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${originDb}`);
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      // `code` compares case-insensitively, `total` has no fixed scale: the
      // rewrite infers compare="exact" on one and a cast on the other.
      await origin.runSQL(
         "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
      );
      await origin.runSQL(
         'CREATE TABLE public.orders (id bigint primary key, amount numeric(12,2), code text COLLATE "ci", total numeric)',
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 1.10, 'a', 1.5), (2, 2.20, 'B', 2.25)",
      );
      await origin.runSQL(
         "CREATE TABLE public.amounts AS SELECT id, amount FROM public.orders",
      );
      await origin.runSQL(
         "CREATE TABLE public.standalone AS SELECT id, amount FROM public.orders",
      );
      const data = tempDir("storage-rewrite-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`,
      );
      await w.run("CREATE SCHEMA lake.extracts");
      w.closeSync();
      instance.closeSync();
      for (const [name, text] of [
         ["retired", RETIRED],
         ["chained", CHAINED],
         ["orphaned", ORPHANED],
         ["bad_fallback", BAD_FALLBACK],
         ["keys", KEYS],
         ["keys_refused", KEYS_REFUSED],
         ["camel_metadata", CAMEL_METADATA],
         ["spellings", SPELLINGS],
         ["standalone", STANDALONE],
         ["rolled", ROLLED],
      ] as const) {
         const dir = tempDir(`storage-rewrite-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "0.0.1" }),
         );
         dirs[name] = dir.dir;
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      // Its own root, so a restart finds the versions and bindings it left.
      const root = tempDir("storage-rewrite-root-");
      cleanups.push(root.cleanup);
      spawnOptions = {
         serverRoot: root.dir,
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: Object.entries(dirs).map(([name, location]) => ({
                     name,
                     location,
                  })),
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: originDb },
                     },
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "lake",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               },
            ],
         },
      };
      server = await spawnServer(spawnOptions);
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   let address: string;
   let firstEntry: Entry;

   it('plans a #@ persist storage= source as a generated extract, inferring compare="exact" and a cast', async () => {
      const plan = (await (
         await fetch(`${api("retired")}/build-plan`)
      ).json()) as {
         sources: Record<string, Record<string, unknown>>;
      };
      const entry = plan.sources["order_rows@retired.malloy"];
      expect(entry).toMatchObject({
         name: "order_rows",
         connectionName: "pg",
         freshness: { window: "1h" },
         extract: {
            target: `credible.${table("retired", "order_rows")}`,
            modelPath: "retired.malloy",
            generatedFrom: {
               modelPath: "retired.malloy",
               annotation: "persist",
               sourceName: "order_rows",
            },
            exactCompare: ["code"],
         },
      });
      expect(String(entry.sql)).toContain("numeric(38,");
      address = String(entry.sourceEntityId);
      // The stored table of a storage= declaration is never planned.
      expect(Object.values(plan.sources).filter((s) => !s.extract)).toEqual([]);
      const pkg = (await (await fetch(api("retired"))).json()) as {
         warnings?: { code: string; message: string }[];
      };
      const warnings = (pkg.warnings ?? []).filter(
         (w) => w.code === "storage-rewritten",
      );
      expect(warnings.map((w) => w.message)).toEqual([
         expect.stringContaining(
            `retired.malloy:2: [storage-rewritten] order_rows: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("retired", "order_rows")}" freshness.window="1h"\`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release. compare="exact" is inferred on code`,
         ),
         `retired.malloy:5: [storage-rewritten] orders: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("retired", "orders")}"\`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release.`,
      ]);
      expect(warnings[0].message).toContain("total is cast to numeric(38,");
      expect(
         (pkg.warnings ?? [])
            .filter((w) => w.code === "storage-rewritten-key")
            .map((w) => w.message),
      ).toEqual([
         'retired.malloy:4: [storage-rewritten-key] orders: on #(materialize) storage="lake", freshness.fallback="live" is dropped: an extract is never answered live, so remove it.',
      ]);
   });

   it("answers 409 EXTRACT_AWAITING_BUILD before its first generation, never live", async () => {
      for (const malloy of [
         "run: order_rows -> { select: * }",
         "run: order_totals -> { aggregate: n }",
         "run: orders -> { aggregate: n }",
      ]) {
         const answer = await query("retired", malloy);
         // SOURCE_REFUSED since 0.25.0, with load-table-unbuilt; no detail
         // since 0.26.0.
         expect([malloy, answer.status, answer.body.reason]).toEqual([
            malloy,
            409,
            "SOURCE_REFUSED",
         ]);
         const body = answer.body as {
            finding?: { code?: string };
            detail?: unknown;
         };
         expect(body.finding?.code).toBe("load-table-unbuilt");
         expect(body).not.toHaveProperty("detail");
      }
   });

   it("reads its copy once a host builds and binds its first generation", async () => {
      const built = await run("retired", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g1",
                  physicalTableName: `${address}__g1`,
                  destination: "lake",
                  generation: 1,
                  extract: {},
               },
            ],
         },
      });
      expect([built.status, built.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const g1 = built.manifest!.entries![address] as Entry;
      firstEntry = g1;
      const file = path.join(dirs.retired, "manifest.json");
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: { [address]: g1 },
         }),
      );
      const bound = await fetch(api("retired"), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "retired", manifestLocation: file }),
      });
      expect(bound.status).toBe(200);
      // A change at the origin is not seen: the copy answers.
      await origin.runSQL("INSERT INTO public.orders VALUES (3, 3.30, 'c', 3)");
      const answer = await query(
         "retired",
         "run: order_totals -> { aggregate: n }",
      );
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      expect(answer.rows).toEqual([{ n: 2 }]);
   });

   it("builds and reads a rewritten #(materialize) storage= source", async () => {
      const plan = (await (
         await fetch(`${api("retired")}/build-plan`)
      ).json()) as {
         sources: Record<string, Record<string, unknown>>;
      };
      const entry = plan.sources["orders@retired.malloy"];
      expect(entry).toMatchObject({
         extract: {
            target: `credible.${table("retired", "orders")}`,
            generatedFrom: {
               annotation: "materialize",
               sourceName: "orders",
            },
         },
      });
      const ordersAddress = String(entry.sourceEntityId);
      const built = await run("retired", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: ordersAddress,
                  materializedTableId: "o1",
                  physicalTableName: `${ordersAddress}__g1`,
                  destination: "lake",
                  generation: 1,
                  extract: {},
               },
            ],
         },
      });
      expect([built.status, built.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const file = path.join(dirs.retired, "manifest.json");
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [address]: firstEntry,
               [ordersAddress]: built.manifest!.entries![ordersAddress],
            },
         }),
      );
      const bound = await fetch(api("retired"), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "retired", manifestLocation: file }),
      });
      expect(bound.status).toBe(200);
      await origin.runSQL("INSERT INTO public.amounts VALUES (3, 3.30)");
      const answer = await query("retired", "run: orders -> { aggregate: n }");
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      expect(answer.rows).toEqual([{ n: 2 }]);
   });

   it("builds a chain of rewritten sources link by link, each from its upstream's copy, and reads the last", async () => {
      const plan = (await (
         await fetch(`${api("chained")}/build-plan`)
      ).json()) as {
         sources: Record<string, Record<string, unknown>>;
         graphs: {
            connectionName: string;
            nodes: { sourceID: string; dependsOn?: string[] }[][];
         }[];
      };
      const addressOf = (name: string) =>
         String(plan.sources[`${name}@chained.malloy`].sourceEntityId);
      const target = (name: string) => `credible.${table("chained", name)}`;
      expect(
         ["step_one", "step_two", "step_three"].map(
            (name) => plan.sources[`${name}@chained.malloy`].connectionName,
         ),
      ).toEqual(["pg", "credible", "credible"]);
      const nodes = plan.graphs.flatMap((g) => g.nodes.flat());
      const dependsOn = (name: string) =>
         nodes.find((n) => n.sourceID === `${name}@chained.malloy`)?.dependsOn;
      expect(dependsOn("step_two")).toEqual(["step_one@chained.malloy"]);
      expect(dependsOn("step_three")).toEqual(["step_two@chained.malloy"]);
      // Upstream first; each downstream echoes the entry it reads.
      const entries: Record<string, Entry> = {};
      let upstream: Entry | undefined;
      for (const name of ["step_one", "step_two", "step_three"]) {
         const address = addressOf(name);
         const built = await run("chained", {
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: address,
                     materializedTableId: `${name}-1`,
                     physicalTableName: `${address}__g1`,
                     destination: "lake",
                     generation: 1,
                     extract: {
                        ...(upstream ? { upstreams: [upstream] } : {}),
                     },
                  },
               ],
            },
         });
         expect([name, built.status, built.error ?? null]).toEqual([
            name,
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entry = built.manifest!.entries![address] as Entry & {
            dataAsOf?: string;
            extract: { upstreams?: unknown[] };
         };
         if (upstream) {
            expect(entry.dataAsOf).toBe(
               (upstream as Entry & { dataAsOf?: string }).dataAsOf,
            );
         }
         entries[address] = entry;
         upstream = entry;
      }
      expect(
         ["step_two", "step_three"].map(
            (name) =>
               (entries[addressOf(name)].extract as { upstreams?: unknown[] })
                  .upstreams,
         ),
      ).toEqual([
         [{ kind: "extract", target: target("step_one"), generation: 1 }],
         [{ kind: "extract", target: target("step_two"), generation: 1 }],
      ]);
      const file = path.join(dirs.chained, "manifest.json");
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries,
         }),
      );
      const bound = await fetch(api("chained"), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "chained", manifestLocation: file }),
      });
      expect(bound.status).toBe(200);
      // public.amounts held three rows when the chain was built (two
      // seeded, one added above); a fourth at the origin is not seen.
      await origin.runSQL("INSERT INTO public.amounts VALUES (40, 4.40)");
      const answer = await query(
         "chained",
         "run: step_three -> { aggregate: n, total_twice is twice.sum() }",
      );
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      expect(answer.rows).toEqual([{ n: 3, total_twice: 12 }]);
   });

   it("fails the load of a package whose storage= destination has no managed connection over its catalog", async () => {
      const errors = (await status()).loadErrors ?? [];
      const failed = errors.find((e) => e.package === "orphaned");
      expect(JSON.stringify(failed)).toContain(
         "orphaned.malloy:2: [extract-destination-unconfigured] elsewhere has no managed DuckLake connection over its catalog: add one",
      );
   });

   it("fails the load of a storage= declaration whose freshness.fallback is fail or any other value outside live and refuse, before the rewrite", async () => {
      const errors = (await status()).loadErrors ?? [];
      const failed = JSON.stringify(
         errors.find((e) => e.package === "bad_fallback"),
      );
      expect(failed).toContain(
         'bad_fallback.malloy:2: [persist-invalid] #@ persist on retired_rows: `freshness.fallback=\\"fail\\"` is no longer supported',
      );
      expect(failed).toContain(
         "bad_fallback.malloy:5: [materialize-invalid] #(materialize) on bogus_rows: has a freshness.fallback= that is not one of live, refuse",
      );
   });

   it("loads a storage= declaration whose keys it translated, each named in a warning, its query_metadata planned onto its extract", async () => {
      expect(
         ((await status()).loadErrors ?? []).filter(
            (e) => e.package === "keys",
         ),
      ).toEqual([]);
      const plan = (await (
         await fetch(`${api("keys")}/build-plan`)
      ).json()) as {
         sources: Record<string, { extract?: { target: string } }>;
      };
      expect(plan.sources["keyed@keys.malloy"]?.extract?.target).toBe(
         `credible.${table("keys", "keyed")}`,
      );
      const pkg = (await (await fetch(api("keys"))).json()) as {
         warnings?: { code: string; message: string }[];
      };
      expect(
         (pkg.warnings ?? [])
            .filter((w) => w.code === "storage-rewritten-key")
            .map((w) => w.message),
      ).toEqual([
         'keys.malloy:1: [storage-rewritten-key] keyed: on #@ persist storage="lake", queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract\'s origin reads: write query_metadata.',
         'keys.malloy:1: [storage-rewritten-key] keyed: on #@ persist storage="lake", merge_key="id" is carried onto its extract as merge_key=["id"], the list form #(extract) takes: write it so.',
      ]);
      const rewritten = (pkg.warnings ?? []).find(
         (w) => w.code === "storage-rewritten",
      );
      expect(rewritten?.message).toContain(
         `write \`#(extract) into="credible.${table("keys", "keyed")}" refresh="incremental" watermark="id" merge_key=["id"] query_metadata.team="growth"\``,
      );
   });

   it("loads a storage= source's camelCase queryMetadata, in #@ persist { … } and on #(materialize), as query_metadata with a warning, never as an old key form", async () => {
      const failed = ((await status()).loadErrors ?? []).filter(
         (e) => e.package === "camel_metadata",
      );
      expect(failed).toEqual([]);
      const pkg = (await (await fetch(api("camel_metadata"))).json()) as {
         warnings?: { code: string; message: string }[];
      };
      const warnings = pkg.warnings ?? [];
      expect(
         warnings
            .filter((w) => w.code === "storage-rewritten-key")
            .map((w) => w.message),
      ).toEqual([
         'camel_metadata.malloy:1: [storage-rewritten-key] in_block: on #@ persist storage="lake", queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract\'s origin reads: write query_metadata.',
         'camel_metadata.malloy:4: [storage-rewritten-key] on_materialize: on #(materialize) storage="lake", queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract\'s origin reads: write query_metadata.',
      ]);
      expect(warnings.map((w) => w.code)).not.toContain(
         "annotation-old-key-form",
      );
      const rewritten = warnings
         .filter((w) => w.code === "storage-rewritten")
         .map((w) => w.message);
      expect(rewritten).toHaveLength(2);
      for (const message of rewritten) {
         expect(message).toContain('query_metadata.team="growth"`');
      }
   });

   it("fails the load of a storage= declaration whose key has more than one reading on its extract, naming the declaration as written", async () => {
      const failed = JSON.stringify(
         ((await status()).loadErrors ?? []).find(
            (e) => e.package === "keys_refused",
         ),
      );
      expect(failed).toContain(
         'keys_refused.malloy:1: [extract-merge-key-invalid] #@ persist storage=\\"lake\\" on keyed (keys_refused.malloy:1): merge_key= names one output column',
      );
      expect(failed).not.toContain("#(extract) on keyed");
   });

   it("refuses a rollup over a rewritten base alone, and builds the rollups whose storage= it drops in the warehouse", async () => {
      expect(
         ((await status()).loadErrors ?? []).filter(
            (e) => e.package === "spellings",
         ),
      ).toEqual([]);
      const plan = (await (
         await fetch(`${api("spellings")}/build-plan`)
      ).json()) as {
         sources?: Record<string, { name: string }>;
         refusedSources?: Record<
            string,
            { name: string; reason: string; message: string }
         >;
      };
      const into = `credible.${table("spellings", "base")}`;
      // base is its extract, never a table of its own: its rollup reads the
      // extract's reader, which an extract's refresh would not rebuild.
      const sources = Object.values(plan.sources ?? {}) as {
         name: string;
         origin?: string;
         connectionName: string;
         preaggregate?: { baseSourceName: string; measures: string[] };
         extract?: { target: string };
      }[];
      expect(
         sources
            .map((p) => [
               p.name.replace(/__[0-9a-f]{8}$/, ""),
               p.origin,
               p.connectionName,
               p.extract?.target ?? null,
               p.preaggregate?.measures ?? null,
            ])
            .sort(),
      ).toEqual([
         ["base", "persist", "pg", into, null],
         // Both of split's rollups, their storage= dropped: one table at the
         // grain, built in its warehouse.
         ["split__rollup__code", "rollup", "pg", null, ["n", "revenue"]],
      ]);
      const refused = Object.values(plan.refusedSources ?? {}).map((r) => [
         r.name.replace(/__[0-9a-f]{8}$/, ""),
         r.reason,
         r.message,
      ]);
      expect(refused.sort()).toEqual([
         [
            "base__rollup__code",
            "extract_reader_stored",
            `base stores a table over base, which reads the extract into ${into}: an extract's refresh would not rebuild it. Drop the rollup, or drop storage= from base`,
         ],
         // named's storage= is dropped and its name= kept: it is placed
         // in the warehouse's schema ns_a, which this one does not hold.
         [
            "named__rollup__code",
            "container_not_found",
            expect.stringContaining(
               'places its table in schema "ns_a", which connection "pg" does not hold',
            ),
         ],
      ]);
      const pkg = (await (await fetch(api("spellings"))).json()) as {
         warnings?: { code?: string; message: string }[];
      };
      const dropped = (subject: string, line: number, dest: string) =>
         `spellings.malloy:${line}: [storage-rewritten] a rollup on ${subject}: \`storage="${dest}"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This will fail the load in a future release.`;
      expect(
         (pkg.warnings ?? [])
            .filter(
               (w) =>
                  w.code === "storage-rewritten" ||
                  (w.code === "rollup-not-built" &&
                     w.message.includes("reads the extract into")),
            )
            .map((w) => [w.code, w.message.split(". It is served")[0]]),
      ).toEqual([
         [
            "storage-rewritten",
            expect.stringContaining(
               `spellings.malloy:2: [storage-rewritten] base: \`storage="lake"\` is retired: write \`#(extract) into="${into}"`,
            ),
         ],
         ["storage-rewritten", dropped("named", 10, "lake")],
         ["storage-rewritten", dropped("split", 16, "lake")],
         ["storage-rewritten", dropped("split", 18, "other")],
         [
            "rollup-not-built",
            `spellings.malloy:2: [rollup-not-built] base stores a table over base, which reads the extract into ${into}: an extract's refresh would not rebuild it. Drop the rollup, or drop storage= from base`,
         ],
      ]);
   });

   it("shows the rewrite on a publish dry run", async () => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}/packages?dryRun=true`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
               name: "retired_dry",
               location: dirs.retired,
            }),
         },
      );
      const body = (await res.json()) as {
         warnings?: { code: string; message: string }[];
      };
      expect(res.status).toBe(200);
      expect(
         (body.warnings ?? [])
            .filter((w) => w.code === "storage-rewritten")
            .map((w) => w.message.split(". It is served")[0]),
      ).toEqual([
         expect.stringContaining(
            `retired.malloy:2: [storage-rewritten] order_rows: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("retired", "order_rows")}"`,
         ),
         expect.stringContaining(
            `retired.malloy:5: [storage-rewritten] orders: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("retired", "orders")}"`,
         ),
      ]);
   });

   it("builds and serves a standalone run's generation, with no host manifest", async () => {
      const built = await run("standalone", {});
      expect([built.status, built.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const answer = await query("standalone", "run: kept -> { aggregate: n }");
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      expect(answer.rows).toEqual([{ n: 2 }]);
      const over = await query(
         "standalone",
         "run: kept_over -> { aggregate: m }",
      );
      expect([over.status, over.body.message ?? null]).toEqual([200, null]);
      expect(over.rows).toEqual([{ m: 2 }]);
   });

   it("lists a rollup over a rewritten source as a refused rollup", async () => {
      const plan = (await (
         await fetch(`${api("rolled")}/build-plan`)
      ).json()) as {
         refusedSources?: Record<
            string,
            { reason: string; origin?: string; name: string }
         >;
      };
      expect(
         Object.values(plan.refusedSources ?? {})
            .filter((r) => r.reason === "extract_reader_stored")
            .map((r) => r.origin),
      ).toEqual(["rollup"]);
   });

   it("keeps serving its bound generation across a restart when its origin cannot be described", async () => {
      // The built extract's origin table is gone: its query no longer
      // compiles or describes at its origin, which a bound generation
      // outlasts. (`orders` reads another table, which is still there.)
      await origin.runSQL("ALTER TABLE public.orders RENAME TO orders_gone");
      // A standalone run's generation, bound from this server's own run
      // store, outlasts its origin too.
      await origin.runSQL(
         "ALTER TABLE public.standalone RENAME TO standalone_gone",
      );
      await server.stop();
      server = await spawnServer(spawnOptions);
      await server.waitUntilServing(150_000);
      const errors = (await status()).loadErrors ?? [];
      expect(
         errors.filter((e) => /retired|standalone/.test(JSON.stringify(e))),
      ).toEqual([]);
      const standalone = await query(
         "standalone",
         "run: kept -> { aggregate: n }",
      );
      expect([standalone.status, standalone.body.message ?? null]).toEqual([
         200,
         null,
      ]);
      expect(standalone.rows).toEqual([{ n: 2 }]);
      // A source over a head (itself rewritten): its file no longer
      // compiles at the origin, which is the origin's state, so whether it
      // converts is undecided, and its bound generation serves.
      const over = await query(
         "standalone",
         "run: kept_over -> { aggregate: m }",
      );
      expect([over.status, over.body.message ?? null]).toEqual([200, null]);
      expect(over.rows).toEqual([{ m: 2 }]);
      const answer = await query(
         "retired",
         "run: order_totals -> { aggregate: n }",
      );
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      expect(answer.rows).toEqual([{ n: 2 }]);
      const pkg = (await (await fetch(api("retired"))).json()) as {
         warnings?: { code: string; message: string }[];
      };
      expect(
         (pkg.warnings ?? []).some(
            (w) =>
               w.code === "extract-origin-incompatible" &&
               w.message.includes("it keeps serving the generation it has"),
         ),
      ).toBe(true);
   });
});
