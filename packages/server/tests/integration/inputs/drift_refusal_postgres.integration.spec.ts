// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Drift to refusal, end to end, on Postgres (docs/inputs.md, §5 and §6):
 *
 * - A published version whose Postgres table loses a column its model reads
 *   refuses, on its next check, the source that reads it and everything that
 *   depends on it (409 SOURCE_REFUSED), and serves the rest. When the column
 *   comes back, the next check heals it with no republish.
 * - A table dropped, or one whose grant is revoked, refuses its readers: on
 *   Postgres both read as db-postgres's "Unable to read schema.", which the
 *   check takes as the table gone, never as a read that said nothing.
 * - F-58, full isolation: an extract whose origin table is dropped refuses
 *   only its own readers. The file that declares it still compiles from the
 *   version's contract, even where a definition names one of the extract's
 *   columns, so the file's other sources serve.
 * - A column only an extract's filter reads changes type: the next build
 *   stops and the stored copy goes on answering, until a version that casts
 *   the column is published and built (#3241).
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
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

const DRIFT = `source: orders is pg.table('public.orders') extend {
   measure: revenue is amount.sum()
}
source: customers is pg.table('public.customers')
source: customer_orders is customers extend {
   join_many: orders on orders.cid = id
}
`;

// The reader names the extract's column `amount` in a definition: with no
// contract to compile it from, the whole file fails once the origin is gone.
const ISOLATED = `#(extract) into="credible.iso_src"
query: iso_src is pg.table('public.src') -> { select: id, amount }

source: reader is credible.table('iso_src') extend {
   dimension: twice is amount * 2
}
source: other is pg.table('public.customers')
`;

// Read through a role that is not a superuser, so a revoked grant holds.
const REFUSAL = `source: gone is pgr.table('public.gone')
source: secret is pgr.table('public.secret')
source: kept is pgr.table('public.customers')
`;

// No source of the package reads the origin, and no output holds a level.
const leveled = (level: (column: string) => string) =>
   `#(extract) into="credible.above"
source: above is pg.table('public.levels') -> {
   where: ${level("qty")} > ${level("min_qty")}
   select: id
}
// Over text it does not compile, so nothing but the contract can plan it.
#(extract) into="credible.summed"
source: summed is pg.table('public.levels') -> {
   where: id != 2
   select: total is ${level("qty")} + ${level("min_qty")}
}
`;

describe.skipIf(!url)("drift to refusal, on Postgres", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const reader = `inputs_reader_${token}`;
   const catalogDb = `inputs_catalog_${token}`;
   const originDb = `inputs_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   let server: SpawnedServer;
   let boot: () => Promise<void>;
   const cleanups: (() => void)[] = [];

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;
   const query = async (pkg: string, file: string, q: string) => {
      const res = await fetch(`${api(pkg)}/models/${file}/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: q, compactJson: true }),
      });
      return {
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   };
   const recheck = async (pkg: string) => {
      const res = await fetch(`${api(pkg)}/versions/1.0.0/checks`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ mode: "refused" }),
      });
      const body = (await res.json()) as {
         inputs?: { handle: string; verdict?: string; reason: string }[];
         message?: string;
      };
      expect([res.status, body.message ?? null]).toEqual([200, null]);
      return body.inputs ?? [];
   };

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      for (const db of [catalogDb, originDb]) {
         await admin.runSQL(`CREATE DATABASE ${db}`);
      }
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, cid bigint, amount numeric(12,2))",
      );
      await origin.runSQL("INSERT INTO public.orders VALUES (1, 7, 2.50)");
      await origin.runSQL(
         "CREATE TABLE public.customers (id bigint primary key, name text)",
      );
      await origin.runSQL("INSERT INTO public.customers VALUES (7, 'ann')");
      await origin.runSQL(
         "CREATE TABLE public.src (id bigint primary key, amount numeric(12,2))",
      );
      await origin.runSQL("INSERT INTO public.src VALUES (1, 1.10)");
      await origin.runSQL(
         "CREATE TABLE public.levels (id bigint, qty int, min_qty int)",
      );
      await origin.runSQL(
         "INSERT INTO public.levels VALUES (1, 10, 9), (2, 3, 10)",
      );
      for (const t of ["gone", "secret"]) {
         await origin.runSQL(`CREATE TABLE public.${t} (id bigint)`);
         await origin.runSQL(`INSERT INTO public.${t} VALUES (1)`);
      }
      await admin.runSQL(`CREATE ROLE ${reader} LOGIN PASSWORD 'pw'`);
      await origin.runSQL(`GRANT USAGE ON SCHEMA public TO ${reader}`);
      await origin.runSQL(
         `GRANT SELECT ON public.gone, public.secret, public.customers TO ${reader}`,
      );

      const data = tempDir("inputs-lake-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      // libpq quotes a keyword's value in single quotes, escaping `\` and
      // `'`; the whole string is then a SQL literal, as is the data path.
      const libpq = (v: string | number) =>
         `'${String(v).replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
      const literal = (v: string) => `'${v.replace(/'/g, "''")}'`;
      const lakeCatalog = `ducklake:postgres:host=${libpq(pg.host)} port=${libpq(pg.port)} dbname=${libpq(catalogDb)} user=${libpq(pg.userName)} password=${libpq(pg.password)}`;
      await w.run(
         `ATTACH ${literal(lakeCatalog)} AS lake (DATA_PATH ${literal(dataPath)})`,
      );
      await w.run("CREATE SCHEMA lake.extracts");
      w.closeSync();
      instance.closeSync();

      const packages: { name: string; location: string }[] = [];
      for (const [name, file, text] of [
         ["drift", "drift.malloy", DRIFT],
         ["isolated", "isolated.malloy", ISOLATED],
         ["refusal", "refusal.malloy", REFUSAL],
         ["leveled", "leveled.malloy", leveled((c) => c)],
      ]) {
         const dir = tempDir(`inputs-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, file), text);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "1.0.0" }),
         );
         packages.push({ name, location: dir.dir });
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      const root = tempDir("inputs-root-");
      cleanups.push(root.cleanup);
      boot = async () => {
         server = await spawnServer({
            serverRoot: root.dir,
            config,
         });
         await server.waitUntilServing(150_000);
      };
      const config = {
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages,
               connections: [
                  {
                     name: "pg",
                     type: "postgres",
                     postgresConnection: { ...pg, databaseName: originDb },
                  },
                  {
                     name: "pgr",
                     type: "postgres",
                     postgresConnection: {
                        ...pg,
                        userName: reader,
                        password: "pw",
                        databaseName: originDb,
                     },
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
      };
      await boot();
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin
         ?.runSQL(`DROP ROLE IF EXISTS ${reader}`)
         .catch(() => undefined);
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   it("refuses a dropped column's source and its dependents, serves the rest, and heals when it comes back", async () => {
      const count = "run: orders -> { aggregate: n is count() }";
      expect((await query("drift", "drift.malloy", count)).status).toBe(200);

      await origin.runSQL("ALTER TABLE public.orders DROP COLUMN amount");
      const after = await recheck("drift");
      expect(after.find((i) => i.handle.includes("orders"))?.verdict).toBe(
         "refused",
      );
      const refused = await query("drift", "drift.malloy", count);
      expect(refused.status).toBe(409);
      expect(refused.body).toMatchObject({
         reason: "SOURCE_REFUSED",
         finding: { code: "load-type-field-missing" },
      });
      expect(
         (
            await query(
               "drift",
               "drift.malloy",
               "run: customer_orders -> { group_by: name }",
            )
         ).status,
      ).toBe(409);
      expect(
         (
            await query(
               "drift",
               "drift.malloy",
               "run: customers -> { group_by: name }",
            )
         ).status,
      ).toBe(200);
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as {
         degraded?: { package: string; refused: { source: string }[] }[];
      };
      expect(
         status.degraded
            ?.find((d) => d.package === "drift")
            ?.refused.map((r) => r.source)
            .sort(),
      ).toEqual(["customer_orders", "orders"]);

      await origin.runSQL(
         "ALTER TABLE public.orders ADD COLUMN amount numeric(12,2)",
      );
      const healed = await recheck("drift");
      expect(healed.find((i) => i.handle.includes("orders"))).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
      expect((await query("drift", "drift.malloy", count)).status).toBe(200);
   });

   it("refuses a dropped table's readers, and a table whose grant is revoked, and serves the rest", async () => {
      for (const s of ["gone", "secret", "kept"]) {
         const answer = await query(
            "refusal",
            "refusal.malloy",
            `run: ${s} -> { aggregate: n is count() }`,
         );
         expect([s, answer.status]).toEqual([s, 200]);
      }
      await origin.runSQL("DROP TABLE public.gone");
      await origin.runSQL(`REVOKE SELECT ON public.secret FROM ${reader}`);
      const after = await recheck("refusal");
      for (const t of ["gone", "secret"]) {
         expect([t, after.find((i) => i.handle.includes(t))?.verdict]).toEqual([
            t,
            "refused",
         ]);
         const refused = await query(
            "refusal",
            "refusal.malloy",
            `run: ${t} -> { aggregate: n is count() }`,
         );
         expect([t, refused.status, refused.body.reason]).toEqual([
            t,
            409,
            "SOURCE_REFUSED",
         ]);
      }
      expect(
         (
            await query(
               "refusal",
               "refusal.malloy",
               "run: kept -> { aggregate: n is count() }",
            )
         ).status,
      ).toBe(200);

      await origin.runSQL(`GRANT SELECT ON public.secret TO ${reader}`);
      const healed = await recheck("refusal");
      expect(healed.find((i) => i.handle.includes("secret"))).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
      const again = await query(
         "refusal",
         "refusal.malloy",
         "run: secret -> { aggregate: n is count() }",
      );
      expect(again.status).toBe(200);
   });

   it("F-58: refuses only an undescribable extract's readers; the rest of its file serves", async () => {
      expect(
         (
            await query(
               "isolated",
               "isolated.malloy",
               "run: other -> { group_by: name }",
            )
         ).status,
      ).toBe(200);
      await origin.runSQL("DROP TABLE public.src");
      // A restart: the version loads from its stored contract, with no
      // schema this process read before the origin went.
      await server.stop();
      await boot();
      const other = await query(
         "isolated",
         "isolated.malloy",
         "run: other -> { group_by: name }",
      );
      expect([other.status, other.body.message ?? null]).toEqual([200, null]);
      const reader = await query(
         "isolated",
         "isolated.malloy",
         "run: reader -> { group_by: twice }",
      );
      expect(reader.status).toBe(409);
      expect(String(reader.body.reason)).toMatch(/^(EXTRACT|SOURCE)_REFUSED$/);
   });

   it("stops an extract's build once a column only its filter reads changes type, until a version that casts it is published", async () => {
      const build = async () => {
         const url = `${api("leveled")}/materializations`;
         const started = await fetch(url, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ forceRefresh: true }),
         });
         const { id } = (await started.json()) as { id?: string };
         expect([started.status, typeof id]).toEqual([201, "string"]);
         for (;;) {
            const run = (await (await fetch(`${url}/${id}`)).json()) as {
               status: string;
               error?: string | null;
            };
            if (/FILE_READY|FAILED|CANCELLED/.test(run.status)) return run;
            await Bun.sleep(200);
         }
      };
      const above = async () => {
         const answer = await query(
            "leveled",
            "leveled.malloy",
            "run: above -> { select: id }",
         );
         return [answer.status, answer.body.result ?? answer.body.message];
      };
      /** The age of the copy that answers: the `dataAsOf` of its generation. */
      const asOf = async () => {
         const answer = await query(
            "leveled",
            "leveled.malloy",
            "run: above -> { select: id }",
         );
         const path = answer.body.path as
            | { servedBy?: { extracts?: { dataAsOf?: string }[] } }
            | undefined;
         return path?.servedBy?.extracts?.[0]?.dataAsOf;
      };
      // A build binds shortly after its run ends.
      const answers = async (rows: string) => {
         const until = Date.now() + 30_000;
         let last = await above();
         while (last[1] !== rows && Date.now() < until) {
            await Bun.sleep(200);
            last = await above();
         }
         expect(last).toEqual([200, rows]);
      };
      const summed = async () => {
         const { status, body } = await query(
            "leveled",
            "leveled.malloy",
            "run: summed -> { select: total }",
         );
         return [status, body.result ?? body.message];
      };
      const right = JSON.stringify([{ id: 1 }]);
      const sum = JSON.stringify([{ total: 19 }]);
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      await answers(right);
      expect(await summed()).toEqual([200, sum]);
      const age = await asOf();
      expect(age).toBeString();

      // As text, 10 is not above 9, and 3 is above 10.
      await origin.runSQL(
         "ALTER TABLE public.levels ALTER qty TYPE text, ALTER min_qty TYPE text",
      );
      const stopped = await build();
      expect(stopped.status).toBe("FAILED");
      expect(stopped.error).toContain("above");
      expect(JSON.stringify(stopped)).toContain('"source_refused"');
      expect([await above(), await asOf()]).toEqual([[200, right], age]);

      // The copy, and its age, outlive a restart.
      await server.stop();
      await boot();
      await answers(right);
      expect(await asOf()).toBe(age);
      expect(await summed()).toEqual([200, sum]);

      // So do both over a build after it, though `summed` no longer compiles
      // over the table as it is.
      const again = await build();
      expect(again.status).toBe("FAILED");
      expect(again.error).toContain("summed");
      expect(again.error).toContain("above");
      expect([await above(), await asOf()]).toEqual([[200, right], age]);
      expect(await summed()).toEqual([200, sum]);

      const cast = tempDir("inputs-leveled-");
      cleanups.push(cast.cleanup);
      fs.writeFileSync(
         path.join(cast.dir, "leveled.malloy"),
         leveled((c) => `${c}::number`),
      );
      fs.writeFileSync(
         path.join(cast.dir, "publisher.json"),
         JSON.stringify({ name: "leveled", version: "1.0.1" }),
      );
      const published = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "leveled", location: cast.dir }),
         },
      );
      expect(published.status).toBe(200);
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      await answers(right);

      // A value the cast refuses fails the build, never the copy that serves.
      await origin.runSQL("INSERT INTO public.levels VALUES (3, 'n/a', '1')");
      expect((await build()).status).toBe("FAILED");
      expect(await above()).toEqual([200, right]);
   });
});
