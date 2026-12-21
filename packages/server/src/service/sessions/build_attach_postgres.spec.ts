// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Against a real Postgres: a build's DuckDB attach reserves its session, and
// a slot for the build's own statement, from the `build` pool of the
// connection it reads, so as many federated builds run at once on one
// connection as that pool holds pairs, and a build that scans through its
// attach while its own statements run on the database never waits on
// itself. Each build runs in its environment, as an extract build does, so its
// attach reserves from the pool of its environment's connection of that
// name, and builds in two environments never share one.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
// drop databases on.
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { installSettings } from "../../test_helpers/settings_env";
import { EnvironmentPooledPostgresConnection } from "../connections/connection";
import { federateSourceForPassthrough } from "../connections/types";
import { POSTGRES } from "../connections/types/postgres";
import { releaseAttachReservations } from "./duckdb_attach";
import {
   runInternalSQL,
   runInternalStatement,
} from "../duckdb/duckdb_lockdown";
import {
   createIsolatedBuildSession,
   wrapPassthrough,
} from "../materialization/run/materialization_build_session";
import { sessionBroker } from "./instance";
import { withSessionScope } from "./scope";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ROWS = 200_000;
/** The environment a build runs in, unless it names another. */
const ENV = "examples";

/** A build's session scope, as the materialization service opens it. */
function buildScope(environment = ENV) {
   return {
      lane: "build" as const,
      path: "build",
      reservations: new Map(),
      environment,
   };
}

function rowsOf(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown }).rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

/** Fails a promise that has not settled in `ms`: a deadlock, not a hang. */
function within<T>(ms: number, work: Promise<T>): Promise<T> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
         () => reject(new Error(`did not finish in ${ms} ms`)),
         ms,
      );
   });
   return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

describe.skipIf(!PG_URL)("a build's DuckDB attach to Postgres", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `buildattach_${token}`;
   let admin: Client;
   let at: string;
   let restoreSettings: (() => void) | undefined;

   beforeAll(async () => {
      admin = new Client({ connectionString: PG_URL });
      await admin.connect();
      await admin.query(`CREATE DATABASE ${warehouse}`);
      const url = new URL(PG_URL!);
      url.pathname = `/${warehouse}`;
      at = url.toString();
      const seed = new Client({ connectionString: at });
      await seed.connect();
      await seed.query(
         `CREATE TABLE public.big AS SELECT g AS id, md5(g::text) AS v FROM generate_series(1, ${ROWS}) g`,
      );
      await seed.end();
      // A build pool of 4: two federated builds at once.
      restoreSettings = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "4" },
      }).restore;
   });

   afterAll(async () => {
      restoreSettings?.();
      // Both done, then a failure reported: a database left behind says so.
      const failures: unknown[] = [];
      await admin
         ?.query(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch((error: unknown) => failures.push(error));
      await admin?.end().catch((error: unknown) => failures.push(error));
      if (failures.length > 0) {
         throw new AggregateError(
            failures,
            "the test database was not dropped",
         );
      }
   });

   /**
    * One federated build: attach the source, wait at `gate` while the attach
    * holds its reservation, then scan it through the attach into a DuckDB
    * table while the build's own statement runs on the same database.
    */
   async function build(
      name: string,
      gate: () => Promise<void>,
      environment = ENV,
   ): Promise<{ copied: number; own: number; pool: string }> {
      // The source connection itself, so its statement runs under the
      // attach's reservation in that connection's build pool.
      const own = new EnvironmentPooledPostgresConnection({
         name: "src",
         connectionString: at,
         sessions: { environment },
      });
      return withSessionScope(buildScope(environment), async () => {
         const { session, dispose } = createIsolatedBuildSession(name);
         let close: (() => Promise<void>) | undefined;
         try {
            const federated = await federateSourceForPassthrough(
               session,
               "postgres",
               { name: "src", postgresConnection: { connectionString: at } },
            );
            close = federated.close;
            await gate();
            const [, counted] = await Promise.all([
               runInternalStatement(
                  session,
                  `CREATE TABLE copied AS ${wrapPassthrough(
                     "postgres",
                     federated.handle,
                     "SELECT id, v FROM public.big",
                  )}`,
               ),
               own.runSQL(
                  "SELECT row_to_json(t) AS row FROM (SELECT count(*)::int AS n FROM public.big) t",
               ),
            ]);
            // A second scan straight off the attached table, which DuckDB
            // would read with several connections if its pool let it.
            await runInternalStatement(
               session,
               `INSERT INTO copied SELECT id, v FROM "${federated.handle}".public.big`,
            );
            const copied = rowsOf(
               await runInternalSQL(
                  session,
                  "SELECT count(*)::INTEGER AS n FROM copied",
               ),
            )[0].n as number;
            // DuckDB's own pool for the attach, as it reports it: the
            // physical bound the reservation stands for.
            const [settings] = rowsOf(
               await runInternalSQL(
                  session,
                  `FROM postgres_configure_pool(catalog_name = '${federated.handle}')`,
               ),
            );
            return {
               copied,
               own: (counted.rows[0] as { n: number }).n,
               pool: `${String(settings.max_connections)}/${String(settings.acquire_mode)}`,
            };
         } finally {
            await close?.();
            await dispose();
            await own.close();
         }
      });
   }

   it("holds two build-pool slots each, so two builds on one connection both run at once at a build pool of 4", async () => {
      let arrived = 0;
      let release!: () => void;
      const both = new Promise<void>((resolve) => {
         release = resolve;
      });
      let heldAtOnce = 0;
      const gate = async () => {
         arrived += 1;
         if (arrived === 2) {
            heldAtOnce = Math.max(
               ...sessionBroker()
                  .gauges()
                  .flatMap((g) => g.pools)
                  .filter((p) => p.class === "build")
                  .map((p) => p.inUse),
            );
            release();
         }
         await both;
      };
      // A build that fails, or a watchdog that fires, lets the other past
      // the gate, and both settle before the database is dropped.
      const runs = [build("first", gate), build("second", gate)].map((run) =>
         run.catch((error: unknown) => {
            release();
            throw error;
         }),
      );
      let results: { copied: number; own: number; pool: string }[];
      try {
         results = await within(120_000, Promise.all(runs));
      } finally {
         release();
         await Promise.allSettled(runs);
      }
      // Both attaches held their reservation together: 2 slots each, the
      // attach's session and its own statement's.
      expect(heldAtOnce).toBe(4);
      for (const result of results) {
         expect(result).toEqual({
            copied: 2 * ROWS,
            own: ROWS,
            pool: "1/wait",
         });
      }
   });

   it("runs builds in two environments whose connections share a name at once, each in its own environment's pool", async () => {
      // A build pool of 2: one federated build fills it, so two builds at
      // once fit only in pools of their own.
      const restore = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "2" },
      }).restore;
      let arrived = 0;
      let release!: () => void;
      const both = new Promise<void>((resolve) => {
         release = resolve;
      });
      let held: { environment?: string; inUse: number }[] = [];
      const gate = async () => {
         arrived += 1;
         if (arrived === 2) {
            held = sessionBroker()
               .connectionStatus()
               .filter((c) => c.connection === "src")
               .map((c) => ({
                  environment: c.environment,
                  inUse: c.sessions.build.inUse,
               }));
            release();
         }
         await both;
      };
      const runs = [
         build("east", gate, "east"),
         build("west", gate, "west"),
      ].map((run) =>
         run.catch((error: unknown) => {
            release();
            throw error;
         }),
      );
      let results: { copied: number; own: number; pool: string }[];
      try {
         results = await within(120_000, Promise.all(runs));
      } finally {
         release();
         await Promise.allSettled(runs);
         restore();
      }
      // Each build's attach and own statement in its environment's `src`,
      // and no connection outside an environment.
      expect(
         held.sort((a, b) =>
            String(a.environment).localeCompare(String(b.environment)),
         ),
      ).toEqual([
         { environment: "east", inUse: 2 },
         { environment: "west", inUse: 2 },
      ]);
      for (const result of results) {
         expect(result).toEqual({
            copied: 2 * ROWS,
            own: ROWS,
            pool: "1/wait",
         });
      }
   });

   it("scans and writes through a 1-session attach while its own statement runs, without waiting on itself", async () => {
      // Settled before the database is dropped, even when the watchdog fires.
      const work = build("alone", async () => undefined);
      let result: Awaited<typeof work>;
      try {
         result = await within(120_000, work);
      } finally {
         await Promise.allSettled([work]);
      }
      expect(result).toEqual({ copied: 2 * ROWS, own: ROWS, pool: "1/wait" });
      // Everything given back.
      for (const p of sessionBroker()
         .gauges()
         .flatMap((g) => g.pools)) {
         if (p.class === "build") expect(p.inUse).toBe(0);
      }
   });

   it("keeps an attach's session counted until a failed cap's catalog is detached", async () => {
      const inUseQuery = () =>
         Math.max(
            0,
            ...sessionBroker()
               .gauges()
               .flatMap((g) => g.pools)
               .filter((p) => p.class === "query")
               .map((p) => p.inUse),
         );
      for (const detachFails of [false, true]) {
         const { session, dispose } = createIsolatedBuildSession(
            `capfail_${detachFails}`,
         );
         // The cap statement fails after the ATTACH; the DETACH too, or not.
         const run = session.runSQL.bind(session);
         (session as { runSQL: typeof run }).runSQL = ((
            sql: string,
            ...rest: unknown[]
         ) => {
            if (sql.includes("postgres_configure_pool")) {
               return Promise.reject(new Error("cap refused"));
            }
            if (detachFails && sql.startsWith("DETACH")) {
               return Promise.reject(new Error("detach refused"));
            }
            return (run as (...a: unknown[]) => ReturnType<typeof run>)(
               sql,
               ...rest,
            );
         }) as typeof run;
         try {
            const before = inUseQuery();
            const err = await POSTGRES.attached!.attach(
               session as never,
               {
                  name: "capfail",
                  type: "postgres",
                  postgresConnection: { connectionString: at },
               } as never,
            ).catch((e: Error) => e);
            expect((err as Error).message).toBe("cap refused");
            // Detached: given back. Still attached: still counted, until its
            // connection closes.
            expect(inUseQuery()).toBe(detachFails ? before + 1 : before);
            releaseAttachReservations(session);
            expect(inUseQuery()).toBe(before);
         } finally {
            await dispose();
         }
      }
   });

   it("detaches a build's attach whose cap failed before giving its session back", async () => {
      await withSessionScope(buildScope(), async () => {
         const { session, dispose } = createIsolatedBuildSession("fedcap");
         const run = session.runSQL.bind(session);
         (session as { runSQL: typeof run }).runSQL = ((
            sql: string,
            ...rest: unknown[]
         ) =>
            sql.includes("postgres_configure_pool")
               ? Promise.reject(new Error("cap refused"))
               : (run as (...a: unknown[]) => ReturnType<typeof run>)(
                    sql,
                    ...rest,
                 )) as typeof run;
         try {
            const err = await federateSourceForPassthrough(
               session,
               "postgres",
               { name: "src", postgresConnection: { connectionString: at } },
            ).catch((e: Error) => e);
            expect(err).toBeInstanceOf(Error);
            const attached = rowsOf(
               await runInternalSQL(
                  session,
                  "SELECT count(*)::INTEGER AS n FROM duckdb_databases() WHERE type = 'postgres'",
               ),
            )[0].n;
            expect(attached).toBe(0);
         } finally {
            await dispose();
         }
      });
   });

   it("reserves from its source connection's own build pool, reported under that connection", async () => {
      await withSessionScope(buildScope(), async () => {
         const { session, dispose } = createIsolatedBuildSession("pooled");
         let close: (() => Promise<void>) | undefined;
         try {
            const federated = await federateSourceForPassthrough(
               session,
               "postgres",
               {
                  name: "src_pooled",
                  postgresConnection: { connectionString: at },
               },
            );
            close = federated.close;
            const pools = sessionBroker()
               .connectionStatus()
               .filter((c) => c.connection === "src_pooled");
            expect(pools.map((c) => c.environment)).toEqual([ENV]);
            expect(pools[0].sessions.build).toMatchObject({
               inUse: 2,
               size: 4,
            });
         } finally {
            await close?.();
            await dispose();
         }
      });
   });
});
