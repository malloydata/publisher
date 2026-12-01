// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database out of sessions never takes a package out of service, and never
 * sends its stored sources live. Each path is driven against a real Postgres
 * whose every free session is held by other clients (run the server with a
 * low `max_connections`, `superuser_reserved_connections=0` and
 * `reserved_connections=0`, so a superuser cannot slip past the limit):
 *
 * - a refresh (`?reload=true`) that cannot read an upstream keeps serving the
 *   stored tables built from it, says so (`upstream_unread`), and reads the
 *   upstream again in the background, so a column change made meanwhile
 *   stops them once the database answers.
 *
 * Opt-in, with PUBLISHER_TEST_POSTGRES_URL (a superuser URL).
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { parsePackageName } from "../../src/service/identity";
import { setTransientRetryPolicyForTesting } from "../../src/service/transient_retry";
import {
   openPostgresLake,
   POSTGRES_URL,
   type Answer,
   type PostgresLake,
} from "./r4/postgres_lake";

/**
 * Every session the database has free, held until {@link Hogs.release}. A
 * client is opened until the database refuses one, so whatever else holds
 * sessions (this server's own pool, a DuckLake catalog) keeps what it has.
 */
class Hogs {
   private readonly clients: Client[] = [];
   refusal = "";

   constructor(private readonly url: string) {}

   async holdAll(): Promise<void> {
      for (let i = 0; i < 200; i++) {
         const client = new Client({ connectionString: this.url });
         client.on("error", () => undefined);
         try {
            await client.connect();
         } catch (error) {
            this.refusal = (error as Error).message;
            return;
         }
         this.clients.push(client);
      }
      throw new Error("the database never ran out of sessions");
   }

   /** Run `sql` on a held session, so the database stays full. */
   async run(sql: string): Promise<void> {
      await this.clients[0].query(sql);
   }

   async release(): Promise<void> {
      for (const client of this.clients.splice(0)) {
         await client.end().catch(() => undefined);
      }
   }
}

/** Poll `check` until it holds, or fail after `ms`. */
async function eventually(
   what: string,
   check: () => boolean | Promise<boolean>,
   ms = 30_000,
): Promise<void> {
   const deadline = Date.now() + ms;
   while (!(await check())) {
      if (Date.now() > deadline) throw new Error(`never: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 100));
   }
}

const SEED = [
   `CREATE TABLE deals (deal_id text, amt int)`,
   `INSERT INTO deals VALUES ('d1', 10), ('d2', 20), ('d3', 30)`,
];

const MODEL = `##! experimental.persistence
#@ persist name="t_deals" storage="lake"
source: deals is warehouse.table('public.deals') -> { select: * } extend {
  measure: n is count()
  measure: total is amt.sum()
}
source: deals_live is warehouse.table('public.deals') extend {
  measure: n is count()
  measure: total is amt.sum()
}
`;

const Q = (source: string) =>
   `run: ${source} -> { aggregate: n, total_text is total::string }`;

describe.skipIf(!POSTGRES_URL)(
   "a refresh while the database is out of sessions",
   () => {
      let lake: PostgresLake;
      let hogs: Hogs;
      let reloadError = "";
      let during: Answer;
      let stale = "";
      let kept: string[] = [];

      beforeAll(async () => {
         setTransientRetryPolicyForTesting({
            firstDelayMs: 300,
            maxDelayMs: 1_000,
         });
         lake = await openPostgresLake(
            "tce_refresh",
            { "m.malloy": MODEL },
            SEED,
         );
         await lake.build();
         hogs = new Hogs(lake.warehouseUrl);
         expect(await lake.ask("m.malloy", Q("deals"))).toMatchObject({
            kind: "materialized",
         });

         await hogs.holdAll();
         try {
            await lake.reload();
         } catch (error) {
            reloadError = (error as Error).message;
         }
         during = await lake.ask("m.malloy", Q("deals"));
         stale = lake.env.getStaleCompileErrors().get("pkg")?.message ?? "";
         kept = (await currentPackage()).keptUnreadSources();
      }, 300_000);

      afterAll(async () => {
         await hogs?.release();
         await lake?.close();
         setTransientRetryPolicyForTesting(undefined);
      });

      const currentPackage = () =>
         lake.env.getPackage(parsePackageName("pkg"), false);

      it("ran the database out of sessions, and the reload failed on it", () => {
         expect(hogs.refusal).toContain("too many clients");
         expect(reloadError).toContain("too many clients");
      });

      it("keeps answering deals from its stored table, as before the reload", () => {
         expect(during).toEqual({
            kind: "materialized",
            rows: [{ n: "3", total_text: "60" }],
            detail: undefined,
         });
      });

      it("says the upstream is unread, not changed, and that deals keep serving", () => {
         expect(kept).toEqual(["deals"]);
         expect(stale).toContain(
            "Upstream table public.deals could not be read (upstream_unread)",
         );
         expect(stale).toContain("deals keep serving their stored tables");
         expect(stale).not.toContain("changed since the last build, so");
      });

      it("reads the upstream again once the database answers, and stops serving a table whose upstream changed", async () => {
         // A column change made while the database was full: the stored
         // table keeps serving across it until a read can see it.
         await hogs.run(
            "ALTER TABLE deals ALTER COLUMN amt TYPE numeric(12,2)",
         );
         await hogs.run("INSERT INTO deals VALUES ('d4', 40)");
         expect(await lake.ask("m.malloy", Q("deals"))).toMatchObject({
            kind: "materialized",
            rows: [{ n: "3", total_text: "60" }],
         });
         await hogs.release();
         const pkg = await currentPackage();
         await eventually(
            "the background read finds deals' upstream",
            () => pkg.keptUnreadSources().length === 0,
         );
         const live = await lake.ask("m.malloy", Q("deals_live"));
         expect(live.rows).toEqual([{ n: "4", total_text: "100.00" }]);
         const after = await lake.ask("m.malloy", Q("deals"));
         expect(after.kind).toBe("live");
         expect(after.rows).toEqual(live.rows);
      });
   },
);
