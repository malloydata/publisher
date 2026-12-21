// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Counting the catalog statements a request costs, under Bun, from outside the
// server. Publisher exports no per-request count of its store statements, so a
// fleet run can put the catalog (the store's records) on Postgres
// (`store.backend=postgres`) and read Postgres's own counters around the
// requests it sends:
//
//   pg_stat_statements   calls (statements), rows (rows returned or written)
//                        and shared blocks hit + read (pages touched) of the
//                        server's database, updated as each statement ends
//   pg_stat_database     numbackends: the store's open connections, now
//
// `--store-postgres <url>` names a Postgres the harness may create databases
// in (a superuser, or a role with CREATEDB that can create the extension). It
// gives every fresh server root a database of its own, `pf_<pid>_<n>`, and
// drops them when the run ends. Counters are read from the URL's own database,
// so the harness's reads never count against the server's. The search index
// and other derived tables stay in publisher.db whatever the backend, so what
// this counts is the catalog of record: environments, packages, versions,
// connections and runs.
//
// pg_stat_statements must be preloaded (`shared_preload_libraries`); the
// docker line in docs/load-test.md starts one that is.

import { SQL } from "bun";

export interface CatalogSnapshot {
   /** pg_stat_statements entries evicted so far: a change voids a delta. */
   dealloc: number;
   statements: number;
   rows: number;
   blocks: number;
   backends: number;
}

export interface CatalogCost {
   requests: number;
   /** Requests that answered non-2xx: counted in `requests`, and they void the figures. */
   failed: number;
   /** Per request, after subtracting what the idle server did in as long. */
   statements: number;
   rows: number;
   blocks: number;
}

export class CatalogStore {
   private readonly admin: SQL;
   private readonly made: string[] = [];
   private n = 0;

   private constructor(private readonly url: URL) {
      this.admin = new SQL(url.toString());
   }

   /** Connect and check pg_stat_statements is there; throws with the fix if not. */
   static async open(raw: string): Promise<CatalogStore> {
      const url = new URL(raw);
      if (!/^postgres(ql)?:$/.test(url.protocol)) {
         throw new Error(`--store-postgres must be a postgres:// URL`);
      }
      const store = new CatalogStore(url);
      try {
         await store.admin.unsafe(
            "CREATE EXTENSION IF NOT EXISTS pg_stat_statements",
         );
         await store.admin.unsafe("SELECT 1 FROM pg_stat_statements LIMIT 1");
      } catch (err) {
         await store.admin.close();
         throw new Error(
            `--store-postgres: pg_stat_statements is not usable (${err instanceof Error ? err.message : err}); start Postgres with -c shared_preload_libraries=pg_stat_statements (docs/load-test.md)`,
         );
      }
      return store;
   }

   /** A fresh database for one server root; returns its URL. */
   async create(): Promise<{ name: string; url: string }> {
      const name = `pf_${process.pid}_${++this.n}`;
      await this.admin.unsafe(`CREATE DATABASE ${name}`);
      this.made.push(name);
      const u = new URL(this.url.toString());
      u.pathname = `/${name}`;
      return { name, url: u.toString() };
   }

   async snapshot(db: string): Promise<CatalogSnapshot> {
      const [s] = await this.admin`
         SELECT coalesce(sum(calls), 0)::float8 AS statements,
                coalesce(sum(rows), 0)::float8 AS rows,
                coalesce(sum(shared_blks_hit + shared_blks_read), 0)::float8 AS blocks
           FROM pg_stat_statements
          WHERE dbid = (SELECT oid FROM pg_database WHERE datname = ${db})`;
      const [b] = await this.admin`
         SELECT numbackends::float8 AS backends
           FROM pg_stat_database WHERE datname = ${db}`;
      const [d] = await this.admin`
         SELECT dealloc::float8 AS dealloc FROM pg_stat_statements_info`;
      return {
         dealloc: Number(d?.dealloc ?? 0),
         statements: Number(s?.statements ?? 0),
         rows: Number(s?.rows ?? 0),
         blocks: Number(s?.blocks ?? 0),
         backends: Number(b?.backends ?? 0),
      };
   }

   async close(): Promise<void> {
      for (const name of this.made.splice(0)) {
         try {
            await this.admin.unsafe(
               `DROP DATABASE IF EXISTS ${name} WITH (FORCE)`,
            );
         } catch {
            // A database still held by a server that would not stop: left
            // for the operator, named in its log.
            console.error(`[catalog] could not drop database ${name}`);
         }
      }
      await this.admin.close();
   }
}

/** `after - before`, per request, less `idlePerMs` × the elapsed time. */
export function costPerRequest(
   before: CatalogSnapshot,
   after: CatalogSnapshot,
   requests: number,
   elapsedMs: number,
   idlePerMs: CatalogSnapshot,
   failed = 0,
): CatalogCost {
   const per = (k: "statements" | "rows" | "blocks"): number =>
      requests > 0
         ? Math.max(0, after[k] - before[k] - idlePerMs[k] * elapsedMs) /
           requests
         : 0;
   return {
      requests,
      failed,
      statements: per("statements"),
      rows: per("rows"),
      blocks: per("blocks"),
   };
}

export const ZERO: CatalogSnapshot = {
   dealloc: 0,
   statements: 0,
   rows: 0,
   blocks: 0,
   backends: 0,
};

/** What the idle server does per ms over `ms`: its background statements. */
export async function idleRate(
   store: CatalogStore,
   db: string,
   ms: number,
): Promise<CatalogSnapshot> {
   const a = await store.snapshot(db);
   await new Promise((r) => setTimeout(r, ms));
   const b = await store.snapshot(db);
   return {
      dealloc: b.dealloc - a.dealloc,
      statements: Math.max(0, b.statements - a.statements) / ms,
      rows: Math.max(0, b.rows - a.rows) / ms,
      blocks: Math.max(0, b.blocks - a.blocks) / ms,
      backends: b.backends,
   };
}
