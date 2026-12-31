// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract whose destination has moved since its table was built, over
 * real DuckLake catalogs in files. Where the catalog is the same before and
 * after, it still lists the table: only what the binding keeps, and what the
 * build's commit says, tell that the table is not there. Another catalog does
 * not list it, which alone could also be a table that was dropped.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, type Connection } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../../api";
import {
   ExtractCatalogUnreadableError,
   StoredTableUnavailableError,
   UnconfiguredConnectionError,
} from "../../errors";
import { buildPlaceDigest } from "../address/connection_identity";
import {
   boundSessionCollation,
   identityOf,
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import type { ExtractManifestEntry } from "../materialization/domain/extract_resolution";
import { tagCommitSql } from "../materialization/domain/extract_snapshots";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import {
   ExtractBinder,
   type ExtractBoundConnection,
   type ExtractEnvironment,
} from "./extract_binding";
import { ExtractPlaces } from "./extract_places";

type ApiConnection = components["schemas"]["Connection"];

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-moved-"));
const lake = path.join(tmp, "data") + "/";

/** The destination, on the catalog the spec attached, by what an edit may change of it. */
function destinationAt({
   bucketUrl = lake,
   host = "catalog.test",
   database = "lake",
   endpoint,
   account,
}: {
   bucketUrl?: string;
   host?: string;
   database?: string;
   endpoint?: string;
   account?: string;
} = {}): ApiConnection {
   return {
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: { postgresConnection: { host, databaseName: database } },
         storage: {
            bucketUrl,
            ...(endpoint ? { s3Connection: { endpoint } } : {}),
            ...(account ? { azureConnection: { accountName: account } } : {}),
         },
         destinationSchema: "extracts",
      },
   } as ApiConnection;
}

const session = (name: string) =>
   new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: path.join(tmp, name),
   });

/** A session with the catalog in `file` attached. */
async function attach(name: string, file: string): Promise<DuckDBConnection> {
   fs.mkdirSync(path.join(tmp, name), { recursive: true });
   const s = session(name);
   for (const sql of [
      "INSTALL ducklake",
      "LOAD ducklake",
      `ATTACH 'ducklake:${path.join(tmp, file)}' AS lake (DATA_PATH '${lake}')`,
      "CREATE SCHEMA IF NOT EXISTS lake.extracts",
   ]) {
      await s.runSQL(sql);
   }
   return s;
}

let first: DuckDBConnection;
let second: DuckDBConnection;
let origin: DuckDBConnection;
let config: MalloyConfig;
let settings: WeakMap<MalloyConfig, readonly ApiConnection[]>;
let now: ApiConnection;
let places: ExtractPlaces;
let manifest: ExtractManifestEntry[];
let binder: ExtractBinder;
let address: string;
let packages = 0;

/** The destination is `destination` from now on, its sessions on `on`; none: removed. */
function serve(destination?: ApiConnection, on: Connection = first): void {
   config = new MalloyConfig({ connections: {} });
   const attached = new Proxy(on, {
      get: (target, prop) => {
         const value = Reflect.get(target, prop, target);
         return typeof value === "function" ? value.bind(target) : value;
      },
   });
   config.wrapConnections(() => ({ lookupConnection: async () => attached }));
   settings.set(config, destination ? [destination] : []);
   if (destination) now = destination;
}

const env: ExtractEnvironment = {
   environmentName: "e",
   snapshotsChangingTables,
   destinations: () => [now],
   destinationConfig: () => config,
   destinationsOf: (of) => settings.get(of) ?? [],
   placesOf: () => places,
};

/** The package compiled again, as a reload does; what it keeps of its builds stays. */
async function load(): Promise<void> {
   const name = `p${packages}`;
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "m.malloy"),
      `#(extract) into="lake.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src_orders') -> { select: id }
source: orders is lake.table('orders')
`,
   );
   binder = new ExtractBinder(
      { packageName: name, packagePath: dir },
      env,
      async (n) => {
         if (n === "pg") return origin;
         if (n !== "lake") throw new UnconfiguredConnectionError(n ?? "");
         // Over the destination's own catalog, wherever that is now.
         const { destinationSchema: _own, ...over } = now.ducklakeConnection!;
         const managed = recordConnectionType(session("managed"), "ducklake", {
            managed: true,
            schemas: managedSchemas(),
            config: {
               ...now,
               managed: true,
               ducklakeConnection: over,
            } as never,
         });
         recordManagedScope(managed, "lake", [`${lake}main/`]);
         return managed;
      },
   );
   binder.setManifestEntries(() => manifest);
   binder.keepPlacesFor(() => undefined);
   address = [...(await lookup()).addresses][0];
}

const lookup = async () =>
   (await binder.lookup("lake")) as ExtractBoundConnection;

/** Build generation `generation` holding `id`, with sessions opened with `at`; its entry. */
async function build(
   generation: number,
   id: number,
   {
      at = now,
      on = first,
      nonce = `n${id}`,
      tagged = true,
   }: {
      at?: ApiConnection;
      on?: DuckDBConnection;
      nonce?: string;
      /** False: as a release before 0.31.0 built it, naming no place. */
      tagged?: boolean;
   } = {},
): Promise<ExtractManifestEntry> {
   const table = `${address}__g${generation}`;
   for (const sql of [
      "BEGIN TRANSACTION",
      tagCommitSql(
         "lake",
         address,
         generation,
         nonce || undefined,
         undefined,
         undefined,
         tagged ? buildPlaceDigest(at) : undefined,
      ),
      `CREATE TABLE lake.extracts.${table} AS SELECT ${id}::BIGINT AS id`,
      "COMMIT",
   ]) {
      await on.runSQL(sql);
   }
   const [row] = (
      await on.runSQL(
         "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake')",
      )
   ).rows;
   return {
      physicalTableName: table,
      destination: "lake",
      dataAsOf: new Date().toISOString(),
      generation,
      extract: { target: "lake.orders", address, snapshot: Number(row.s) },
   };
}

/** Bind `entries`, as a manifest's bind does. */
function bind(...entries: ExtractManifestEntry[]): void {
   manifest = entries;
   binder.entriesBound(entries);
}

const query = (bound: ExtractBoundConnection) =>
   bound.runSQL(`SELECT id::INTEGER AS id FROM lake.extracts.${address}`).then(
      ({ rows }) => rows[0].id,
      (error: Error) =>
         error instanceof ExtractCatalogUnreadableError
            ? "unreadable"
            : error instanceof StoredTableUnavailableError
              ? `503 ${error.extract}`
              : (/^EXTRACT_[A-Z_]+/.exec(error.message)?.[0] ?? error.message),
   );

/** What a query reads now: the row's id, or why there is none. */
const read = async () => query(await lookup());

/** Wait, for a few seconds at most, until `done`. */
async function sleepUntil(done: () => boolean): Promise<void> {
   for (let i = 0; i < 200 && !done(); i++) await Bun.sleep(20);
   expect(done()).toBe(true);
}

const LOST = "503 lake.orders";

beforeAll(async () => {
   first = await attach("first", "first.ducklake");
   second = await attach("second", "second.ducklake");
   fs.mkdirSync(path.join(tmp, "pg"));
   fs.mkdirSync(path.join(tmp, "managed"));
   origin = session("pg");
   await origin.runSQL("CREATE TABLE src_orders AS SELECT 1::BIGINT AS id");
});

afterAll(async () => {
   for (const s of [first, second, origin]) await s?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

beforeEach(async () => {
   packages++;
   settings = new WeakMap();
   places = new ExtractPlaces();
   manifest = [];
   serve(destinationAt());
   await load();
});

describe("an extract's table after its destination moved", () => {
   for (const [what, to] of [
      ["another files path", { bucketUrl: "s3://other/data" }],
      ["another S3 endpoint", { endpoint: "minio.test:9000" }],
      ["another Azure account", { account: "other" }],
   ] as const) {
      it(`is lost at ${what}, whether or not its commit says where it is, until a build there`, async () => {
         for (const tagged of [true, false]) {
            places = new ExtractPlaces();
            serve(destinationAt());
            const generation = tagged ? 1 : 3;
            const built = await build(generation, 1, { tagged });
            bind(built);
            expect(await read()).toBe(1);
            serve(destinationAt(to));
            expect(await read()).toBe(LOST);
            // Nothing makes the new place the build's: not the same manifest
            // bound again, nor the package loaded again.
            bind(built);
            expect(await read()).toBe(LOST);
            await load();
            bind(built);
            expect(await read()).toBe(LOST);
            bind(await build(generation + 1, 2));
            expect(await read()).toBe(2);
         }
      });
   }

   for (const [what, to] of [
      ["another catalog database", { database: "other" }],
      [
         "another files path and catalog",
         { bucketUrl: "s3://other/data", database: "other" },
      ],
      ["another catalog server", { host: "new.test" }],
   ] as const) {
      it(`is lost at ${what} that does not know the build, also after a reload, until a build there`, async () => {
         const built = await build(1, 1);
         bind(built);
         expect(await read()).toBe(1);
         serve(destinationAt(to), second);
         expect(await read()).toBe(LOST);
         await load();
         bind(built);
         expect(await read()).toBe(LOST);
         bind(await build(2, 2, { on: second }));
         expect(await read()).toBe(2);
      });
   }

   it("awaits a build, and is not lost, where its table is gone from a place that has not changed", async () => {
      const built = await build(1, 1);
      bind(built);
      expect(await read()).toBe(1);
      serve(destinationAt(), second);
      expect(await read()).toBe("EXTRACT_AWAITING_BUILD");
      await load();
      bind(built);
      expect(await read()).toBe("EXTRACT_AWAITING_BUILD");
   });

   it("is read again where the edit is taken back", async () => {
      bind(await build(1, 1));
      serve(destinationAt({ bucketUrl: "s3://other/data" }));
      expect(await read()).toBe(LOST);
      serve(destinationAt());
      expect(await read()).toBe(1);
   });

   it("is lost where the destination was removed, and added elsewhere under its name", async () => {
      bind(await build(1, 1, { tagged: false }));
      serve(undefined);
      serve(destinationAt({ bucketUrl: "s3://other/data" }));
      expect(await read()).toBe(LOST);
   });

   it("is lost where a build that ran while the destination moved is bound after the move", async () => {
      const old = now;
      serve(destinationAt({ bucketUrl: "s3://other/data" }));
      bind(await build(1, 1, { at: old }));
      expect(await read()).toBe(LOST);
   });

   it("is read where its first bind came after the move, and its commit does not say where it is", async () => {
      const old = now;
      serve(destinationAt({ bucketUrl: "s3://other/data" }));
      bind(await build(1, 1, { at: old, tagged: false }));
      expect(await read()).toBe(1);
   });

   it("is told from another container of the same Azure account, though its address is the same", async () => {
      const container = (name: string) =>
         destinationAt({
            bucketUrl: `abfss://${name}@acct.dfs.core.windows.net/data`,
         });
      serve(container("a"));
      await load();
      const before = address;
      const bound = await build(1, 1, { tagged: false });
      bind(bound);
      expect(await read()).toBe(1);
      serve(container("b"));
      await load();
      expect(address).toBe(before);
      expect(await read()).toBe(LOST);
      // Never bound here before: its commit alone says so.
      places = new ExtractPlaces();
      bind(await build(2, 2, { at: container("a") }));
      expect(await read()).toBe(LOST);
   });

   it("is judged by the session that reads it: a read under way finishes at the old place", async () => {
      bind(await build(1, 1));
      const bound = await lookup();
      const reading = query(bound);
      serve(destinationAt({ bucketUrl: "s3://other/data" }));
      expect(await reading).toBe(1);
      expect(await query(bound)).toBe(LOST);
   });

   it("is not served from memory at a new place whose catalog cannot be read", async () => {
      bind(await build(1, 1));
      expect(await read()).toBe(1);
      const bound = await lookup();
      const down = new Proxy(first, {
         get: (target, prop) =>
            prop === "runSQL"
               ? async () => {
                    throw new Error("connect ECONNREFUSED");
                 }
               : Reflect.get(target, prop, target),
      });
      expect(await query(bound)).toBe(1);
      serve(destinationAt({ bucketUrl: "s3://other/data" }), down);
      expect(await query(bound)).toBe(LOST);
      // The same place on a server not heard from yet: to retry.
      serve(destinationAt({ host: "new.test" }), down);
      expect(await query(bound)).toBe("unreadable");
   });
});

describe("an extract's table after its catalog's server got another address", () => {
   const elsewhere = () => destinationAt({ host: "new.test" });

   it("is read on where the catalog holds the same build", async () => {
      bind(await build(1, 1));
      expect(await read()).toBe(1);
      serve(elsewhere());
      expect(await read()).toBe(1);
      expect(await read()).toBe(1);
   });

   it("is lost where the other server's catalog has a build of its own in its place", async () => {
      // Two catalogs with one history but for the build's id and rows.
      const id = async (on: DuckDBConnection) =>
         Number(
            (
               await on.runSQL(
                  "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake')",
               )
            ).rows[0].s,
         );
      while ((await id(second)) < (await id(first))) {
         await second.runSQL(
            "CREATE OR REPLACE TABLE lake.main.pad AS SELECT 1",
         );
      }
      const mine = await build(1, 1);
      const theirs = await build(1, 7, { on: second });
      expect(theirs.extract!.snapshot).toBe(mine.extract!.snapshot);
      bind(mine);
      expect(await read()).toBe(1);
      serve(elsewhere(), second);
      expect(await read()).toBe(LOST);
      expect(await read()).toBe(LOST);
      serve(destinationAt());
      expect(await read()).toBe(1);
   });

   it("is told by an id read right after the bind, before any query", async () => {
      const built = await build(1, 1, { nonce: "" });
      const { snapshot } = built.extract!;
      const kept = () =>
         places.standing({ address, generation: 1, snapshot: snapshot! }, now);
      bind(built);
      expect(kept()).toBe("here");
      await sleepUntil(() => {
         serve(elsewhere());
         const read = kept() === "unconfirmed";
         serve(destinationAt());
         return read;
      });
   });

   it("is bound where the catalog does not answer, and its id read once it does", async () => {
      const built = await build(1, 1);
      const down = new Proxy(first, {
         get: (target, prop) =>
            prop === "runSQL"
               ? async () => {
                    throw new Error("connect ECONNREFUSED");
                 }
               : Reflect.get(target, prop, target),
      });
      serve(destinationAt(), down);
      bind(built);
      expect(await read()).toBe("unreadable");
      serve(elsewhere());
      expect(await read()).toBe(1);
   });

   it("is lost where its commit has no id to know it by", async () => {
      bind(await build(1, 1, { nonce: "" }));
      expect(await read()).toBe(1);
      serve(elsewhere());
      expect(await read()).toBe(LOST);
   });
});

describe("the default collation of an extract-bound connection's session", () => {
   const setting = async (connection: Connection) =>
      (
         await connection.runSQL(
            "SELECT current_setting('default_collation') AS c",
         )
      ).rows[0].c;

   it("is read on the destination's session, not on the managed connection or through the view", async () => {
      const bound = await lookup();
      const managed = identityOf(bound) as Connection;
      const sent: string[] = [];
      const admitted = bound.admit.bind(bound);
      bound.admit = async (sql, ...rest) => {
         sent.push(sql);
         return admitted(sql, ...rest);
      };
      expect(await boundSessionCollation(bound)).toBe("");
      await first.runSQL("SET default_collation = 'nocase'");
      try {
         expect(await boundSessionCollation(bound)).toBe("nocase");
         // The managed connection is another instance, which sets none.
         expect(await setting(managed)).toBe("");
      } finally {
         await first.runSQL("RESET default_collation");
      }
      // Publisher's own read: no statement of the view's was judged for it.
      expect(sent).toEqual([]);
   });

   it("is not read where the destination does not answer, and for a connection that is not extract-bound", async () => {
      const down = new Proxy(first, {
         get: (target, prop) =>
            prop === "runSQL"
               ? async () => {
                    throw new Error("connect ECONNREFUSED");
                 }
               : Reflect.get(target, prop, target),
      });
      serve(destinationAt(), down);
      expect(
         await boundSessionCollation(await lookup()).then(
            () => "read",
            () => "not read",
         ),
      ).toBe("not read");
      expect(
         await boundSessionCollation(first).then(
            () => "read",
            () => "not read",
         ),
      ).toBe("not read");
   });
});
