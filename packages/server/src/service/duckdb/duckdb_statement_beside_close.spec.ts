// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A statement that starts as its connection closes. db-duckdb asks whether the
 * connection is closed, and then waits for it to be open; where the close ends in
 * between, it used to open the connection again, on a DuckDB that nobody closes.
 */
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { DuckDBInstanceReplacingError } from "../../errors";
import {
   failLikeDuckDB,
   INTERNAL_ERROR,
} from "../../test_helpers/duckdb_fatal_fake";
import { buildPackageSandbox, Package } from "../package/package";
import { openDuckDBInstances } from "./duckdb_instance_sharing";

interface Internals {
   closed: boolean;
   connecting: Promise<void>;
}

let root: string;
const built: DuckDBConnection[] = [];

beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "beside-close-"));
});

afterEach(async () => {
   for (const connection of built.splice(0)) await connection.close();
   fs.rmSync(root, { recursive: true, force: true });
});

async function open(): Promise<DuckDBConnection> {
   const connection = buildPackageSandbox(root);
   built.push(connection);
   await connection.runSQL("SELECT 1");
   return connection;
}

const answer = (connection: DuckDBConnection): Promise<unknown> =>
   connection.runSQL("SELECT 42 AS n").then(
      ({ rows }) => rows,
      (error: unknown) => error,
   );

/**
 * Starts a statement on `connection` and holds it where it waits for the
 * connection to be open, which it does by now; `goOn` lets it go on.
 */
async function startHeld(connection: DuckDBConnection) {
   const internals = connection as unknown as Internals;
   const isOpen = internals.connecting;
   let goOn!: () => void;
   const held = new Promise<void>((resolve) => (goOn = resolve));
   let answered!: Promise<unknown>;
   await new Promise<void>((waits) => {
      const settle = (value: Promise<void>) =>
         Object.defineProperty(internals, "connecting", {
            value,
            configurable: true,
            enumerable: true,
            writable: true,
         });
      Object.defineProperty(internals, "connecting", {
         configurable: true,
         get: () => {
            // For the close, which waits for it too.
            settle(isOpen);
            waits();
            return held;
         },
      });
      answered = answer(connection);
   });
   return () => {
      goOn();
      return answered;
   };
}

const count = () => openDuckDBInstances().length;

describe("a statement that starts as its connection closes", () => {
   it("is told that it is closed, and opens nothing", async () => {
      const before = count();
      const connection = await open();
      const goOn = await startHeld(connection);
      await connection.close();
      expect(String(await goOn())).toContain("is closed");
      expect((connection as unknown as Internals).closed).toBe(true);
      expect(count()).toBe(before);
   });

   it("opens nothing through the connections of a package, which end with their work", async () => {
      const before = count();
      let goOn!: () => Promise<unknown>;
      await Package.withConnectionsOf(
         { packageName: "pkg", packagePath: root },
         () => new MalloyConfig({ connections: {} }),
         {} as Parameters<typeof Package.withConnectionsOf>[2],
         async ({ connections }) => {
            const sandbox = (await connections.lookupConnection(
               "duckdb",
            )) as DuckDBConnection;
            await sandbox.runSQL("SELECT 1");
            goOn = await startHeld(sandbox);
         },
      );
      expect(String(await goOn())).toContain("is closed");
      expect(count()).toBe(before);
   });

   it("is told to try again where the DuckDB under it died", async () => {
      const before = count();
      const connection = await open();
      const sibling = await open();
      const goOn = await startHeld(connection);
      failLikeDuckDB(
         (
            sibling as unknown as {
               connection: Parameters<typeof failLikeDuckDB>[0];
            }
         ).connection,
         INTERNAL_ERROR,
      );
      await expect(sibling.runSQL("SELECT 2")).rejects.toThrow(/INTERNAL/);
      await connection.close();
      expect(await goOn()).toBeInstanceOf(DuckDBInstanceReplacingError);
      await sibling.close();
      expect(count()).toBe(before);
   });

   it("leaves nothing open, whenever it starts", async () => {
      const before = count();
      for (let steps = 0; steps < 40; steps++) {
         const connection = await open();
         const closed = connection.close();
         for (let i = 0; i < steps; i++) await Promise.resolve();
         const late = answer(connection);
         await closed;
         const said = await late;
         if (said instanceof Error) {
            expect(said.message).toMatch(/is closed|Connection not open/);
         } else {
            expect(said).toEqual([{ n: 42 }]);
         }
         expect([steps, count()]).toEqual([steps, before]);
      }
   });
});

describe("a statement that goes on while another connection closes", () => {
   it("answers where it started before its own connection closed", async () => {
      const connection = await open();
      const running = connection.runSQL(
         "SELECT count(*)::INT AS n FROM range(30000000) t(x) WHERE x % 7 = 0",
      );
      // Past its setup, as a statement of a copy that a reload replaced is.
      await Bun.sleep(5);
      await connection.close();
      expect((await running).rows).toEqual([{ n: 4285715 }]);
   });

   it("answers on the connection that took over, whenever it starts", async () => {
      for (let steps = 0; steps < 40; steps++) {
         const replaced = await open();
         await replaced.runSQL("CREATE TABLE kept AS SELECT 7 AS n");
         const next = buildPackageSandbox(root);
         built.push(next);
         await next.runSQL("SELECT 1");
         const closed = replaced.close();
         for (let i = 0; i < steps; i++) await Promise.resolve();
         expect((await next.runSQL("SELECT n FROM kept")).rows).toEqual([
            { n: 7 },
         ]);
         await closed;
         await next.close();
      }
   });

   it("answers on a connection whose first open is still under way, as another of its DuckDB closes", async () => {
      for (let steps = 0; steps < 40; steps++) {
         const replaced = await open();
         const next = buildPackageSandbox(root);
         built.push(next);
         const answered = answer(next);
         for (let i = 0; i < steps; i++) await Promise.resolve();
         await replaced.close();
         expect(await answered).toEqual([{ n: 42 }]);
         await next.close();
      }
   });
});
