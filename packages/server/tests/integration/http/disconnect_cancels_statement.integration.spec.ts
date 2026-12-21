// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A client that goes away cancels the statement its request started, over a
 * real socket: the raw SQL route and the model query route each hand the
 * connection an `abortSignal` that aborts at the disconnect. The last case
 * goes through a TCP proxy that closes its upstream socket, as the router in
 * front of a worker does, and checks that a real DuckDB statement is
 * interrupted rather than left running past its request.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import net, { type AddressInfo } from "net";
import sinon from "sinon";

import { ConnectionController } from "../../../src/controller/connection.controller";
import { logger } from "../../../src/logger";
import { runWithQueryTimeout } from "../../../src/service/query/query_timeout";
import type { AccessRecord } from "../../../src/service/governance/access_record";
import "../../../src/service/connections/connection";
import type { ConnectionAdmin } from "../../../src/service/server_root/environment_ports";
import { API_PREFIX, buildRouteApp } from "../../../src/test_helpers/route_app";
import { fakeOf } from "../../../src/test_helpers/store_fakes";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let cleanups: (() => unknown)[] = [];
afterEach(async () => {
   for (const cleanup of cleanups.reverse()) await cleanup();
   cleanups = [];
   sinon.restore();
});

/** Polls `check` until it holds, or gives up after `ms`. */
async function eventually(check: () => boolean, ms = 2000): Promise<boolean> {
   const deadline = Date.now() + ms;
   while (!check() && Date.now() < deadline) await sleep(10);
   return check();
}

/** A connection controller over `connection`, as one environment's `duckdb`. */
function controllerOver(connection: object): ConnectionController {
   const environment = {
      assertCanAdmitQuery: () => {},
      getApiConnection: () => ({ name: "duckdb", type: "duckdb" }),
   };
   const controller = new ConnectionController(
      fakeOf<ConnectionAdmin>({ getEnvironment: async () => environment }),
   );
   sinon
      .stub(
         controller as unknown as {
            getMalloyConnection: () => Promise<Connection>;
         },
         "getMalloyConnection",
      )
      .resolves(connection as Connection);
   return controller;
}

async function listen(server: net.Server): Promise<number> {
   await new Promise((r) => server.once("listening", r));
   cleanups.push(() => new Promise((r) => server.close(r)));
   return (server.address() as AddressInfo).port;
}

/** Sends one JSON POST on a raw socket and returns the socket, unread. */
async function post(
   port: number,
   path: string,
   body: object,
): Promise<net.Socket> {
   const text = JSON.stringify(body);
   const socket = net.connect(port, "127.0.0.1");
   socket.on("error", () => undefined);
   await new Promise((r) => socket.once("connect", r));
   socket.write(
      `POST ${path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n` +
         `Content-Length: ${Buffer.byteLength(text)}\r\n\r\n${text}`,
   );
   cleanups.push(() => socket.destroy());
   return socket;
}

/** A driver call that records its signal and runs until it aborts. */
function hungDriver() {
   const seen: { signal?: AbortSignal } = {};
   const run = (_sql: string, options?: { abortSignal?: AbortSignal }) => {
      seen.signal = options?.abortSignal;
      return new Promise<never>((_resolve, reject) => {
         options?.abortSignal?.addEventListener("abort", () =>
            reject(new Error("driver: cancelled")),
         );
      });
   };
   return { seen, run };
}

describe("a client that disconnects cancels its statement", () => {
   it("on /sqlQuery: the connection's runSQL sees its abortSignal abort", async () => {
      const driver = hungDriver();
      const connection = {
         dialectName: "postgres",
         runSQL: driver.run,
      };
      const port = await listen(
         buildRouteApp({
            connectionController: controllerOver(connection),
         }).listen(0),
      );
      const socket = await post(
         port,
         `${API_PREFIX}/environments/env/connections/duckdb/sqlQuery`,
         { sqlStatement: "SELECT 1" },
      );
      expect(await eventually(() => driver.seen.signal !== undefined)).toBe(
         true,
      );
      expect(driver.seen.signal?.aborted).toBe(false);
      socket.destroy();
      expect(await eventually(() => driver.seen.signal?.aborted === true)).toBe(
         true,
      );
   });

   it("on /models/*/query: the query's driver call sees its abortSignal abort", async () => {
      // The query controller as the route reaches it, its driver call made
      // under the timeout wrapper with the signal the route hands it.
      const driver = hungDriver();
      const port = await listen(
         buildRouteApp({
            queryController: {
               getQuery: async (request) => {
                  await runWithQueryTimeout(
                     (signal) =>
                        driver.run("SELECT 1", { abortSignal: signal }),
                     0,
                     request.clientSignal,
                  );
                  return { result: "[]" } as never;
               },
            },
         }).listen(0),
      );
      const socket = await post(
         port,
         `${API_PREFIX}/environments/e/packages/p/models/m.malloy/query`,
         { query: "run: s -> { aggregate: n is count() }" },
      );
      expect(await eventually(() => driver.seen.signal !== undefined)).toBe(
         true,
      );
      socket.destroy();
      expect(await eventually(() => driver.seen.signal?.aborted === true)).toBe(
         true,
      );
   });

   it("through a proxy that closes its upstream socket, a running DuckDB statement is interrupted", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      cleanups.push(() => info.mockRestore());
      const records = () =>
         (info.mock.calls as unknown[][])
            .filter(([message]) => message === "Access record")
            .map(([, record]) => record as AccessRecord);

      const duckdb = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
      });
      cleanups.push(() => duckdb.close());
      await duckdb.runSQL("SELECT 1");
      // When the route dispatches the scan: the disconnect is timed from it.
      let dispatched!: () => void;
      const scanDispatched = new Promise<void>((r) => (dispatched = r));
      const stream = duckdb.runSQLStream.bind(duckdb);
      duckdb.runSQLStream = (sql, options) => {
         dispatched();
         return stream(sql, options);
      };

      const workerPort = await listen(
         buildRouteApp({ connectionController: controllerOver(duckdb) }).listen(
            0,
         ),
      );
      // The router: pipes the client to the worker, and drops the worker's
      // socket once the request is in flight.
      const proxy = net.createServer((client) => {
         client.on("error", () => undefined);
         const upstream = net.connect(workerPort, "127.0.0.1");
         upstream.on("error", () => undefined);
         client.pipe(upstream);
         upstream.pipe(client);
         void scanDispatched.then(() =>
            setTimeout(() => {
               upstream.destroy();
               client.destroy();
            }, 150),
         );
      });
      const proxyPort = await listen(proxy.listen(0));

      await post(
         proxyPort,
         `${API_PREFIX}/environments/env/connections/duckdb/sqlQuery`,
         {
            // Minutes of work uninterrupted.
            sqlStatement:
               "SELECT count(*) AS n FROM range(40000000000) t(i) WHERE i % 7 = 3",
         },
      );
      await scanDispatched;
      const started = performance.now();
      // The record is written when the request ends: at the interrupt, not
      // when the scan would have finished.
      expect(await eventually(() => records().length > 0, 3000)).toBe(true);
      expect(performance.now() - started).toBeLessThan(1500);
      expect(records()).toMatchObject([{ outcome: "cancelled", status: 499 }]);
      // The connection is free for the next statement.
      const next = await Promise.race([
         duckdb.runSQL("SELECT 42 AS x"),
         sleep(1000).then(() => "still busy"),
      ]);
      expect(next).toMatchObject({ rows: [{ x: 42 }] });
   });
});
