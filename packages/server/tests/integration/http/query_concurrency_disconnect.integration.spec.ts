// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query whose client goes away before the answer must still give back its
 * concurrency slot, once the query it started has settled.
 *
 * This drives the real `/models/*?/query` route, controller and query use case
 * over a real socket, because the failure was in what the runtime emits rather
 * than in the route. On Bun 1.3.13 a response whose client disconnected
 * mid-request emits neither `close` nor `finish` -- not at the disconnect, and
 * not when the handler later writes its answer to the dead socket. A slot
 * released only on those events stayed held until the process restarted, one
 * per abandoned query, until the pod refused every query at
 * PUBLISHER_MAX_CONCURRENT_QUERIES. The slot is the query use case's now,
 * released when the query settles, so it is held while a cancelled query is
 * still running in the database and given back as soon as it is not.
 */

import { afterEach, describe, expect, it } from "bun:test";
import type { Server } from "http";
import net, { type AddressInfo } from "net";

import { QueryController } from "../../../src/controller/query.controller";
import { QuerySlots } from "../../../src/service/query/query_concurrency";
import type {
   McpExposureReader,
   PackageLookup,
} from "../../../src/service/server_root/environment_ports";
import { API_PREFIX, buildRouteApp } from "../../../src/test_helpers/route_app";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { fakeOf } from "../../../src/test_helpers/store_fakes";
import { QueryUseCase } from "../../../src/usecases/query";

/** The pool the served routes take their slot from; fresh for each case. */
let slots = new QuerySlots();

/**
 * Puts back the settings a case installed, so a cap set here cannot leak into
 * another file.
 */
let restoreSettings: (() => void) | undefined;

/** Install the concurrency cap for this case, before its app is built. */
function installCap(cap: string): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: { PUBLISHER_MAX_CONCURRENT_QUERIES: cap },
   }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
   slots = new QuerySlots();
});

/** A promise plus the handle that settles it, so a query can be held open. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
   let resolve!: () => void;
   const promise = new Promise<void>((res) => (resolve = res));
   return { promise, resolve };
}

/** Polls until the slot count reaches `count`, or gives up after `ms`. */
async function slotsReach(count: number, ms = 2000): Promise<number> {
   const deadline = Date.now() + ms;
   while (slots.active !== count && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 10));
   }
   return slots.active;
}

/**
 * A store whose one model's query settles with `hold`, whatever its abort
 * signal says: a driver call that runs on in the database after its cancel.
 */
function storeWithQueryOn(hold: Promise<void>) {
   const model = {
      carriesReportTag: () => false,
      assertFileOnSurface: () => {},
      runQuery: async () => {
         await hold;
         throw new Error("SQL execution canceled");
      },
   };
   const pkg = {
      getModel: () => model,
      getDeclaredQueryMetadata: () => null,
      getVersionId: () => undefined,
   };
   const environment = {
      assertCanAdmitQuery: () => {},
      getPackage: async () => pkg,
      getApiConnection: () => {
         throw new Error("no such connection");
      },
   };
   return fakeOf<PackageLookup & McpExposureReader>({
      getEnvironment: async () => environment,
      mcpIncludeHiddenFilesAndSources: false,
   } as never);
}

/**
 * Serves the real route table with the query parked on `hold`, sends one query
 * over a raw socket, and drops the socket once the query holds its slot -- the
 * way a caller that hit its own timeout lets go.
 */
async function abandonQuery(hold: Promise<void>): Promise<Server> {
   const store = storeWithQueryOn(hold);
   const server = buildRouteApp({
      querySlots: slots,
      environmentStore: store,
      queryController: new QueryController(new QueryUseCase(store, slots)),
   }).listen(0);
   await new Promise((r) => server.once("listening", r));

   const body = JSON.stringify({
      query: "run: s -> { aggregate: n is count() }",
   });
   const socket = net.connect(
      (server.address() as AddressInfo).port,
      "127.0.0.1",
   );
   socket.on("error", () => undefined);
   await new Promise((r) => socket.once("connect", r));
   socket.write(
      `POST ${API_PREFIX}/environments/e/packages/p/models/m.malloy/query HTTP/1.1\r\n` +
         "Host: localhost\r\nContent-Type: application/json\r\n" +
         `Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
   );
   expect(await slotsReach(1)).toBe(1);
   socket.destroy();
   // Let the server see the socket go before the answer is written. Settled in
   // the same tick, the answer beats the disconnect and goes out as a normal
   // response, which is not the case under test.
   await new Promise((r) => setTimeout(r, 200));
   return server;
}

describe("query concurrency slot after the client disconnects", () => {
   it("is held while the cancelled query still runs, and released once it settles", async () => {
      // The shape seen in production: the connection's own statement timeout
      // cancels the query after the caller has given up, the driver reports
      // it as an error, and the route answers that error to a socket nobody
      // is reading.
      installCap("4");
      const hold = deferred();
      const server = await abandonQuery(hold.promise);
      try {
         expect(
            slots.active,
            "the query is still running in the database, so its slot is held",
         ).toBe(1);
         hold.resolve();
         expect(await slotsReach(0)).toBe(0);
         expect(slots.running).toBe(0);
      } finally {
         server.close();
      }
   });
});
