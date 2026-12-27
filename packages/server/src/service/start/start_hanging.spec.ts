// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A start, and the tries after it, while a connection opens and then leaves reads unanswered. */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { installSettings } from "../../test_helpers/settings_env";
import { setTransientRetryPolicyForTesting } from "../package/transient_retry";

/** More than a capture here has time for, at 300 ms each. */
const MANY = Array.from({ length: 80 }, (_, i) => `many${i}`);
const HANGING = {
   name: "hanging",
   type: "duckdb",
   duckdbConnection: {
      setupSQL: ["t", "slow", ...MANY]
         .map((name) => `CREATE TABLE IF NOT EXISTS ${name} AS SELECT 1 AS id;`)
         .join("\n"),
   },
} as never;
const ON_HANGING = ["1.0.0", "1.0.1", "1.0.2"];
const START = { workers: 1, timeoutMs: 60_000, ended: () => {} };

let stand: HeldServer;
let restore = () => {};
/** Publishes each version over its tables, and leaves it with no contract. */
async function publish(versions: Record<string, readonly string[]>) {
   for (const [version, tables] of Object.entries(versions)) {
      await stand.server.publish(
         {
            "s.malloy": tables
               .map(
                  (table, i) =>
                     `source: s${i} is ${table} extend { measure: n${version.replaceAll(".", "_")} is count() }`,
               )
               .join("\n"),
         },
         { version },
      );
      await stand.server.store.deleteVersionContract("env-1", "pkg", version);
   }
}
const T = "hanging.table('t')";
const SLOW = "hanging.table('slow')";

beforeEach(async () => {
   stand = await heldServer(undefined, undefined, [HANGING]);
   // The reads of one capture have half of it.
   ({ restore } = installSettings({
      env: {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS: "4000",
      },
   }));
   setTransientRetryPolicyForTesting({ firstDelayMs: 50, maxDelayMs: 50 });
});
afterEach(async () => {
   setTransientRetryPolicyForTesting(undefined);
   restore();
   await stand.close();
});

const hangingConnection = async () =>
   (await stand.server.environment.getMalloyConnection(
      "hanging",
   )) as Connection;

/** Reads of a table that `delays` names wait for what it gives, before they are made. */
async function delayReads(delays: (path: string) => Promise<void> | undefined) {
   const connection = await hangingConnection();
   const read = connection.fetchSchemaForTables.bind(connection);
   return spyOn(connection, "fetchSchemaForTables").mockImplementation(
      async (tables, options) => {
         await Promise.all(Object.values(tables).map(delays));
         return read(tables, options);
      },
   );
}
const never = (path: string) =>
   path === "slow" ? new Promise<void>(() => {}) : undefined;

/** The connections that each version waits for. */
const awaited = () =>
   Object.fromEntries(
      stand.held
         .versionsOf("e1")
         .map(({ row, awaitsCapture }) => [
            row.versionId,
            awaitsCapture?.connections,
         ]),
   );

it("waits for it once, for three versions, and later for no longer than others can bear", async () => {
   await publish({
      ...Object.fromEntries(ON_HANGING.map((id) => [id, [T]])),
      "2.0.0": ["warehouse.table('orders')"],
   });
   const hung = spyOn(
      await hangingConnection(),
      "fetchSchemaForTables",
   ).mockImplementation(() => new Promise(() => {}));
   const away = spyOn(
      stand.server.warehouse,
      "fetchSchemaForTables",
   ).mockRejectedValue(new Error("connect ECONNREFUSED 127.0.0.1:5432"));
   let ends: Promise<void> | undefined;
   try {
      await stand.restart({ captures: false });
      await stand.held.captureFound(START);
      expect(hung).toHaveBeenCalledTimes(1);
      expect(awaited()).toEqual({
         ...Object.fromEntries(ON_HANGING.map((id) => [id, ["hanging"]])),
         "2.0.0": ["warehouse"],
      });

      away.mockRestore();
      ends = stand.held.captureAway(START.timeoutMs);
      expect(
         await pollUntil(() => awaited()["2.0.0"] === undefined, 10_000),
      ).toBe(true);
      expect(awaited()["1.0.0"]).toEqual(["hanging"]);
   } finally {
      hung.mockRestore();
      stand.held.stop();
      await ends;
   }
}, 60_000);

it("captures the others at the start where one table of a version is slow", async () => {
   await publish({ "1.0.0": [T, SLOW], "1.0.1": [T], "1.0.2": [T] });
   const reads = await delayReads(never);
   try {
      await stand.restart({ captures: false });
      await stand.held.captureFound(START);
      expect(awaited()).toEqual({
         "1.0.0": ["hanging"],
         "1.0.1": undefined,
         "1.0.2": undefined,
      });
   } finally {
      reads.mockRestore();
   }
}, 60_000);

it("captures the others at the start where a version has too many tables for its time", async () => {
   await publish({
      "1.0.0": MANY.map((name) => `hanging.table('${name}')`),
      "1.0.1": [T],
   });
   const reads = await delayReads((path) =>
      path.startsWith("many") ? Bun.sleep(300) : undefined,
   );
   try {
      await stand.restart({ captures: false });
      await stand.held.captureFound(START);
      expect(awaited()).toEqual({ "1.0.0": ["hanging"], "1.0.1": undefined });
   } finally {
      reads.mockRestore();
   }
}, 60_000);

it("captures the others after the start where the first one's only table is slow", async () => {
   await publish({ "1.0.0": [SLOW], "1.0.1": [T], "1.0.2": [T] });
   const reads = await delayReads(never);
   let ends: Promise<void> | undefined;
   try {
      await stand.restart({ captures: false });
      await stand.held.captureFound(START);
      ends = stand.held.captureAway(START.timeoutMs);
      expect(
         await pollUntil(
            () =>
               awaited()["1.0.1"] === undefined &&
               awaited()["1.0.2"] === undefined,
            20_000,
         ),
      ).toBe(true);
      expect(awaited()["1.0.0"]).toEqual(["hanging"]);
   } finally {
      reads.mockRestore();
      stand.held.stop();
      await ends;
   }
}, 60_000);
