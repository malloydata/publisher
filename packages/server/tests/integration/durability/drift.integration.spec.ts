// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix rows drift-ready, drift-query and drift-siblings: a
 * column a model uses is dropped from the data after the package loaded.
 *
 * A package of three models reads a DuckDB file through a file-backed
 * connection: orders.malloy uses `amount`, regions.malloy reads the same
 * table without it, customers.malloy reads another table. The server is
 * stopped, `amount` is dropped from the .duckdb file, and the server is
 * restarted on the same root without `--initialize-storage`.
 *
 *  - drift-ready: the boot still reaches PUBLISHER_READY, with the one
 *    failure counted in load_errors and listed in /status loadErrors, and
 *    readiness is 200: a model gone stale is not a reason to take the server
 *    out of rotation.
 *  - drift-query: a query on the dropped column answers 424, and the message
 *    names the file, the line and the field.
 *  - drift-siblings: KNOWN FAILURE. One broken model fails the whole package,
 *    so a query on a model that never read the column answers 424 too. The
 *    test asserts the target (the siblings keep serving) and is skipped
 *    unless DURABILITY_KNOWN_FAILURES=1.
 *
 * A control boots the same root with nothing dropped, to show load_errors=0
 * and 200s are what the same steps report when nothing drifted.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { type SpawnedServer, tempDir } from "../../harness/spawn_server";
import {
   boot,
   columnsOf,
   get,
   loadErrors,
   query,
   runOnDuckDbFile,
   settle,
   writeFiles,
} from "./helpers";

const ENV = "drift";
const PKG = "driftpkg";

const knownFailure =
   process.env.DURABILITY_KNOWN_FAILURES === "1" ? it : it.skip;

const SETUP_SQL = `CREATE TABLE IF NOT EXISTS orders AS SELECT * FROM (VALUES (1,'US',100),(2,'EU',50),(3,'US',25)) t(id, region, amount);
CREATE TABLE IF NOT EXISTS customers AS SELECT * FROM (VALUES (1,'ada'),(2,'bo')) t(id, name);
`;

const MODELS = {
   "orders.malloy": `source: orders is wh.table('orders') extend {
  measure: total is amount.sum()
  view: by_region is { group_by: region; aggregate: total; order_by: region }
}
`,
   "regions.malloy": `source: regions is wh.table('orders') extend {
  view: list is { group_by: region; order_by: region }
}
`,
   "customers.malloy": `source: customers is wh.table('customers') extend {
  view: names is { select: name; order_by: name }
}
`,
};

const QUERIES = {
   droppedColumn: ["orders.malloy", "run: orders -> by_region"],
   sameModelOtherField: [
      "orders.malloy",
      "run: orders -> { group_by: region }",
   ],
   siblingSameTable: ["regions.malloy", "run: regions -> list"],
   siblingOtherTable: ["customers.malloy", "run: customers -> names"],
} as const;

const run = (server: SpawnedServer, which: keyof typeof QUERIES) => {
   const [model, malloy] = QUERIES[which];
   return query(server, ENV, PKG, model, malloy);
};

describe("drift: a column a model uses is dropped from the data", () => {
   const scratch = tempDir("durability-drift-");
   const root = path.join(scratch.dir, "root");
   // The file-backed connection `wh` keeps its data in <environment>/wh.duckdb.
   const warehouse = path.join(root, "publisher_data", ENV, "wh.duckdb");
   let server: SpawnedServer | undefined;
   /** The boot of the control, and the ready line of the drifted boot. */
   let control: { ready: string; statuses: Record<string, number> };
   let drifted: { ready: string };

   const stopServer = async () => {
      await server?.stop();
      server = undefined;
   };

   beforeAll(async () => {
      fs.mkdirSync(root);
      const pkg = writeFiles(path.join(scratch.dir, "pkg"), {
         "publisher.json": JSON.stringify({ name: PKG, version: "1.0.0" }),
         ...MODELS,
      });
      fs.writeFileSync(
         path.join(root, "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: PKG, location: pkg }],
                  connections: [
                     {
                        name: "wh",
                        type: "duckdb",
                        duckdbConnection: {
                           // Runs on every open, so it must not rebuild a table
                           // that is there: the drifted table stays drifted.
                           setupSQL: SETUP_SQL,
                        },
                     },
                  ],
               },
            ],
         }),
      );

      // Boot 1 builds the store. It serves everything before anything drifts.
      server = await boot(root, { init: true });
      const first = await settle(server);
      expect(first.state).toBe("ready");
      for (const which of Object.keys(QUERIES) as (keyof typeof QUERIES)[]) {
         const res = await run(server, which);
         expect(res.status).toBe(200);
      }
      await stopServer();

      // Control: a restart with nothing dropped.
      server = await boot(root);
      const ready = await settle(server);
      if (ready.state !== "ready") {
         throw new Error(`control boot: ${JSON.stringify(ready)}`);
      }
      const statuses: Record<string, number> = {};
      for (const which of Object.keys(QUERIES) as (keyof typeof QUERIES)[]) {
         statuses[which] = (await run(server, which)).status;
      }
      control = { ready: ready.line, statuses };
      await stopServer();

      // The drift, with no server holding the file.
      // Reachability: the file is where the connection keeps it, and it has the column.
      expect(fs.existsSync(warehouse)).toBe(true);
      expect(await columnsOf(warehouse, "orders")).toContain("amount");
      await runOnDuckDbFile(
         warehouse,
         "ALTER TABLE orders DROP COLUMN amount;",
      );
      expect(await columnsOf(warehouse, "orders")).not.toContain("amount");

      server = await boot(root);
      const after = await settle(server);
      if (after.state !== "ready") {
         throw new Error(`drifted boot: ${JSON.stringify(after)}`);
      }
      drifted = { ready: after.line };
   }, 300_000);

   afterAll(async () => {
      await stopServer();
      scratch.cleanup();
   });

   it("control: with no column dropped the boot has load_errors=0 and every query answers 200", () => {
      expect(loadErrors(control.ready)).toBe(0);
      for (const status of Object.values(control.statuses)) {
         expect(status).toBe(200);
      }
   });

   it("drift-ready: the boot is ready with load_errors=1, /status lists the package, readiness is 200", async () => {
      expect(loadErrors(drifted.ready)).toBe(1);
      const status = await get(server!, "/api/v0/status");
      expect(status.status).toBe(200);
      expect(status.body.operationalState).toBe("serving");
      expect(status.body.loadErrors).toEqual([
         expect.objectContaining({ environment: ENV, package: PKG }),
      ]);
      expect(status.body.loadErrors[0].message).toContain("amount");
      expect((await get(server!, "/health/readiness")).status).toBe(200);
   });

   it("drift-query: a query on the dropped column answers 424 naming the file, the line and the field", async () => {
      const res = await run(server!, "droppedColumn");
      expect(res.status).toBe(424);
      expect(res.body.message).toContain("FILE: orders.malloy");
      expect(res.body.message).toMatch(/line \d+:/);
      expect(res.body.message).toContain("amount");
   });

   it("drift-query: another field of the same model answers the same 424, since the model itself no longer compiles", async () => {
      const res = await run(server!, "sameModelOtherField");
      expect(res.status).toBe(424);
      expect(res.body.message).toContain("FILE: orders.malloy");
      expect(res.body.message).toContain("amount");
   });

   // The package is one unit of loading, so the one model that no longer
   // compiles takes the others down with it. The target is that a model that
   // never read the column keeps serving.
   knownFailure(
      "drift-siblings (known failure, #2273): models that never read the dropped column keep serving",
      async () => {
         expect((await run(server!, "siblingSameTable")).status).toBe(200);
         expect((await run(server!, "siblingOtherTable")).status).toBe(200);
      },
   );
});
