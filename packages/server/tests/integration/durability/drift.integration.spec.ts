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
 * The published version compiles against the input contract its first load
 * captured, and holds the table to it (docs/inputs.md, §5):
 *
 *  - drift-ready: the boot reaches PUBLISHER_READY with no load error (the
 *    version still compiles), /status lists the version as `degraded` once
 *    its inputs are checked, and readiness is 200.
 *  - drift-query: a query on the drifted table's sources answers 409
 *    SOURCE_REFUSED with `load-type-field-missing`, whole-source: one that
 *    reads none of the dropped columns too.
 *  - drift-siblings: a model over another table keeps serving (#2273); a
 *    model over the same table is refused with it, since refusal is per
 *    table, never per field.
 *
 * A control boots the same root with nothing dropped, to show load_errors=0
 * and 200s are what the same steps report when nothing drifted.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { type SpawnedServer, tempDir } from "../../harness/spawn_server";
import { pollUntil } from "../../../src/test_helpers/poll";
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
      // Its inputs are checked while something uses it (docs/inputs.md, §4).
      const drifting = server;
      await run(drifting, "siblingOtherTable");
      await run(drifting, "droppedColumn");
      const degraded = await pollUntil(
         async () => {
            const status = await get(drifting, "/api/v0/status");
            return (status.body.degraded ?? []).length > 0;
         },
         60_000,
         100,
      );
      if (!degraded) throw new Error("the drifted version never degraded");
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

   it("drift-ready: the boot is ready with no load error, /status lists the version as degraded, readiness is 200", async () => {
      expect(loadErrors(drifted.ready)).toBe(0);
      const status = await get(server!, "/api/v0/status");
      expect(status.status).toBe(200);
      expect(status.body.operationalState).toBe("serving");
      expect(status.body.loadErrors ?? []).toEqual([]);
      expect(status.body.degraded).toEqual([
         expect.objectContaining({ environment: ENV, package: PKG }),
      ]);
      expect((await get(server!, "/health/readiness")).status).toBe(200);
   });

   it("drift-query: a query on the dropped column answers 409 SOURCE_REFUSED with the finding", async () => {
      const res = await run(server!, "droppedColumn");
      expect(res.status).toBe(409);
      expect(res.body.reason).toBe("SOURCE_REFUSED");
      expect(res.body.finding.code).toBe("load-type-field-missing");
   });

   it("drift-query: another field of the same source answers the same 409, since refusal is whole-source", async () => {
      const res = await run(server!, "sameModelOtherField");
      expect(res.status).toBe(409);
      expect(res.body.reason).toBe("SOURCE_REFUSED");
   });

   it("drift-siblings (#2273): a model over another table keeps serving; one over the same table is refused with it", async () => {
      expect((await run(server!, "siblingOtherTable")).status).toBe(200);
      expect((await run(server!, "siblingSameTable")).status).toBe(409);
   });
});
