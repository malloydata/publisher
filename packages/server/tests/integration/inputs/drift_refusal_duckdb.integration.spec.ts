// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Drift to refusal, end to end, on DuckDB (docs/inputs.md, §5 and §6): a
 * configured package publishes as a version and captures its contract. When
 * a column its model reads is dropped under it, a re-check refuses the
 * source that reads it (409 SOURCE_REFUSED, even for a query that reads none
 * of the dropped columns) and everything that depends on it, and the rest of
 * the version serves. /status lists it as degraded. When the column comes
 * back, the next re-check heals it, with no republish and no reload.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(180_000);

const ENV = "e";
const PKG = "shop";
const MODEL = `source: orders is duckdb.table('data/orders.csv') extend {
   measure: revenue is amount.sum()
}
source: customers is duckdb.table('data/customers.csv')
source: customer_orders is customers extend {
   join_many: orders on orders.cid = id
}
`;
const ORDERS = "id,cid,amount\n1,7,2.5\n";

/** Every file named `name` under `dir`, at any depth. */
function findAll(dir: string, name: string): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const p = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...findAll(p, name));
      else if (entry.name === name) out.push(p);
   }
   return out;
}

describe("a published DuckDB version whose input drifts", () => {
   let server: SpawnedServer;
   let src: { dir: string; cleanup: () => void };
   let served: string;

   const api = `/api/v0/environments/${ENV}/packages/${PKG}`;
   const query = async (q: string) => {
      const res = await fetch(
         `${server.baseUrl}${api}/models/shop.malloy/query`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query: q, compactJson: true }),
         },
      );
      return { status: res.status, body: (await res.json()) as never };
   };
   const recheck = async () => {
      const res = await fetch(`${server.baseUrl}${api}/versions/1.0.0/checks`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ mode: "refused" }),
      });
      expect(res.status).toBe(200);
      return (await res.json()) as {
         inputs: { handle: string; verdict?: string; reason: string }[];
      };
   };

   beforeAll(async () => {
      src = tempDir("drift-duckdb-");
      fs.mkdirSync(path.join(src.dir, "data"));
      fs.writeFileSync(path.join(src.dir, "shop.malloy"), MODEL);
      fs.writeFileSync(path.join(src.dir, "data", "orders.csv"), ORDERS);
      fs.writeFileSync(
         path.join(src.dir, "data", "customers.csv"),
         "id,name\n7,ann\n",
      );
      fs.writeFileSync(
         path.join(src.dir, "publisher.json"),
         JSON.stringify({ name: PKG, version: "1.0.0" }),
      );
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: PKG, location: src.dir }],
                  connections: [],
               },
            ],
         },
      });
      await server.waitUntilServing(150_000);
      // The version's own copy of the data, which the server reads.
      [served] = findAll(server.serverRoot, "orders.csv").filter(
         (p) => !p.startsWith(src.dir),
      );
      expect(served).toBeDefined();
   });

   afterAll(async () => {
      await server?.stop();
      src?.cleanup();
   });

   it("refuses the drifted source and its dependents, serves the rest, and heals on a re-check", async () => {
      expect(
         (await query("run: orders -> { aggregate: n is count() }")).status,
      ).toBe(200);

      fs.writeFileSync(served, "id,cid\n1,7\n");
      const after = await recheck();
      expect(
         after.inputs.find((i) => i.handle.includes("orders"))?.verdict,
      ).toBe("refused");

      const refused = await query("run: orders -> { aggregate: n is count() }");
      expect(refused.status).toBe(409);
      expect(refused.body).toMatchObject({
         reason: "SOURCE_REFUSED",
         finding: { code: "load-type-field-missing" },
      });
      expect(
         (await query("run: customer_orders -> { group_by: name }")).status,
      ).toBe(409);
      expect((await query("run: customers -> { group_by: name }")).status).toBe(
         200,
      );

      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as {
         degraded?: { package: string; refused: { source: string }[] }[];
      };
      expect(
         status.degraded
            ?.find((d) => d.package === PKG)
            ?.refused.map((r) => r.source)
            .sort(),
      ).toEqual(["customer_orders", "orders"]);

      fs.writeFileSync(served, ORDERS);
      const healed = await recheck();
      expect(
         healed.inputs.find((i) => i.handle.includes("orders")),
      ).toMatchObject({ verdict: "bound", reason: "healed" });
      expect(
         (await query("run: orders -> { aggregate: n is count() }")).status,
      ).toBe(200);
   });
});
