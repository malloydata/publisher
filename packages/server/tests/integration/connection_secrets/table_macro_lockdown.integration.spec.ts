// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Functions that raw SQL and an author's SQL may not call on a DuckDB
// connection, where the same words as an aggregate, a column or a text stay free.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const REFUSED: [name: string, sql: string][] = [
   ["histogram_values", "SELECT * FROM histogram_values('dual', id)"],
   ["histogram", "SELECT * FROM histogram('dual', id)"],
   ["duckdb_table_sample", "SELECT * FROM duckdb_table_sample('dual')"],
   ["checkpoint", "SELECT * FROM checkpoint()"],
   ["force_checkpoint", "SELECT * FROM force_checkpoint()"],
   ["sleep_ms", "SELECT sleep_ms(1) AS x"],
   ["pg_sleep", "SELECT pg_sleep(0.001) AS x"],
];
const FREE = `SELECT histogram(id)::VARCHAR AS h, max(histogram) AS histogram,
   max(checkpoint) AS checkpoint, max(histogram_values)::VARCHAR AS histogram_values,
   'histogram_values (a)' AS duckdb_table_sample FROM 'data.csv'`;
const ROW = {
   h: "{1=1, 2=1}",
   histogram: "b",
   checkpoint: "y",
   histogram_values: "4",
   duckdb_table_sample: "histogram_values (a)",
};

describe("functions that SQL may not call on a DuckDB connection", () => {
   let server: SpawnedServer;
   const sources: { dir: string; cleanup: () => void }[] = [];
   const at = (suffix: string) =>
      `${server.baseUrl}/api/v0/environments/env${suffix}`;
   const post = async (suffix: string, body: unknown) => {
      const res = await fetch(at(suffix), {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      return { status: res.status, text: await res.text() };
   };

   beforeAll(async () => {
      const authored = (sql: string) =>
         `source: s is duckdb.sql("""${sql}""")\n`;
      const packages = [
         { name: "free", model: authored(FREE) },
         ...REFUSED.map(([name, sql]) => ({ name, model: authored(sql) })),
      ].map(({ name, model }) => {
         const source = writeSourcePackage(name, {
            "data.csv":
               "id,histogram,checkpoint,histogram_values\n1,a,x,3\n2,b,y,4\n",
            "m.malloy": model,
         });
         sources.push(source);
         return { name, location: source.dir };
      });
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [{ name: "env", packages }],
         },
      });
      await server.waitUntilServing();
   }, 120_000);

   afterAll(async () => {
      await server?.stop();
      for (const source of sources) source.cleanup();
   });

   it("are refused in raw SQL, by name", async () => {
      for (const [name, sqlStatement] of REFUSED) {
         const answer = await post(
            "/packages/free/connections/duckdb/sqlQuery",
            { sqlStatement },
         );
         expect(answer.status).toBe(400);
         expect(answer.text).toContain(`may not name '${name}'`);
      }
   });

   it("are refused in a model as it loads", async () => {
      const { loadErrors } = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors: { package?: string; message?: string }[] };
      for (const [name] of REFUSED) {
         expect(
            loadErrors.find((error) => error.package === name)?.message,
         ).toContain(`'${name}'`);
      }
   });

   it("leave the aggregate, a column and a text of the same words free", async () => {
      const raw = await post("/packages/free/connections/duckdb/sqlQuery", {
         sqlStatement: FREE,
      });
      expect(raw.status).toBe(200);
      expect(JSON.parse(JSON.parse(raw.text).data).rows[0]).toMatchObject(ROW);
      const model = await post("/packages/free/models/m.malloy/query", {
         query: "run: s -> { select: * }",
         compactJson: true,
      });
      expect(model.status).toBe(200);
      expect(JSON.parse(JSON.parse(model.text).result)[0]).toMatchObject(ROW);
   });
});
