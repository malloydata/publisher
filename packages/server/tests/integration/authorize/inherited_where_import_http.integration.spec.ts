// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source's inherited `where:` declared in a file the querying model imports
 * by name only. `turn_requests` (latency/turns.malloy) declares the `where:`;
 * `turn_facts` joins it; `agent_turns` is a query over `turn_facts`. The model
 * joined/turn_activity.malloy imports only `agent_turns`, so the declaring
 * source is not a name in that model. The filter binding guard must still
 * prove the `where:` and serve, on /query and on /compile alike.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath } from "url";
import { type RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ENV_NAME = "inherited-where-import-env";
const PKG = "inherited-where-import";
const MODEL = "joined/turn_activity.malloy";

describe("inherited where: declared in a file imported by name only (HTTP E2E)", () => {
   let env: (RestE2EEnv & { stop(): Promise<void> }) | null = null;
   let baseUrl: string;
   let fixtureDir = "";

   beforeAll(async () => {
      env = await startRestE2E();
      baseUrl = env.baseUrl;
      fixtureDir = fs.mkdtempSync(path.join(os.tmpdir(), "iwi-http-"));
      fs.cpSync(
         path.resolve(__dirname, "../../fixtures/inherited-where-import"),
         fixtureDir,
         { recursive: true },
      );
      const createRes = await fetch(`${baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({
            name: ENV_NAME,
            packages: [{ name: PKG, location: fixtureDir }],
            connections: [],
         }),
      });
      if (!createRes.ok) {
         throw new Error(
            `Failed to create test environment (${createRes.status}): ${await createRes.text()}`,
         );
      }
      const deadline = Date.now() + 30_000;
      while (Date.now() < deadline) {
         const res = await fetch(
            `${baseUrl}/api/v0/environments/${ENV_NAME}/packages/${PKG}`,
         );
         if (res.ok) break;
         await new Promise((r) => setTimeout(r, 250));
      }
   });

   afterAll(async () => {
      await fetch(`${baseUrl}/api/v0/environments/${ENV_NAME}`, {
         method: "DELETE",
      }).catch(() => {});
      await env?.stop();
      if (fixtureDir) fs.rmSync(fixtureDir, { recursive: true, force: true });
   });

   const post = (
      route: "query" | "compile",
      body: Record<string, unknown>,
      model = MODEL,
   ) =>
      fetch(
         `${baseUrl}/api/v0/environments/${ENV_NAME}/packages/${PKG}/models/${model}/${route}`,
         {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(body),
         },
      );

   const rowsOf = async (res: Response) => {
      const text = await res.text();
      expect({ status: res.status, text }).toMatchObject({ status: 200 });
      return JSON.parse(
         (JSON.parse(text) as { result: string }).result,
      ) as Record<string, unknown>[];
   };

   // The heartbeat row r3 fails turn_requests' where:, so every count is 2.
   it("/query serves the source as the model declares it", async () => {
      const rows = await rowsOf(
         await post("query", {
            query: "run: turn_activity -> { aggregate: n is count() }",
            compactJson: true,
         }),
      );
      expect(rows).toEqual([{ n: 2 }]);
   });

   it("/query serves an inline extend of the source, with the where: still applied", async () => {
      const rows = await rowsOf(
         await post("query", {
            query: "run: turn_activity extend { join_many: sp is tool_calls extend { dimension: p is request_payload } on sp.session_id = session_id } -> { aggregate: n is count(), c is sp.count() { where: sp.p is not null } }",
            compactJson: true,
         }),
      );
      expect(rows).toEqual([{ n: 2, c: 2 }]);
   });

   it("/query serves an inline extend of the imported query source", async () => {
      const rows = await rowsOf(
         await post("query", {
            query: "run: agent_turns extend { join_many: sp is tool_calls extend { dimension: p is request_payload } on sp.session_id = session_id } -> { aggregate: n is count(), c is sp.count() }",
            compactJson: true,
         }),
      );
      expect(rows).toEqual([{ n: 2, c: 2 }]);
   });

   it("/compile at scope append accepts what /query serves", async () => {
      const res = await post("compile", {
         source: "run: turn_activity -> { aggregate: n is count() }",
      });
      const text = await res.text();
      expect({ status: res.status, text }).toMatchObject({ status: 200 });
   });

   describe("a notebook path", () => {
      const NOTEBOOK = "joined/ACTIVITY.malloynb";
      const QUERY = "run: turn_activity -> { aggregate: calls }";

      it("/compile at scope append checks text against the notebook's cells, as /query runs it", async () => {
         const compiled = await post("compile", { source: QUERY }, NOTEBOOK);
         const text = await compiled.text();
         expect({ status: compiled.status, text }).toMatchObject({
            status: 200,
         });
         expect(JSON.parse(text)).toMatchObject({ status: "success" });
         const rows = await rowsOf(
            await post("query", { query: QUERY, compactJson: true }, NOTEBOOK),
         );
         expect(rows).toEqual([{ calls: 2 }]);
      });

      it("/compile at scope append reports a name the notebook does not define", async () => {
         const res = await post(
            "compile",
            { source: "run: turn_activity -> { aggregate: nope }" },
            NOTEBOOK,
         );
         const body = (await res.json()) as {
            status: string;
            problems?: { message: string }[];
            diagnostics?: { message: string }[];
         };
         expect(body.status).toBe("error");
         expect(JSON.stringify(body)).toContain("nope");
      });

      it("/compile at scope file still refuses a notebook, saying which scope to use", async () => {
         const res = await post(
            "compile",
            { source: QUERY, scope: "file" },
            NOTEBOOK,
         );
         expect(res.status).toBe(400);
         expect(await res.text()).toContain('use scope \\"append\\"');
      });
   });
});
