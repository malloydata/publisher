// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/* eslint-disable @typescript-eslint/no-explicit-any -- JSON read off the wire, checked by the expectations */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import net from "net";
import os from "os";
import path from "path";
import { escapeSQL } from "../duckdb/duckdb_session_setup";

// Data runs on a serving server, end to end (T2): a real Publisher process
// serves the tested-shop example over a DuckDB "warehouse" holding one
// duplicate order, and a run over REST finds it. The latest results, the
// package's warnings and get_context then carry it, as counts and names,
// never the duplicated value; run_tests over MCP runs no system test.

const SERVER_DIR = path.resolve(import.meta.dir, "../../..");
const EXAMPLE = path.resolve(SERVER_DIR, "../../examples/tested-shop");
const FIXTURES = path.join(EXAMPLE, "tests/fixtures/small_shop");
const BASE = "/api/v0/environments/shop/packages/tested-shop";
const BYPASS_SECRET = "e2e-bypass-secret";

let root: string;
let proc: ReturnType<typeof Bun.spawn> | undefined;
let rest: string;
let firstRunId = "";
let mcp: string;
let stderr = "";
let stdout = "";

async function freePort(): Promise<number> {
   return new Promise((resolve, reject) => {
      const server = net.createServer();
      server.listen(0, "127.0.0.1", () => {
         const { port } = server.address() as net.AddressInfo;
         server.close(() => resolve(port));
      });
      server.on("error", reject);
   });
}

/**
 * The warehouse: the fixture set's rows, plus a second order 1. Written by a
 * process of its own, so its DuckDB lock is gone before the server opens it.
 */
async function writeWarehouse(file: string): Promise<void> {
   // Each statement is built here, then written into the script as a JSON
   // string, so a Windows path's backslashes reach DuckDB as written.
   const csv = (name: string) => escapeSQL(path.join(FIXTURES, name));
   const statements = [
      `CREATE TABLE customers AS SELECT * FROM read_csv('${csv("shop.customers.csv")}', header=true)`,
      `CREATE TABLE orders AS SELECT * FROM read_csv('${csv("shop.orders.csv")}', header=true)`,
      "INSERT INTO orders SELECT * FROM orders WHERE order_id = 1",
   ];
   const script = `
      import { DuckDBConnection } from "@malloydata/db-duckdb";
      const db = new DuckDBConnection("warehouse", ${JSON.stringify(file)});
      for (const sql of ${JSON.stringify(statements)}) await db.runSQL(sql);
      await db.close();
      process.exit(0);
   `;
   const writer = Bun.spawn([process.execPath, "-e", script], {
      cwd: SERVER_DIR,
      stdout: "ignore",
      stderr: "pipe",
   });
   const [code, err] = await Promise.all([
      writer.exited,
      new Response(writer.stderr).text(),
   ]);
   if (code !== 0) throw new Error(`the warehouse did not write: ${err}`);
}

async function json(url: string, init?: RequestInit) {
   const res = await fetch(url, {
      ...init,
      headers: { "content-type": "application/json", ...init?.headers },
   });
   return { status: res.status, body: (await res.json()) as any };
}

async function mcpCall(name: string, args: Record<string, unknown>) {
   const res = await fetch(`${mcp}/mcp`, {
      method: "POST",
      headers: {
         "content-type": "application/json",
         accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
         jsonrpc: "2.0",
         id: 1,
         method: "tools/call",
         params: { name, arguments: args },
      }),
   });
   const text = await res.text();
   const data = text.startsWith("{")
      ? text
      : (text
           .split("\n")
           .find((l) => l.startsWith("data: "))
           ?.slice(6) ?? "{}");
   const reply = JSON.parse(data) as any;
   const content = reply.result?.content ?? [];
   const resource = content.find((c: any) => c.type === "resource");
   return JSON.parse(
      resource?.resource?.text ?? content[0]?.text ?? "{}",
   ) as any;
}

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-test-runs-e2e-"));
   const envDir = path.join(root, "publisher_data", "shop");
   fs.mkdirSync(envDir, { recursive: true });
   const warehouse = path.join(envDir, "warehouse.duckdb");
   await writeWarehouse(warehouse);
   // The example, plus one test that runs as the system on a gated source:
   // the case the bypass rules are about. The example's own gated test runs
   // as an analyst, which needs no bypass.
   const pkg = path.join(root, "tested-shop");
   fs.cpSync(EXAMPLE, pkg, { recursive: true });
   fs.appendFileSync(
      path.join(pkg, "models", "orders.malloy"),
      "\n#(test) rows.min=1\n#(test) rows.max=1 name=\"gated_orders.too_many\" severity=warn\n#(authorize) 'analyst' = $ROLE\nsource: gated_orders is orders extend {}\n",
   );
   const config = path.join(root, "publisher.config.json");
   fs.writeFileSync(
      config,
      JSON.stringify({
         environments: [
            {
               name: "shop",
               packages: [{ name: "tested-shop", location: pkg }],
               connections: [
                  {
                     name: "shop",
                     type: "duckdb",
                     duckdbConnection: {
                        setupSQL: `ATTACH '${escapeSQL(warehouse)}' AS warehouse (READ_ONLY); USE warehouse;`,
                     },
                  },
               ],
            },
         ],
      }),
   );
   const port = await freePort();
   const mcpPort = await freePort();
   rest = `http://127.0.0.1:${port}`;
   mcp = `http://127.0.0.1:${mcpPort}`;
   proc = Bun.spawn(
      [
         process.execPath,
         "src/boot/server.ts",
         "--port",
         String(port),
         "--mcp-port",
         String(mcpPort),
         "--host",
         "127.0.0.1",
      ],
      {
         cwd: SERVER_DIR,
         env: {
            ...process.env,
            PUBLISHER_ROOT: root,
            PUBLISHER_CONFIG: config,
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            PUBLISHER_AUTHORIZE_BYPASS_SECRET: BYPASS_SECRET,
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
         },
         stdout: "pipe",
         stderr: "pipe",
      },
   );
   void (async () => {
      const out = (proc.stdout as ReadableStream<Uint8Array>).getReader();
      const text = new TextDecoder();
      for (;;) {
         const { value, done } = await out.read();
         if (done) break;
         stdout += text.decode(value);
      }
   })();
   const reader = (proc.stderr as ReadableStream<Uint8Array>).getReader();
   const decoder = new TextDecoder();
   const deadline = Date.now() + 90_000;
   while (!stderr.includes("PUBLISHER_READY")) {
      if (Date.now() > deadline || stderr.includes("PUBLISHER_INIT_FAILED"))
         throw new Error(`the server did not start:\n${stderr}`);
      const { value, done } = await reader.read();
      if (done) throw new Error(`the server exited:\n${stderr}`);
      stderr += decoder.decode(value);
   }
   // Keep draining, so the pipe never blocks the server.
   void (async () => {
      for (;;) {
         const { done } = await reader.read();
         if (done) break;
      }
   })();
}, 120_000);

afterAll(async () => {
   proc?.kill();
   await proc?.exited;
   fs.rmSync(root, { recursive: true, force: true });
});

async function finished(runId: string, headers: Record<string, string> = {}) {
   for (let i = 0; i < 120; i++) {
      const { body } = await json(`${rest}${BASE}/test-runs/${runId}`, {
         headers,
      });
      if (body.status !== "running") return body;
      await Bun.sleep(250);
   }
   throw new Error("the run did not finish");
}

describe("data runs on a serving server (e2e)", () => {
   it("runs a package version's data tests over REST and finds the duplicate order", async () => {
      // The data-management bypass a system test runs through (D6).
      const started = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         headers: { "x-publisher-bypass-authorize": BYPASS_SECRET },
         body: JSON.stringify({ seed: 3 }),
      });
      if (started.status !== 201)
         console.error(JSON.stringify(started.body), stderr.slice(-4000));
      expect(started.status).toBe(201);
      expect(started.body).toMatchObject({
         status: "running",
         versionId: "1.0.0",
         surface: "rest",
         seed: 3,
      });
      firstRunId = started.body.id;
      const run = await finished(started.body.id, {
         "x-publisher-bypass-authorize": BYPASS_SECRET,
      });
      expect(run.status).toBe("completed");
      expect(run.passed).toBe(false);
      expect(run.completedAt).toBeDefined();
      expect(run.recorded).toBe(true);
      // A server loads no test file, so orders.test.malloy's tests run only
      // in CI and the CLI, and the run says so rather than leaving them out.
      expect(run.problems).toContainEqual(
         expect.objectContaining({
            code: "test-file-not-run",
            severity: "warn",
            model: "orders.test.malloy",
         }),
      );
      const byName = Object.fromEntries(
         run.results.map((r: any) => [r.name, r]),
      );
      expect(byName["orders.unique"]).toMatchObject({
         status: "failed",
         code: "test-failed",
         failures: 1,
         severity: "error",
         audience: "readers",
         message: "failed: 1 failing row, 0 allowed",
      });
      // The real data is months old: recency fails, as the warning the
      // package's override makes it.
      expect(byName["orders.recency"]).toMatchObject({
         status: "failed",
         severity: "warn",
         audience: "maintainers",
      });
      expect(byName["orders.region_code.not_null"].status).toBe("passed");
      // A gated source: read as an analyst, and as the system through the
      // bypass the request presented.
      expect(byName["governed_orders.rows"].status).toBe("passed");
      expect(byName["gated_orders.rows"].status).toBe("passed");
      // Its starter reads a gated source's counts: it held the bypass.
      expect(byName["gated_orders.too_many"]).toMatchObject({
         status: "failed",
         measure: "value",
      });
      expect(byName["gated_orders.too_many"].actual).toBeDefined();
      expect(byName["gated_orders.too_many"].withheld).toBeUndefined();
      expect(byName["customers.unique"].status).toBe("passed");
      // Query tests are fixture tests: a data run does not run them.
      expect(byName["gross_revenue"]).toBeUndefined();
      // Every query the run issued is on the access record, as the run's.
      await Bun.sleep(200);
      const logs = stdout + stderr;
      const records = logs
         .split("\n")
         .filter((l) => l.includes("Access record") && l.includes(run.id));
      expect(records.length).toBeGreaterThan(0);
      expect(records.some((l) => l.includes("bypassed"))).toBe(true);
   }, 60_000);

   it("keeps the latest result of each test, with no row value in it", async () => {
      const { status, body } = await json(`${rest}${BASE}/test-results`);
      expect(status).toBe(200);
      expect(body.versionId).toBe("1.0.0");
      const unique = body.results.find((r: any) => r.name === "orders.unique");
      expect(unique).toMatchObject({ status: "failed", failures: 1 });
      expect(unique.detail).toBeUndefined();
      expect(unique.affects.length).toBeGreaterThan(0);
      // Absent, never null.
      expect(Object.values(unique)).not.toContain(null);
      // A gated source's counts go to the bypass only (D6).
      const gated = body.results.find(
         (r: any) => r.name === "gated_orders.too_many",
      );
      expect(gated).toMatchObject({ status: "failed", withheld: true });
      expect(gated.actual).toBeUndefined();
      expect(gated.failures).toBeUndefined();
      const withBypass = await json(`${rest}${BASE}/test-results`, {
         headers: { "x-publisher-bypass-authorize": BYPASS_SECRET },
      });
      const shown = withBypass.body.results.find(
         (r: any) => r.name === "gated_orders.too_many",
      );
      expect(shown.withheld).toBeUndefined();
      expect(shown.actual).toBeDefined();
   });

   it("reports the failures as package warnings, every audience", async () => {
      const { body } = await json(`${rest}${BASE}`);
      const tests = (body.warnings ?? []).filter((w: any) =>
         String(w.code).startsWith("test-"),
      );
      // In test-name order: gated_orders.too_many, orders.recency, then
      // orders.unique.
      expect(tests.map((w: any) => [w.code, w.subject, w.severity])).toEqual([
         ["test-failed", "gated_orders", "warn"],
         ["test-failed", "orders", "warn"],
         ["test-failed", "orders", "error"],
      ]);
      // A warning has no reader to judge: a gated source's count is left out.
      expect(tests[0].message).toBe(
         "Test gated_orders.too_many failed: the row count is outside its bounds",
      );
      expect(tests[2].message).toContain("orders.unique failed");
      expect(tests[2].message).toContain("An order is one row");
      // A warning carries counts, never the duplicated order's values.
      expect(JSON.stringify(tests)).not.toContain("120");
   });

   it("tells get_context's readers about the reader-facing failure only", async () => {
      const reply = await mcpCall("get_context", {
         environment: "shop",
         scopes: [{ environment: "shop", package: "tested-shop" }],
      });
      const notes = (reply.warnings ?? []).filter((w: string) =>
         w.startsWith("Data test"),
      );
      expect(notes).toHaveLength(1);
      expect(notes[0]).toContain("Data test orders.unique failed");
      expect(notes[0]).toContain("may be wrong");
      expect(notes.join(" ")).not.toContain("recency");
   }, 30_000);

   it("runs a system test on a gated source only with the bypass, as any query", async () => {
      const started = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         body: JSON.stringify({ select: ["gated_orders.*"] }),
      });
      const run = await finished(started.body.id);
      run.results.sort((a: any, b: any) => a.name.localeCompare(b.name));
      expect(run.results).toEqual([
         expect.objectContaining({
            name: "gated_orders.rows",
            status: "not_run",
            reason: "no_bypass",
            message: "did not run (no_bypass)",
         }),
         expect.objectContaining({
            name: "gated_orders.too_many",
            status: "not_run",
            reason: "no_bypass",
         }),
      ]);
      expect(run.results[0].detail).toContain(
         "send the x-publisher-bypass-authorize header",
      );
      expect(run.results[0].reasonCode).toBeUndefined();
      // A run with less than the bypass does not replace what readers see.
      expect(run.recorded).toBe(false);
      const latest = await json(`${rest}${BASE}/test-results`);
      expect(
         latest.body.results.find((r: any) => r.name === "gated_orders.rows"),
      ).toMatchObject({ status: "passed" });
   }, 60_000);

   it("never hands a request's givens to a system test (D6)", async () => {
      // ROLE=analyst passes gated_orders' lock: a system test that read the
      // request's givens would run on it without the bypass.
      const started = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         body: JSON.stringify({
            select: ["gated_orders.rows"],
            givens: { ROLE: "analyst" },
         }),
      });
      expect(started.status).toBe(201);
      const run = await finished(started.body.id);
      expect(run.results).toEqual([
         expect.objectContaining({
            name: "gated_orders.rows",
            status: "not_run",
            reason: "no_bypass",
         }),
      ]);
   }, 60_000);

   it("takes the version in the body, refuses unknown keys and an empty selection", async () => {
      const unknown = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         body: JSON.stringify({ selct: ["orders.*"] }),
      });
      expect(unknown.status).toBe(400);
      const missing = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         body: JSON.stringify({ versionId: "9.9.9" }),
      });
      expect(missing.status).toBe(404);
      const started = await json(`${rest}${BASE}/test-runs`, {
         method: "POST",
         body: JSON.stringify({ versionId: "1.0.0", select: ["tags:x"] }),
      });
      expect(started.status).toBe(201);
      expect(started.body.versionId).toBe("1.0.0");
      const run = await finished(started.body.id);
      expect(run).toMatchObject({ status: "completed", passed: false });
      expect(run.problems).toContainEqual(
         expect.objectContaining({
            code: "test-selection-empty",
            severity: "error",
         }),
      );
   }, 60_000);

   it("lists the runs, newest first, filtered by status", async () => {
      const all = await json(`${rest}${BASE}/test-runs?limit=2`);
      expect(all.status).toBe(200);
      expect(all.body).toHaveLength(2);
      expect(all.body[0].results).toBeUndefined();
      expect(all.body[0].startedAt >= all.body[1].startedAt).toBe(true);
      const done = await json(`${rest}${BASE}/test-runs?status=completed`);
      expect(done.body.length).toBeGreaterThan(2);
      expect(done.body.every((r: any) => r.status === "completed")).toBe(true);
      const bad = await json(`${rest}${BASE}/test-runs?status=passed`);
      expect(bad.status).toBe(400);
   });

   it("shows a bypass run's detail only to a reader presenting the bypass", async () => {
      const withBypass = await json(`${rest}${BASE}/test-runs/${firstRunId}`, {
         headers: { "x-publisher-bypass-authorize": BYPASS_SECRET },
      });
      const without = await json(`${rest}${BASE}/test-runs/${firstRunId}`);
      const detailOf = (body: any) =>
         body.results.filter((r: any) => r.detail !== undefined).length;
      expect(detailOf(withBypass.body)).toBeGreaterThan(0);
      expect(detailOf(without.body)).toBe(0);
      expect(without.body.results).toHaveLength(withBypass.body.results.length);
      const gated = without.body.results.find(
         (r: any) => r.name === "gated_orders.too_many",
      );
      expect(gated.withheld).toBe(true);
      expect(gated.actual).toBeUndefined();
   }, 60_000);

   it("runs MCP's tests with no bypass: an ungated source's run, a gated one's refused", async () => {
      const reply = await mcpCall("run_tests", {
         environmentName: "shop",
         packageName: "tested-shop",
         select: ["orders.unique", "gated_orders.rows"],
      });
      expect(reply).toMatchObject({ status: "completed", passed: false });
      expect(typeof reply.id).toBe("string");
      const byName = Object.fromEntries(
         reply.results.map((r: any) => [r.name, r]),
      );
      expect(byName["orders.unique"]).toMatchObject({
         status: "failed",
         failures: 1,
      });
      expect(byName["gated_orders.rows"]).toMatchObject({
         status: "not_run",
         reason: "no_bypass",
         message: "did not run (no_bypass)",
      });
      // MCP replies carry the shared record only.
      expect(byName["gated_orders.rows"].detail).toBeUndefined();
      // A problem is an object, as REST serves it.
      expect(reply.problems).toContainEqual(
         expect.objectContaining({
            code: "test-file-not-run",
            severity: "warn",
         }),
      );
      // runId reads a run; it does not take a new run's arguments.
      const refused = await mcpCall("run_tests", {
         environmentName: "shop",
         packageName: "tested-shop",
         runId: reply.id,
         select: ["orders.unique"],
      });
      expect(JSON.stringify(refused)).toContain(
         "runId reads a run already started",
      );
   }, 60_000);
});
