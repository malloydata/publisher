// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { contractFor } from "../../../src/test_helpers/contract_fixture";
import {
   type RecordedColumn,
   runNativeSchema,
} from "../../../src/test_helpers/host_manifest";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fsp from "fs/promises";
import os from "os";
import path from "path";
import { fileURLToPath } from "url";
import {
   deleteLeftoverEnvironment,
   RestE2EEnv,
   startRestE2E,
} from "../../harness/rest_e2e";
import { pollFor, TERMINAL_STATUSES, waitUntilOk } from "./polling";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PROJECT_NAME = "freshness-gate-project";
const PACKAGE_NAME = "persist-test";
const MODEL_PATH = "persist_test.malloy";
const API = `/api/v0/environments/${PROJECT_NAME}/packages/${PACKAGE_NAME}`;

/**
 * Covers the per-query freshness gate (persistence.md §9.3, §14 Phase B): a
 * query on a `#(materialize)` source uses its materialized table only while the
 * table is within its bound; otherwise it falls back per the source's
 * declared `fallback`. The declaration alone decides the window, fallback
 * and bound (here `freshness.window="1h" freshness.fallback="live"`, so a 2h
 * bound); the host's manifest gives only the table's `dataAsOf`.
 *
 *  - fresh                    → routes to the materialized table
 *  - past its window and within its bound (twice the window) → still serves
 *    the table, whatever its fallback (docs/inputs.md, §5)
 *  - past its bound + fallback live → serves live SQL (entry dropped)
 *  - a window, fallback (`fail` included) or max the host still sends → is
 *    ignored: the manifest binds, and the declaration decides
 *  - a table that crosses its bound → serves live on the NEXT query, with no
 *    rebind (proves per-query re-evaluation, not bind-time filtering)
 *
 * The manifest is bound once physically (auto-run builds the table), then a
 * manifest URI keyed by the source's real sourceEntityId routes served queries.
 * `executedSql()` is the routing evidence: it scans `order_summary` when routed
 * to the table, and `data/orders.csv` when serving live.
 */
// This spec's setup is slow enough to need a raised timeout, and it has to
// cover the `beforeAll` hook, not just the tests. `setDefaultTimeout` does
// both, and unlike the suite's `bun test --timeout` flag -- which only exists
// via the `test:integration` script -- it still holds when this file is run on
// its own.
setDefaultTimeout(120_000);

describe("Per-query freshness gate (E2E)", () => {
   let env: (RestE2EEnv & { stop(): Promise<void> }) | null = null;
   let baseUrl: string;
   let tmpDir: string;
   let sourceEntityId: string;
   let builtTypes: RecordedColumn[] = [];

   beforeAll(async () => {
      env = await startRestE2E();
      baseUrl = env.baseUrl;
      tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "freshness-gate-"));

      // The shared fixture, its source declaring the window and fallback
      // that alone decide its table's freshness.
      const fixtureDir = path.join(tmpDir, "persist-test");
      await fsp.cp(
         path.resolve(__dirname, "../../fixtures/persist-test"),
         fixtureDir,
         { recursive: true },
      );
      const modelFile = path.join(fixtureDir, MODEL_PATH);
      const model = await fsp.readFile(modelFile, "utf8");
      const declared = '#(materialize) name="order_summary"';
      expect(model).toContain(declared);
      await fsp.writeFile(
         modelFile,
         model.replace(
            declared,
            `${declared} freshness.window="1h" freshness.fallback="live"`,
         ),
      );
      await deleteLeftoverEnvironment(baseUrl, PROJECT_NAME);
      const createRes = await fetch(`${baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({
            name: PROJECT_NAME,
            packages: [{ name: PACKAGE_NAME, location: fixtureDir }],
            connections: [],
         }),
      });
      if (!createRes.ok) {
         throw new Error(
            `Failed to create test project (${createRes.status}): ${await createRes.text()}`,
         );
      }

      await waitUntilOk(`${baseUrl}${API}`, "Test package");

      // Physically build the persist source (auto-run self-assigns
      // physicalTableName = "order_summary"), then revert to live so the
      // manifest-URI bind is the only thing that can route the served query.
      await buildTableThenRevertToLive();
      sourceEntityId = await orderSummarySourceEntityId();
   });

   afterAll(async () => {
      if (baseUrl) {
         await fetch(`${baseUrl}/api/v0/environments/${PROJECT_NAME}`, {
            method: "DELETE",
         }).catch(() => {});
      }
      await env?.stop();
      await fsp.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
      env = null;
   });

   function url(p: string): string {
      return `${baseUrl}${API}${p}`;
   }

   // A test that fails before its own revertToLive() must not leave its
   // manifest bound for the next one (a bound package refuses a local run).
   afterEach(async () => {
      if (baseUrl) await revertToLive();
   });

   const ROUTING_QUERY = "run: order_summary -> { aggregate: c is count() }";

   /** The SQL the served query actually compiled to (routing evidence). */
   async function executedSql(): Promise<string> {
      const res = await fetch(`${baseUrl}${API}/models/${MODEL_PATH}/query`, {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ query: ROUTING_QUERY }),
      });
      expect(res.status).toBe(200);
      const body = (await res.json()) as { result: string };
      return (JSON.parse(body.result) as { sql: string }).sql;
   }

   async function orderSummarySourceEntityId(): Promise<string> {
      const res = await fetch(url("/build-plan"));
      expect(res.status).toBe(200);
      const plan = (await res.json()) as {
         sources?: Record<string, { sourceEntityId?: string }>;
      };
      const sources = plan.sources ?? {};
      const id = Object.values(sources)[0]?.sourceEntityId;
      expect(typeof id).toBe("string");
      return id as string;
   }

   async function pollUntilTerminal(
      id: string,
      timeoutMs = 90_000,
   ): Promise<Record<string, unknown>> {
      return pollFor(
         async () => {
            const res = await fetch(url(`/materializations/${id}`));
            expect(res.status).toBe(200);
            return (await res.json()) as Record<string, unknown>;
         },
         (data) => TERMINAL_STATUSES.includes(data.status as string),
         `Materialization ${id} did not reach a terminal state`,
         timeoutMs,
      );
   }

   async function buildTableThenRevertToLive(): Promise<void> {
      const createRes = await fetch(url("/materializations"), {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({}),
      });
      expect(createRes.status).toBe(201);
      const { id } = (await createRes.json()) as { id: string };
      const built = await pollUntilTerminal(id);
      expect(built.status).toBe("MANIFEST_FILE_READY");
      // What the build reported of its table, for each manifest a test binds,
      // as a host copies it (host_manifest.ts).
      builtTypes = runNativeSchema(built);
      await fetch(url("?reload=true"));
      await fetch(url(`/materializations/${id}`), { method: "DELETE" });
   }

   /**
    * Write a CP-shaped manifest carrying the table's `dataAsOf`, and any
    * freshness fields a host still sends (`sent`), which are ignored.
    */
   async function writeFreshnessManifest(opts: {
      dataAsOf: string;
      sent?: Record<string, unknown>;
   }): Promise<string> {
      const file = path.join(
         tmpDir,
         `freshness-${Date.now()}-${Math.random()}.json`,
      );
      await fsp.writeFile(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [sourceEntityId]: {
                  sourceEntityId,
                  sourceName: "order_summary",
                  physicalTableName: "order_summary",
                  connectionName: "duckdb",
                  nativeSchema: builtTypes,
                  contract: contractFor(builtTypes),
                  dataAsOf: opts.dataAsOf,
                  ...opts.sent,
               },
            },
         }),
         "utf8",
      );
      return file;
   }

   async function bind(manifestFile: string): Promise<void> {
      const patchRes = await fetch(url(""), {
         method: "PATCH",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({
            name: PACKAGE_NAME,
            manifestLocation: manifestFile,
         }),
      });
      expect(patchRes.status).toBe(200);
      const patched = (await (await fetch(url("/status"))).json()) as Record<
         string,
         unknown
      >;
      // The bind is recorded regardless of per-query freshness — freshness is
      // evaluated per query, not at bind.
      expect(patched.manifestBindingStatus).toBe("bound");
      expect(patched.manifestEntryCount).toBe(1);
   }

   async function revertToLive(): Promise<void> {
      await fetch(url(""), {
         method: "PATCH",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ name: PACKAGE_NAME, manifestLocation: null }),
      });
      await fetch(url("?reload=true"));
   }

   it(
      "routes a fresh entry to the materialized table",
      async () => {
         const manifestFile = await writeFreshnessManifest({
            dataAsOf: new Date().toISOString(),
         });
         await bind(manifestFile);

         const routed = await executedSql();
         expect(routed).not.toContain("data/orders.csv");
         expect(routed).toContain("order_summary");

         await revertToLive();
      },
      { timeout: 120_000 },
   );

   it(
      "serves live for an entry past its bound with fallback live",
      async () => {
         const manifestFile = await writeFreshnessManifest({
            // 3h old against a 1h window: past its 2h default bound.
            dataAsOf: new Date(Date.now() - 3 * 3600_000).toISOString(),
         });
         await bind(manifestFile);

         const served = await executedSql();
         expect(served).toContain("data/orders.csv");

         await revertToLive();
      },
      { timeout: 120_000 },
   );

   it(
      "serves the stale table past its window and within its bound, under live",
      async () => {
         const manifestFile = await writeFreshnessManifest({
            // 90 min old against a 1h window: stale, within its 2h bound.
            dataAsOf: new Date(Date.now() - 5400_000).toISOString(),
         });
         await bind(manifestFile);

         const served = await executedSql();
         expect(served).not.toContain("data/orders.csv");
         expect(served).toContain("order_summary");

         await revertToLive();
      },
      { timeout: 120_000 },
   );

   it(
      "binds a manifest whose entry still carries a host's window, fallback and max, and holds the table to the declaration alone",
      async () => {
         const manifestFile = await writeFreshnessManifest({
            // 90 min old: within the declared 2h bound, past every bound the
            // host's fields would have given (a 1m window or max), and the
            // retired `fail`, once refused, is not read either.
            dataAsOf: new Date(Date.now() - 5400_000).toISOString(),
            sent: {
               freshnessWindowSeconds: 60,
               freshnessMaxSeconds: 60,
               freshnessFallback: "fail",
            },
         });
         await bind(manifestFile);

         const served = await executedSql();
         expect(served).not.toContain("data/orders.csv");
         expect(served).toContain("order_summary");

         await revertToLive();
      },
      { timeout: 120_000 },
   );

   it(
      "serves live once a table crosses its bound (twice its window), with no rebind",
      async () => {
         // Anchored so the declared 2h bound passes 10s from now.
         const untilBoundMs = 10_000;
         const bound = Date.now() + untilBoundMs;
         const manifestFile = await writeFreshnessManifest({
            dataAsOf: new Date(bound - 2 * 3600_000).toISOString(),
         });
         await bind(manifestFile);

         // While inside the bound, the served query routes to the table.
         expect(Date.now()).toBeLessThan(bound);
         const fresh = await executedSql();
         expect(fresh).not.toContain("data/orders.csv");
         expect(fresh).toContain("order_summary");

         // Once the bound elapses a query re-evaluates freshness and serves
         // live — no rebind, no reload. Polled rather than slept: the flip is
         // the condition, and it must not come before the bound has passed.
         await pollFor(
            executedSql,
            (sql) => sql.includes("data/orders.csv"),
            "the served query never fell back to live after its bound",
            untilBoundMs + 30_000,
            500,
         );
         expect(Date.now()).toBeGreaterThanOrEqual(bound);

         await revertToLive();
      },
      { timeout: 120_000 },
   );
});
