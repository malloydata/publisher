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
 * query on a `#@ persist` source uses its materialized table only while the
 * table is within its declared freshness window; otherwise it falls back per the
 * entry's declared `fallback`.
 *
 *  - fresh (or un-gated)      → routes to the materialized table
 *  - past its window and within its bound (twice the window) → still serves
 *    the table, whatever its fallback (docs/inputs.md, §5)
 *  - past its bound + fallback live → serves live SQL (entry dropped)
 *  - fallback fail (retired)  → the manifest is refused (422 MANIFEST_UNAVAILABLE)
 *  - a fresh entry that crosses its bound → serves live on the NEXT query,
 *    with no rebind (proves per-query re-evaluation, not bind-time filtering)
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

      const fixtureDir = path.resolve(__dirname, "../../fixtures/persist-test");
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

   /** Write a CP-shaped manifest carrying the freshness fields. */
   async function writeFreshnessManifest(opts: {
      dataAsOf: string;
      freshnessWindowSeconds: number;
      /** `fail` is retired; written only to prove it is refused. */
      freshnessFallback: "live" | "refuse" | "stale_ok" | "fail";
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
                  freshnessWindowSeconds: opts.freshnessWindowSeconds,
                  freshnessFallback: opts.freshnessFallback,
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
            freshnessWindowSeconds: 86_400, // 1 day — comfortably fresh
            freshnessFallback: "live",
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
            freshnessWindowSeconds: 3600,
            freshnessFallback: "live",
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
            freshnessWindowSeconds: 3600,
            freshnessFallback: "live",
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
      "refuses a manifest whose entry carries the retired fallback fail, binding nothing of it",
      async () => {
         const manifestFile = await writeFreshnessManifest({
            dataAsOf: new Date(Date.now() - 7200_000).toISOString(),
            freshnessWindowSeconds: 3600,
            freshnessFallback: "fail",
         });
         const patchRes = await fetch(url(""), {
            method: "PATCH",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
               name: PACKAGE_NAME,
               manifestLocation: manifestFile,
            }),
         });
         expect(patchRes.status).toBe(422);
         const body = (await patchRes.json()) as {
            reason?: string;
            message?: string;
         };
         expect(body.reason).toBe("MANIFEST_UNAVAILABLE");
         expect(body.message).toContain('freshnessFallback is "fail"');
         // Nothing of it was applied: the query still answers live.
         expect(await executedSql()).toContain("data/orders.csv");

         await revertToLive();
      },
      { timeout: 120_000 },
   );

   it(
      "serves live once a fresh entry crosses its bound (twice its window), with no rebind",
      async () => {
         const windowSeconds = 10;
         const anchor = Date.now();
         const manifestFile = await writeFreshnessManifest({
            dataAsOf: new Date(anchor).toISOString(),
            freshnessWindowSeconds: windowSeconds,
            freshnessFallback: "live",
         });
         await bind(manifestFile);

         // While inside the window, the served query routes to the table.
         expect(Date.now() - anchor).toBeLessThan(windowSeconds * 1000);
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
            2 * windowSeconds * 1000 + 30_000,
            500,
         );
         expect(Date.now() - anchor).toBeGreaterThanOrEqual(
            2 * windowSeconds * 1000,
         );

         await revertToLive();
      },
      { timeout: 120_000 },
   );
});
