// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { contractFor } from "../../../src/test_helpers/contract_fixture";
import {
   type RecordedColumn,
   runNativeSchema,
} from "../../../src/test_helpers/host_manifest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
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

const PROJECT_NAME = "manifest-bind-project";
const PACKAGE_NAME = "persist-test";
const MODEL_PATH = "persist_test.malloy";
const API = `/api/v0/environments/${PROJECT_NAME}/packages/${PACKAGE_NAME}`;

/**
 * Covers the publisher's manifestLocation plumbing: create/update accepts a
 * manifest URI, it is persisted to publisher.json (so it survives a reload),
 * the package loader fetches + binds it through the existing reloadAllModels
 * primitive on every (re)load, a PATCH naming an unreachable manifest is
 * refused with 500 and leaves the package as it was, and clearing it reverts.
 *
 * The build-time rewrite of upstream persist references to physical tables is
 * Malloy's reloadAllModels behavior, exercised by the materialization lifecycle
 * spec; here we assert the publisher-owned fetch/persist/bind wiring.
 */
describe("Manifest binding via Package.manifestLocation (E2E)", () => {
   let env: (RestE2EEnv & { stop(): Promise<void> }) | null = null;
   let baseUrl: string;
   let tmpDir: string;

   beforeAll(async () => {
      env = await startRestE2E();
      baseUrl = env.baseUrl;
      tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "manifest-bind-"));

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

   // These tests share one package and run serially, so a failed assertion would
   // otherwise leak its binding into the next one and fail it for the wrong
   // reason — the failed-rebind case deliberately ends in `bind_failed`. Revert
   // to live after every test, unconditionally, and without assertions of its own
   // so a cleanup failure cannot mask the real one.
   afterEach(async () => {
      if (!baseUrl) return;
      await fetch(url(""), {
         method: "PATCH",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ name: PACKAGE_NAME, manifestLocation: null }),
      }).catch(() => {});
      await fetch(url("?reload=true")).catch(() => {});
   });

   async function getPackage(reload = false): Promise<Record<string, unknown>> {
      const res = await fetch(url(reload ? "?reload=true" : ""));
      expect(res.status).toBe(200);
      return withServingState((await res.json()) as Record<string, unknown>);
   }

   /** `pkg` with the package's serving state (`…/status`), where the binding fields are read. */
   async function withServingState(
      pkg: Record<string, unknown>,
   ): Promise<Record<string, unknown>> {
      const res = await fetch(url("/status"));
      expect(res.status).toBe(200);
      return { ...pkg, ...((await res.json()) as Record<string, unknown>) };
   }

   async function patchPackage(
      body: Record<string, unknown>,
   ): Promise<Response> {
      return fetch(url(""), {
         method: "PATCH",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ name: PACKAGE_NAME, ...body }),
      });
   }

   const ROUTING_QUERY = "run: order_summary -> { aggregate: c is count() }";

   async function queryOrderSummaryStatus(): Promise<number> {
      const res = await fetch(`${baseUrl}${API}/models/${MODEL_PATH}/query`, {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify({ query: ROUTING_QUERY }),
      });
      return res.status;
   }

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

   /** Read the package's build plan and return the persist source's real sourceEntityId. */
   async function orderSummarySourceEntityId(): Promise<string> {
      const res = await fetch(url("/build-plan"));
      expect(res.status).toBe(200);
      const plan = (await res.json()) as {
         sources?: Record<string, { sourceEntityId?: string }>;
      };
      const sources = plan.sources ?? {};
      const sourceEntityId = Object.values(sources)[0]?.sourceEntityId;
      expect(typeof sourceEntityId).toBe("string");
      return sourceEntityId as string;
   }

   /** Poll a materialization until it reaches a terminal state. */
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

   /**
    * Build + physicalise the persist source (auto-run self-assigns
    * physicalTableName = "order_summary" from `#(materialize) name=...`) so a
    * `SELECT * FROM order_summary` is actually queryable, then revert the
    * package to live (unbound) — keeping the table — so a subsequent
    * manifest-URI bind is what routes the served query.
    */
   /** The column types the build reported for `order_summary`. */
   let builtTypes: RecordedColumn[] = [];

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
      // Revert to live: drop the auto-load binding but leave the built table.
      await fetch(url("?reload=true"));
      // Retire the run record so it doesn't hold the per-package active slot.
      await fetch(url(`/materializations/${id}`), { method: "DELETE" });
   }

   /** Write a manifest file keyed by the persist source's real sourceEntityId. */
   async function writeRoutingManifest(
      sourceEntityId: string,
      physicalTableName: string,
   ): Promise<string> {
      const file = path.join(tmpDir, `routing-manifest-${Date.now()}.json`);
      await fsp.writeFile(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [sourceEntityId]: {
                  sourceEntityId,
                  sourceName: "order_summary",
                  physicalTableName,
                  connectionName: "duckdb",
                  nativeSchema: builtTypes,
                  contract: contractFor(builtTypes),
               },
            },
         }),
         "utf8",
      );
      return file;
   }

   async function writeManifest(): Promise<string> {
      const file = path.join(tmpDir, `manifest-${Date.now()}.json`);
      await fsp.writeFile(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               build123: {
                  sourceEntityId: "build123",
                  sourceName: "order_summary",
                  physicalTableName: "main.order_summary_mz",
                  connectionName: "duckdb",
                  nativeSchema: builtTypes,
                  contract: contractFor(builtTypes),
               },
            },
         }),
         "utf8",
      );
      return file;
   }

   it("starts with no manifestLocation and serves live", async () => {
      expect((await getPackage()).manifestLocation ?? null).toBeNull();
      expect(await queryOrderSummaryStatus()).toBe(200);
   });

   it(
      "accepts, persists, reloads, and clears a manifestLocation",
      async () => {
         const manifestFile = await writeManifest();

         // Accept on update; the response echoes the bound location and the
         // server-computed binding observability fields (surfaced on /status so
         // the control plane can confirm the worker actually bound the manifest).
         const patchRes = await patchPackage({
            manifestLocation: manifestFile,
         });
         expect(patchRes.status).toBe(200);
         const patched = await withServingState(await patchRes.json());
         expect(patched.manifestLocation).toBe(manifestFile);
         expect(patched.manifestBindingStatus).toBe("bound");
         expect(patched.manifestEntryCount).toBe(1);
         expect(patched.boundManifestUri).toBe(manifestFile);

         // In-memory metadata reflects it; binding did not break serving.
         const bound = await getPackage();
         expect(bound.manifestLocation).toBe(manifestFile);
         expect(bound.manifestBindingStatus).toBe("bound");
         expect(bound.manifestEntryCount).toBe(1);
         expect(await queryOrderSummaryStatus()).toBe(200);

         // Persisted to publisher.json: a reload re-reads and re-binds it.
         expect((await getPackage(true)).manifestLocation).toBe(manifestFile);
         expect(await queryOrderSummaryStatus()).toBe(200);

         // Clearing reverts to live (unbound) and survives a reload.
         const clearRes = await patchPackage({ manifestLocation: null });
         expect(clearRes.status).toBe(200);
         const cleared = await withServingState(await clearRes.json());
         expect(cleared.manifestLocation ?? null).toBeNull();
         expect(cleared.manifestBindingStatus).toBe("unbound");
         expect(cleared.manifestEntryCount).toBe(0);
         expect(cleared.boundManifestUri ?? null).toBeNull();
         expect((await getPackage(true)).manifestLocation ?? null).toBeNull();
         expect(await queryOrderSummaryStatus()).toBe(200);
      },
      { timeout: 60_000 },
   );

   it(
      "routes served queries to the materialized table after a manifest-URI bind",
      async () => {
         // Start from live so the baseline recomputes from the base CSV.
         await getPackage(true);
         expect(await executedSql()).toContain("data/orders.csv");

         // Physically build the persist source, then revert to live (keeping
         // the table) so the manifest-URI bind below is the only thing that
         // could route the served query.
         await buildTableThenRevertToLive();
         expect(await executedSql()).toContain("data/orders.csv");

         // Bind the CP-shaped manifest via manifestLocation, keyed by the
         // source's REAL sourceEntityId (the value Malloy recomputes at serve
         // time to resolve the persist reference). Anything else silently misses.
         const sourceEntityId = await orderSummarySourceEntityId();
         const manifestFile = await writeRoutingManifest(
            sourceEntityId,
            "order_summary",
         );
         const patchRes = await patchPackage({
            manifestLocation: manifestFile,
         });
         expect(patchRes.status).toBe(200);
         const patched = await withServingState(await patchRes.json());
         expect(patched.manifestBindingStatus).toBe("bound");
         expect(patched.manifestEntryCount).toBe(1);

         // The payoff: the served query now scans the materialized table and no
         // longer recomputes from the base CSV.
         const routed = await executedSql();
         expect(routed).not.toContain("data/orders.csv");
         expect(routed).toContain("order_summary");

         // Cleanup: revert to live so the dangling binding doesn't leak.
         await patchPackage({ manifestLocation: null });
         await getPackage(true);
      },
      { timeout: 120_000 },
   );

   it(
      "binds a later manifest after refusing one it could not fetch",
      async () => {
         await getPackage(true); // start from live (unbound)

         // Refused first: a manifest URI with nothing at it answers 400 and
         // leaves the package unbound, as it was.
         const missing = path.join(tmpDir, `absent-${Date.now()}.json`);
         const failedRes = await patchPackage({ manifestLocation: missing });
         expect(failedRes.status).toBe(400);
         expect(((await failedRes.json()) as { reason?: string }).reason).toBe(
            "MANIFEST_UNAVAILABLE",
         );
         expect((await getPackage()).manifestBindingStatus).toBe("unbound");

         // The successful bind reports itself: otherwise the package stays
         // bind_failed while healthily bound, which reads as degraded to a
         // caller that alerts on it.
         const manifestFile = await writeManifest();
         const bound = await withServingState(
            (await (
               await patchPackage({ manifestLocation: manifestFile })
            ).json()) as Record<string, unknown>,
         );
         expect(bound.manifestBindingStatus).toBe("bound");
         expect(bound.boundManifestUri).toBe(manifestFile);
         expect(bound.manifestEntryCount).toBe(1);

         await patchPackage({ manifestLocation: null });
         await getPackage(true);
      },
      { timeout: 60_000 },
   );

   it(
      "a refused rebind keeps the previously bound manifest in every field",
      async () => {
         await getPackage(true); // start from live (unbound)

         const manifestFile = await writeManifest();
         const bound = await withServingState(
            (await (
               await patchPackage({ manifestLocation: manifestFile })
            ).json()) as Record<string, unknown>,
         );
         expect(bound.manifestBindingStatus).toBe("bound");
         expect(bound.manifestEntryCount).toBe(1);
         expect(bound.boundManifestUri).toBe(manifestFile);

         // Rebind to a URI with nothing at it: refused with 400, and the
         // previously bound manifest stays fully in place, configured, bound
         // and served. The fetch fails before anything applies, so nothing
         // was even partially replaced. A reclaim gate must still read
         // boundManifestUri as a live reference whatever the status says.
         const missing = path.join(tmpDir, `absent-rebind-${Date.now()}.json`);
         const failedRes = await patchPackage({ manifestLocation: missing });
         expect(failedRes.status).toBe(400);
         expect(((await failedRes.json()) as { reason?: string }).reason).toBe(
            "MANIFEST_UNAVAILABLE",
         );
         const failed = await getPackage();
         expect(failed.manifestLocation).toBe(manifestFile);
         expect(failed.manifestBindingStatus).toBe("bound");
         expect(failed.manifestEntryCount).toBe(1);
         expect(failed.boundManifestUri).toBe(manifestFile);
         expect(await queryOrderSummaryStatus()).toBe(200);

         await patchPackage({ manifestLocation: null });
         await getPackage(true);
      },
      { timeout: 60_000 },
   );

   it(
      "a rebind to a manifest whose entries vanished clears the old binding",
      async () => {
         // A NEW manifest (still a real URI, not a clear) that no longer
         // carries an entry drops its binding: otherwise it keeps routing at a
         // table the host no longer vouches for.
         await getPackage(true);
         const withEntry = await writeManifest();
         const bound = await withServingState(
            (await (
               await patchPackage({ manifestLocation: withEntry })
            ).json()) as Record<string, unknown>,
         );
         expect(bound.manifestEntryCount).toBe(1);

         // Rebind to a DIFFERENT manifest URI that carries no entries.
         const empty = path.join(tmpDir, `empty-${Date.now()}.json`);
         await fsp.writeFile(
            empty,
            JSON.stringify({ builtAt: new Date().toISOString(), entries: {} }),
            "utf8",
         );
         const rebound = await withServingState(
            (await (
               await patchPackage({ manifestLocation: empty })
            ).json()) as Record<string, unknown>,
         );
         // An empty manifest is still a manifest that was fetched and applied, so
         // it reports bound with nothing populated. That combination — bound
         // with a zero count — is what tells a caller the manifest carried
         // nothing, as against the bind having been missed.
         // Reporting `unbound` here would instead be permanent drift to a caller
         // that rebinds on anything but `bound`.
         expect(rebound.manifestBindingStatus).toBe("bound");
         expect(rebound.manifestEntryCount).toBe(0);
         expect(rebound.boundManifestUri).toBe(empty);

         await patchPackage({ manifestLocation: null });
         await getPackage(true);
      },
      { timeout: 60_000 },
   );

   it("refuses a manifest that is not there with 400, and goes on serving live", async () => {
      await getPackage(true); // start from live (unbound)
      const missing = path.join(tmpDir, "does-not-exist.json");

      const patchRes = await patchPackage({ manifestLocation: missing });
      expect(patchRes.status).toBe(400);
      expect(await patchRes.json()).toMatchObject({
         code: 400,
         reason: "MANIFEST_UNAVAILABLE",
      });
      // Nothing of the PATCH applied: not the location, not publisher.json.
      const patched = await getPackage();
      expect(patched.manifestLocation ?? null).toBeNull();
      expect(patched.manifestBindingStatus).toBe("unbound");
      expect(patched.manifestEntryCount).toBe(0);
      expect(patched.boundManifestUri ?? null).toBeNull();

      // A fetch failure must not brick the package — it still serves live,
      // through a reload that reads publisher.json again.
      expect(await queryOrderSummaryStatus()).toBe(200);
      expect((await getPackage(true)).manifestLocation ?? null).toBeNull();
      expect(await queryOrderSummaryStatus()).toBe(200);
   });
});
