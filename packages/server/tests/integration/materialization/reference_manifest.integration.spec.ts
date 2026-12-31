// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import path from "path";
import { fileURLToPath } from "url";
import { RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import { pollFor, TERMINAL_STATUSES, waitUntilOk } from "./polling";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PROJECT_NAME = "test-project-refmanifest";
const PACKAGE_NAME = "persist-multi-level";
const API = `/api/v0/environments/${PROJECT_NAME}/packages/${PACKAGE_NAME}`;

/**
 * WI-1 (Phase D): the orchestrated build seeds its build Manifest from
 * `referenceManifest`, and every build is strict. Proven end-to-end over a
 * two-level persist DAG (`orders_base` -> `orders_rollup`):
 *
 *  - Build the downstream `orders_rollup` ALONE with a `referenceManifest`
 *    pointing at the already-materialized `orders_base` table -> the build
 *    SUCCEEDS, which is only possible if the upstream reference resolved to
 *    the physical table (a strict miss would throw).
 *  - Build `orders_rollup` ALONE with NO `referenceManifest` -> the build
 *    FAILS loudly (runtime-manifest-strict-miss) instead of silently
 *    recomputing the upstream live.
 *
 * `#(materialize)` on a source is `#(materialize)`'s synonym since 0.24.0, and a
 * query over a query-shaped `#(materialize)` source still builds over that
 * source's table, so both cases hold.
 */
describe("Materialization reference manifest, always strict (E2E)", () => {
   let env: (RestE2EEnv & { stop(): Promise<void> }) | null = null;
   let baseUrl: string;

   beforeAll(async () => {
      env = await startRestE2E();
      baseUrl = env.baseUrl;

      const fixtureDir = path.resolve(
         __dirname,
         "../../fixtures/persist-multi-level",
      );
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
         const body = await createRes.text();
         throw new Error(
            `Failed to create test project (${createRes.status}): ${body}`,
         );
      }

      await waitUntilOk(`${baseUrl}${API}`, "Test package");
   });

   afterAll(async () => {
      if (baseUrl) {
         try {
            await fetch(`${baseUrl}/api/v0/environments/${PROJECT_NAME}`, {
               method: "DELETE",
            });
         } catch {
            // best-effort cleanup
         }
      }
      await env?.stop();
      env = null;
   });

   function url(p: string): string {
      return `${baseUrl}${API}${p}`;
   }

   async function createMaterialization(
      body: Record<string, unknown> = {},
   ): Promise<Response> {
      return fetch(url("/materializations"), {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify(body),
      });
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

   /** Delete a terminal materialization record (record-only). */
   async function deleteRun(id: string): Promise<void> {
      await fetch(url(`/materializations/${id}`), { method: "DELETE" });
   }

   /** Build one source alone and drive it to a terminal state. */
   async function buildOneAlone(
      body: Record<string, unknown>,
   ): Promise<Record<string, unknown>> {
      const createRes = await createMaterialization(body);
      expect(createRes.status).toBe(201);
      const { id } = (await createRes.json()) as { id: string };
      const settled = await pollUntilTerminal(id);
      return { id, ...settled };
   }

   /** The planned sources keyed by name (`…/build-plan`). */
   async function planSourcesByName(): Promise<
      Record<string, Record<string, unknown>>
   > {
      const res = await fetch(url("/build-plan"));
      expect(res.status).toBe(200);
      const plan = (await res.json()) as Record<string, unknown>;
      const sources = plan.sources as Record<string, Record<string, unknown>>;
      const byName: Record<string, Record<string, unknown>> = {};
      for (const s of Object.values(sources)) {
         byName[s.name as string] = s;
      }
      return byName;
   }

   const UPSTREAM_TABLE = "orders_base_built";

   it(
      "builds a downstream source alone, referencing the upstream's physical table under strict",
      async () => {
         const sources = await planSourcesByName();
         const base = sources["orders_base"];
         const rollup = sources["orders_rollup"];
         expect(base).toBeDefined();
         expect(rollup).toBeDefined();

         // 1) Materialize the upstream `orders_base` into a known physical table.
         const baseRun = await buildOneAlone({
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: base.sourceEntityId,
                     sourceID: base.sourceID,
                     materializedTableId: "mt-base",
                     generation: 1,
                     physicalTableName: UPSTREAM_TABLE,
                     realization: "COPY",
                  },
               ],
            },
         });
         expect(baseRun.status).toBe("MANIFEST_FILE_READY");
         await deleteRun(baseRun.id as string); // the physical table stays

         // 2) Build the downstream `orders_rollup` ALONE, referencing the
         // upstream's physical table. Success is only
         // possible if the reference resolved (strict forbids the live fallback).
         const rollupRun = await buildOneAlone({
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: rollup.sourceEntityId,
                     sourceID: rollup.sourceID,
                     materializedTableId: "mt-rollup",
                     generation: 1,
                     physicalTableName: "orders_rollup_built",
                     realization: "COPY",
                  },
               ],
               referenceManifest: [
                  {
                     sourceEntityId: base.sourceEntityId,
                     physicalTableName: UPSTREAM_TABLE,
                  },
               ],
            },
         });
         expect(rollupRun.status).toBe("MANIFEST_FILE_READY");

         // Cleanup the record; the environment teardown removes the project
         // and the tables with it.
         await deleteRun(rollupRun.id as string);
      },
      { timeout: 120_000 },
   );

   it(
      "fails loudly when a strict upstream is neither built nor referenced",
      async () => {
         const sources = await planSourcesByName();
         const rollup = sources["orders_rollup"];
         expect(rollup).toBeDefined();

         // Build `orders_rollup` ALONE with NO
         // referenceManifest for its upstream -> the compile throws
         // runtime-manifest-strict-miss and the run FAILS.
         const run = await buildOneAlone({
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: rollup.sourceEntityId,
                     sourceID: rollup.sourceID,
                     materializedTableId: "mt-rollup-strict",
                     generation: 1,
                     physicalTableName: "orders_rollup_strict",
                     realization: "COPY",
                  },
               ],
            },
         });

         expect(run.status).toBe("FAILED");
         // Loud, and in the author's terms: it names the upstream the build
         // could not read, never Malloy's internal "not found in manifest".
         const error = String(run.error ?? "");
         expect(error).toContain("its persisted upstream 'orders_base'");
         expect(error).not.toContain("not found in manifest");

         await deleteRun(run.id as string);
      },
      { timeout: 120_000 },
   );
});
