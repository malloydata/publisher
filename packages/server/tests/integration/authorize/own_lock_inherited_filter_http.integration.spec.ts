// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * HTTP end-to-end: an inherited `#(access_filter)` whose field the entry
 * point's extend chain defines again is denied over REST when the entry point
 * declares its own `#(authorize)` lock, exactly as it is without one. The
 * full per-shape sweep is
 * `tests/component/authorize/own_lock_inherited_filter.component.spec.ts`; this proves
 * the real route answers 403 and no rows.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { type RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import { writeOwnLockInheritedFilterPackage } from "../../fixtures/own-lock-inherited-filter/files";

const ENV_NAME = "own-lock-inherited-filter-env";
const PKG = "own-lock-inherited-filter";
const MODEL = "model.malloy";
const ANALYST = { GROUPS: [1], ROLE: "analyst", VALS: ["a", "b", "c"] };

describe("own lock over an inherited row filter (HTTP E2E)", () => {
   let env: (RestE2EEnv & { stop(): Promise<void> }) | null = null;
   let baseUrl: string;
   let fixture: { dir: string; cleanup: () => void } | null = null;

   beforeAll(async () => {
      env = await startRestE2E();
      baseUrl = env.baseUrl;
      fixture = writeOwnLockInheritedFilterPackage();
      const fixtureDir = fixture.dir;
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
      fixture?.cleanup();
   });

   const query = (body: Record<string, unknown>) =>
      fetch(
         `${baseUrl}/api/v0/environments/${ENV_NAME}/packages/${PKG}/models/${MODEL}/query`,
         {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ compactJson: true, ...body }),
         },
      );

   async function expectDenied(body: Record<string, unknown>): Promise<void> {
      const res = await query(body);
      const json = (await res.json()) as {
         code?: number;
         message?: string;
         result?: string;
      };
      expect(res.status).toBe(403);
      expect(json.result).toBeUndefined();
      // Redaction: the 403 names neither the filter's field nor its given.
      expect(json.message).not.toContain("GROUPS");
      expect(json.message).not.toContain("owner");
   }

   it("the rebinding derivation with no lock denies (the control)", async () => {
      await expectDenied({
         query: "run: gate_redef -> { group_by: id, org_id, val }",
         givens: { GROUPS: [1] },
      });
   });

   it("the same derivation under its own lock denies, never the other column's rows", async () => {
      await expectDenied({
         query: "run: locked_gate_redef -> { group_by: id, org_id, val }",
         givens: ANALYST,
      });
   });

   it("under an inherited lock declared nearer than the filter, denies", async () => {
      await expectDenied({
         query: "run: inherits_both -> { group_by: id, org_id, val }",
         givens: ANALYST,
      });
   });

   it("a named query over the locked entry point denies", async () => {
      await expectDenied({ queryName: "q_locked", givens: ANALYST });
   });

   it("an own lock over the gated source without the rebinding answers the filter's rows", async () => {
      const res = await query({
         query: "run: locked_plain -> { group_by: id; order_by: id }",
         givens: ANALYST,
      });
      expect(res.status).toBe(200);
      const body = (await res.json()) as { result: string };
      expect(
         (JSON.parse(body.result) as { id: number }[]).map((r) => r.id),
      ).toEqual([1, 2]);
   });
});
