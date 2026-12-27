// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Markdown cannot read whole response bodies, so these two hooks scan every
// outward surface for the generated build source's name.

import type { HookApi } from "../../../lib/scenario_md";
import type { Assert } from "../../framework";

const PKG = "mzn";
const GENERATED = "__mat";

/**
 * A run record without the caller's own `sourceNames`, which a record echoes
 * back as the caller wrote it.
 */
function withoutRequest(value: unknown): string {
   return JSON.stringify(value, (k, v) =>
      k === "sourceNames" ? undefined : v,
   );
}

/**
 * A run scoped by the generated build source's name is refused: the package
 * does not declare it. Since #2441 (dcc4bb66f3) an undeclared `sourceNames`
 * entry is a 400 naming it at creation, where it was accepted as a run that
 * selected nothing. Either way, no run starts and no table is built.
 */
export async function scopedRunByGeneratedNameSelectsNothing(
   api: HookApi,
   assert: Assert,
): Promise<void> {
   const rest = await api.use();
   const before = (await rest.listMaterializations(PKG)).length;
   const res = await fetch(
      `${rest.baseUrl}/api/v0/environments/${rest.env}/packages/${PKG}/materializations`,
      {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ sourceNames: ["mzn_orders__mat"] }),
      },
   );
   const body = await res.text();
   assert.eq(
      "a run scoped by the generated name is refused with a 400",
      res.status,
      400,
   );
   assert.ok(
      "the refusal names the undeclared source",
      body.includes("does not declare") && body.includes("mzn_orders__mat"),
      body.slice(0, 2000),
   );
   assert.eq(
      "and no run starts",
      (await rest.listMaterializations(PKG)).length,
      before,
   );
   const entries = await rest.latestManifestEntries(PKG).catch(() => ({}));
   assert.eq(
      "a run scoped by the generated name builds no table",
      Object.keys(entries).length,
      0,
   );
}

/** The wire plan, run records, manifest, warnings and path report. */
export async function noGeneratedNameOnAnySurface(
   api: HookApi,
   assert: Assert,
): Promise<void> {
   const rest = await api.use();
   const base = `${rest.baseUrl}/api/v0/environments/${rest.env}/packages/${PKG}`;
   const get = async (url: string) => (await fetch(url)).text();
   const surfaces: Record<string, string> = {
      "package (warnings)": await get(base),
      "build plan": await get(`${base}/build-plan`),
      "run records": withoutRequest(await rest.listMaterializations(PKG)),
      manifest: JSON.stringify(await rest.latestManifestEntries(PKG)),
      status: await get(`${rest.baseUrl}/api/v0/status`),
   };
   const queried = await fetch(`${base}/models/mzn.malloy/query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
         query: "run: mzn_orders -> { group_by: order_month; aggregate: total }",
      }),
   });
   const query = await queried.text();
   surfaces["query (path report)"] = query;
   assert.ok(
      "the path report names the stored table",
      query.includes('"materialized"'),
      query.slice(0, 2000),
   );
   for (const [name, body] of Object.entries(surfaces)) {
      assert.ok(
         `${name} never names the generated build source`,
         !body.includes(GENERATED),
         body.slice(
            Math.max(0, body.indexOf(GENERATED) - 300),
            body.indexOf(GENERATED) + 300,
         ),
      );
   }
   // The plan entry is the author's source, by its own declaration's sourceID.
   const plan = JSON.parse(surfaces["build plan"]) as {
      sources?: Record<string, { name?: string }>;
   };
   const sources = Object.entries(plan.sources ?? {});
   assert.eq(
      "one plan entry, the author's source",
      sources.map(([id, s]) => [id.split("@")[0], s.name]),
      [["mzn_orders", "mzn_orders"]],
   );
}
