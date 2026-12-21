// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `tenants` scenario: a multitenant workload. Many environments of packages
// of mixed size; traffic skewed Zipf-wise over them (a few hot tenants, a long
// cold tail); and the request mix a hosted Publisher sees:
//
//   status        GET /status
//   pkg_list      GET …/environments/{env}/packages
//   models        GET …/packages/{p}/models           (discovery)
//   model_get     GET …/packages/{p}/models/{path}    (discovery)
//   get_context   MCP tools/call get_context          (agent grounding)
//   query         POST …/models/{path}/query          (cheap / medium / heavy view)
//   report_list   GET …/packages/{p}/reports
//   report_get    GET …/packages/{p}/reports/{path}
//   reload        GET …/packages/{p}?reload=true
//   publish       POST a fresh package in p's env from p's template, then DELETE it
//
// The mix weights (PERF_TENANT_MIX, in the order above) are a stand-in shape
// until they are set from an aggregated production profile; they carry no
// production numbers. Each request is tagged with its `op` and its tenant's
// `tier` (hot / cold), so the report shows whether the cold tail pays for the
// hot set or the other way round.
//
// Executor: constant-arrival-rate (an open model at PERF_RATE req/s for
// PERF_DURATION), so a slower server cannot hide by sending fewer requests;
// requests k6 could not start in time are `dropped_iterations`.
//
// The runner (perf/fleet.ts) sets every env var; run it, not this file.

import exec from "k6/execution";
import {
   intEnv,
   MEASURE,
   measureWindowMs,
   nth,
   strEnv,
   WARMUP,
   type SetupData,
} from "./lib/k6.ts";
import {
   cumulative,
   deletePackage,
   getContext,
   getModel,
   getReport,
   listModels,
   listPackages,
   listReports,
   opThresholds,
   pickWeighted,
   publish,
   query,
   reload,
   status,
   unit,
   type FleetFile,
} from "./lib/fleet-k6.ts";

const FLEET = JSON.parse(open(strEnv("PERF_FLEET_FILE", ""))) as FleetFile;
const RATE = intEnv("PERF_RATE", 10);
const DURATION = strEnv("PERF_DURATION", "60s");
const MAX_VUS = intEnv("PERF_MAX_VUS", 128);
const RUN_ID = strEnv("PERF_RUN_ID", String(Date.now()));

export const TENANT_OPS = [
   "status",
   "pkg_list",
   "models",
   "model_get",
   "get_context",
   "query",
   "report_list",
   "report_get",
   "reload",
   "publish",
] as const;
type TenantOp = (typeof TENANT_OPS)[number];

const DEFAULT_MIX = "4,4,8,6,10,50,4,8,4,2";
const MIX = strEnv("PERF_TENANT_MIX", DEFAULT_MIX).split(",").map(Number);
if (MIX.length !== TENANT_OPS.length || MIX.some((w) => !(w >= 0))) {
   throw new Error(
      `PERF_TENANT_MIX needs ${TENANT_OPS.length} non-negative numbers (${TENANT_OPS.join(",")})`,
   );
}
const OP_CUM = cumulative(MIX);
const TENANT_CUM = cumulative(FLEET.packages.map((p) => p.weight));
const VIEWS = ["kpis", "by_month_status", "by_category_region", "overview"];
const SEARCHES = ["revenue", "order count", "gross margin", "customers"];

// Ops a publish adds and the report breaks out.
const REPORTED_OPS = [
   ...TENANT_OPS.filter((o) => o !== "publish"),
   "publish",
   "delete",
];

export const options = {
   setupTimeout: strEnv("PERF_SETUP_TIMEOUT", "600s"),
   scenarios: {
      tenants: {
         executor: "constant-arrival-rate",
         rate: RATE,
         timeUnit: "1s",
         duration: DURATION,
         preAllocatedVUs: Math.min(MAX_VUS, Math.max(8, RATE * 2)),
         maxVUs: MAX_VUS,
         gracefulStop: "60s",
         tags: { ...MEASURE },
      },
   },
   thresholds: {
      ...opThresholds(REPORTED_OPS, [{ tier: "hot" }, { tier: "cold" }]),
      dropped_iterations: ["count>=0"],
      perf_tool_errors: ["rate>=0"],
   },
};

export function setup(): SetupData {
   // Warm the hot set the way a running fleet has it warm; the cold tail
   // stays as boot left it.
   for (const p of FLEET.packages.filter((x) => x.hot)) {
      query(p, "kpis", WARMUP);
   }
   status(WARMUP);
   return { measureStartMs: Date.now() };
}

export default function (): void {
   const n = exec.scenario.iterationInTest;
   const p = FLEET.packages[pickWeighted(TENANT_CUM, unit(n * 2 + 1))]!;
   const op: TenantOp = TENANT_OPS[pickWeighted(OP_CUM, unit(n * 2))]!;
   const tags = { ...MEASURE, tier: p.hot ? "hot" : "cold" };
   switch (op) {
      case "status":
         status(tags);
         return;
      case "pkg_list":
         listPackages(p.env, tags);
         return;
      case "models":
         listModels(p, tags);
         return;
      case "model_get":
         getModel(p, tags);
         return;
      case "get_context":
         getContext(p, nth(SEARCHES, n), tags);
         return;
      case "query":
         query(p, nth(VIEWS, n), tags);
         return;
      case "report_list":
         listReports(p, tags);
         return;
      case "report_get":
         getReport(p, tags);
         return;
      case "reload":
         reload(p, tags);
         return;
      case "publish": {
         const name = `perf_${RUN_ID}_${n}`.replace(/[^a-zA-Z0-9_]/g, "_");
         const res = publish(p.env, name, p.location, tags);
         // Delete even after a failed publish: a 5xx can leave a half-made package.
         deletePackage(
            p.env,
            name,
            res.status === 200 ? tags : { phase: "cleanup" },
         );
         return;
      }
   }
}

export function teardown(data: SetupData): void {
   measureWindowMs.add(Date.now() - data.measureStartMs);
}
