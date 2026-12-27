// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `scale` scenario, one step: the probe the runner runs against an
// environment of N packages, once per step (10, 100, 1,000 …), so the report
// can draw each operation's latency as a curve over N.
//
// Each iteration sends one request from a fixed round robin:
//
//   status       GET /status                          (whole server)
//   env_get      GET /environments/{env}              (embeds the package list)
//   pkg_list     GET …/packages                       (the list; v0 is unpaged)
//   pkg_get      GET …/packages/{p}, p uniform over N (one package)
//   models       GET …/packages/{p}/models
//   versions     GET …/packages/{p}/versions
//   query_hot    POST a cheap query on package 1      (warm, the same each time)
//   query_any    POST a cheap query on p, uniform     (every package warmed in setup)
//
// A claim of the new architecture is that every per-package op stays flat as
// N grows, and only the list grows (with N on v0, with its page size on a
// paged list). The runner times boot, warm start and the first touch of a
// cold package itself, outside k6.
//
// Executor: constant-vus (PERF_VUS for PERF_DURATION), a closed loop.
// The runner (perf/fleet.ts) sets every env var; run it, not this file.

import exec from "k6/execution";
import {
   intEnv,
   MEASURE,
   measureWindowMs,
   strEnv,
   WARMUP,
   type SetupData,
} from "./lib/k6.ts";
import {
   getEnvironment,
   getPackage,
   listModels,
   listPackages,
   listVersions,
   opThresholds,
   query,
   status,
   unit,
   type FleetFile,
} from "./lib/fleet-k6.ts";

const FLEET = JSON.parse(open(strEnv("PERF_FLEET_FILE", ""))) as FleetFile;
const VUS = intEnv("PERF_VUS", 4);
const DURATION = strEnv("PERF_DURATION", "20s");
const PKGS = FLEET.packages;
const ENV = FLEET.envs[0]!;
const HOT = PKGS[0]!;

const OPS = [
   "status",
   "env_get",
   "pkg_list",
   "pkg_get",
   "models",
   "versions",
   "query_hot",
   "query_any",
] as const;

export const options = {
   setupTimeout: strEnv("PERF_SETUP_TIMEOUT", "600s"),
   scenarios: {
      probe: {
         executor: "constant-vus",
         vus: VUS,
         duration: DURATION,
         gracefulStop: "60s",
         tags: { ...MEASURE },
      },
   },
   thresholds: opThresholds([...OPS]),
};

export function setup(): SetupData {
   // Touch every package once, so the measured window is warm everywhere:
   // S1 asks whether a warm single-package op grows with N. What a first
   // touch costs is S5, which the runner times on its own after a warm start.
   for (const p of PKGS) query(p, "kpis", WARMUP, "query_any");
   for (let i = 0; i < 3; i++) {
      status(WARMUP);
      listPackages(ENV, WARMUP);
      query(HOT, "kpis", WARMUP, "query_hot");
   }
   return { measureStartMs: Date.now() };
}

export default function (): void {
   const n = exec.scenario.iterationInTest;
   const op = OPS[n % OPS.length]!;
   const p = PKGS[Math.floor(unit(n) * PKGS.length)]!;
   switch (op) {
      case "status":
         status(MEASURE);
         return;
      case "env_get":
         getEnvironment(ENV, MEASURE);
         return;
      case "pkg_list":
         listPackages(ENV, MEASURE);
         return;
      case "pkg_get":
         getPackage(p, MEASURE);
         return;
      case "models":
         listModels(p, MEASURE);
         return;
      case "versions":
         listVersions(p, MEASURE);
         return;
      case "query_hot":
         query(HOT, "kpis", MEASURE, "query_hot");
         return;
      case "query_any":
         query(p, "kpis", MEASURE, "query_any");
         return;
   }
}

export function teardown(data: SetupData): void {
   measureWindowMs.add(Date.now() - data.measureStartMs);
}
