// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `churn` scenario: query traffic against the catalog changing under it.
//
// Timeline (D = PERF_DURATION_S):
//
//   0 ─────────── D ─────────── 2D
//   queries   ════════════════════════  constant-arrival-rate PERF_RATE req/s
//             window=baseline │ window=churn
//   publisher             ════════════  register a new package, query it, delete it
//   versioner             ════════════  on its own package: publish the other
//                                       version, point latest at it, archive the
//                                       old one, delete the old one (unload + GC)
//   reloader              ════════════  reload fleet packages round robin, paced
//                                       (PERF_RELOAD_PAUSE_MS); a published
//                                       version's reload is a no-op answer
//
// The scheduler and the memory check run on the timers the runner sets in the
// server's environment (see perf/fleet.ts), so they fire during the churn
// window too. Queries are spread uniformly over the fleet. The report compares
// each query's latency in the churn window with the baseline window, and the
// runner samples RSS, heap, event-loop delay and session pools throughout, so a
// leak or a stall shows as drift between the windows.
//
// The runner (perf/fleet.ts) sets every env var; run it, not this file.

import { sleep } from "k6";
import exec from "k6/execution";
import http from "k6/http";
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
   API,
   archiveVersion,
   deletePackage,
   deleteVersion,
   opThresholds,
   publish,
   query,
   reload,
   setLatest,
   unit,
   type FleetFile,
   type FleetPackage,
} from "./lib/fleet-k6.ts";

const FLEET = JSON.parse(open(strEnv("PERF_FLEET_FILE", ""))) as FleetFile;
const DURATION_S = intEnv("PERF_DURATION_S", 20);
const RATE = intEnv("PERF_RATE", 10);
const MAX_VUS = intEnv("PERF_MAX_VUS", 128);
const CHURN_VUS = intEnv("PERF_CHURN_VUS", 1);
const RUN_ID = strEnv("PERF_RUN_ID", String(Date.now()));
const prefix = `perf_${RUN_ID}`.replace(/[^a-zA-Z0-9_]/g, "_");
const TINY = FLEET.templates["tiny"]!;
const ENV = FLEET.envs[0]!;
const VIEWS = ["kpis", "by_month_status", "by_category_region"];
const RELOAD_PAUSE_S = intEnv("PERF_RELOAD_PAUSE_MS", 200) / 1000;

const churner = (fn: string, kind: string) => ({
   executor: "constant-vus",
   exec: fn,
   vus: CHURN_VUS,
   startTime: `${DURATION_S}s`,
   duration: `${DURATION_S}s`,
   gracefulStop: "120s",
   tags: { ...MEASURE, window: "churn", churner: kind },
});

export const options = {
   setupTimeout: strEnv("PERF_SETUP_TIMEOUT", "600s"),
   teardownTimeout: strEnv("PERF_SETUP_TIMEOUT", "600s"),
   scenarios: {
      queries: {
         executor: "constant-arrival-rate",
         exec: "queries",
         rate: RATE,
         timeUnit: "1s",
         duration: `${DURATION_S * 2}s`,
         preAllocatedVUs: Math.min(MAX_VUS, Math.max(8, RATE * 2)),
         maxVUs: MAX_VUS,
         gracefulStop: "60s",
         tags: { ...MEASURE },
      },
      publisher: churner("publisher", "publisher"),
      versioner: churner("versioner", "versioner"),
      reloader: churner("reloader", "reloader"),
   },
   thresholds: {
      ...opThresholds(["query"], [{ window: "baseline" }, { window: "churn" }]),
      ...opThresholds(
         ["publish", "query_new", "delete"],
         [{ window: "churn", churner: "publisher" }],
      ),
      ...opThresholds(
         ["publish", "set_latest", "archive", "delete_version"],
         [{ window: "churn", churner: "versioner" }],
      ),
      ...opThresholds(["reload"], [{ window: "churn", churner: "reloader" }]),
      dropped_iterations: ["count>=0"],
   },
};

export function setup(): SetupData {
   for (const p of FLEET.packages) query(p, "kpis", WARMUP);
   return { measureStartMs: Date.now() };
}

export function queries(): void {
   const elapsedMs = Date.now() - exec.scenario.startTime;
   const window = elapsedMs < DURATION_S * 1000 ? "baseline" : "churn";
   const n = exec.scenario.iterationInTest;
   const p = FLEET.packages[Math.floor(unit(n) * FLEET.packages.length)]!;
   query(p, nth(VIEWS, n), { ...MEASURE, window });
}

const CHURN_TAGS = (churner: string) => ({
   ...MEASURE,
   window: "churn",
   churner,
});

export function publisher(): void {
   const tags = CHURN_TAGS("publisher");
   const t = nth(TINY, exec.vu.iterationInInstance);
   const name = `${prefix}_p${exec.vu.idInTest}_${exec.vu.iterationInInstance}`;
   const res = publish(ENV, name, t.dir, tags);
   if (res.status === 200) {
      const p: FleetPackage = {
         ...FLEET.packages[0]!,
         env: ENV,
         name,
         location: t.dir,
         source: t.source,
         modelPath: t.modelPath,
      };
      // Its own op name: a `query` submetric would match this request too.
      query(p, "kpis", tags, "query_new");
   }
   deletePackage(ENV, name, res.status === 200 ? tags : { phase: "cleanup" });
}

// Per VU: the package this versioner VU owns, and which template it serves.
let ownPackage: string | undefined;
let current = 0;

/**
 * Alternate the versioner's own package between template versions: publish
 * the next, make it latest, archive the previous (an unload), delete it (its
 * files and rows go). The first iteration publishes the package.
 */
export function versioner(): void {
   const tags = CHURN_TAGS("versioner");
   if (ownPackage === undefined) {
      ownPackage = `${prefix}_v${exec.vu.idInTest}`;
      publish(ENV, ownPackage, TINY[0]!.dir, tags);
      return;
   }
   if (TINY.length < 2) {
      exec.test.abort("the versioner needs at least two template versions");
   }
   const next = (current + 1) % TINY.length;
   const res = publish(ENV, ownPackage, TINY[next]!.dir, tags);
   if (res.status !== 200) return;
   setLatest(ENV, ownPackage, TINY[next]!.version, tags);
   archiveVersion(ENV, ownPackage, TINY[current]!.version, tags);
   deleteVersion(ENV, ownPackage, TINY[current]!.version, tags);
   current = next;
}

export function reloader(): void {
   const n = exec.vu.iterationInInstance * CHURN_VUS + exec.vu.idInTest;
   reload(nth(FLEET.packages, n), CHURN_TAGS("reloader"));
   // A reload of a published version answers it unchanged and returns at
   // once; unpaced, this loop would be thousands of no-ops a second.
   sleep(RELOAD_PAUSE_S);
}

export function teardown(data: SetupData): void {
   measureWindowMs.add(Date.now() - data.measureStartMs);
   // Whatever the churners left behind (a publish cut off by the end of the
   // window, the versioners' own packages).
   const res = http.get(`${API}/environments/${ENV}/packages`, {
      tags: { phase: "teardown" },
   });
   const listed =
      res.status === 200 ? (res.json() as Array<{ name: string }>) : [];
   for (const { name } of listed) {
      if (name.startsWith(`${prefix}_`))
         deletePackage(ENV, name, { phase: "teardown" });
   }
}
