// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Turns a fleet results directory (written by perf/fleet.ts) into report.md:
// the resources each run used, per-op latency (by tier for `tenants`, by
// step for `scale`, by window for `churn`), and a verdict row for every claim
// in docs/load-test.md: holds, FAILS, or not measured by this run. Also the
// loader perf/compare.ts uses.
//
//   bun perf/fleet-report.ts <results-dir>

import { existsSync, readFileSync, writeFileSync } from "fs";
import path from "path";
import type { FleetContext, FleetEntry } from "./fleet.ts";
import { BUDGETS, versionsWithin, type M0Result } from "./lib/m0.ts";
import type { FingerprintResult } from "./lib/fingerprint.ts";
import type { Check } from "./lib/drive.ts";
import { ms, opRows, pct, table, type OpRow, type Summary } from "./report.ts";

/** docs/load-test.md S1, S5, C1: largest over smallest (or churn over baseline). */
export const FLAT_RATIO = 1.5;
/** docs/load-test.md S3, S4: warm start and RSS after it, largest step over smallest. */
export const BOOT_RATIO = 2;
/**
 * A ratio judged on milliseconds that differ by less than this holds: at a
 * few milliseconds, 3 → 5 ms is timer noise, not growth.
 */
export const FLOOR_MS = 5;
/** Ops that touch one package and must stay flat in N. */
export const PER_PACKAGE_OPS = [
   "pkg_get",
   "models",
   "versions",
   "query_hot",
   "query_any",
];
/**
 * Ops that read the whole environment or server: may grow with N, no faster.
 * `env_get` is one: `GET /environments/{env}` embeds the package list.
 */
export const LISTING_OPS = ["env_get", "pkg_list", "status"];

export interface LoadedRun {
   dir: string;
   context: FleetContext;
   entries: FleetEntry[];
   ops: Map<FleetEntry, OpRow[]>;
   summaries: Map<FleetEntry, Summary>;
   /** scale's M0 measurement (m0.json), when the run made one. */
   m0: M0Result[];
   /** scale's entity fingerprint probe (fingerprints.json, #1727). */
   fingerprints: FingerprintResult[];
   /** The duckdb and storage scenarios' checks (checks.json). */
   checks: Check[];
}

const readJson = <T>(p: string): T => JSON.parse(readFileSync(p, "utf8")) as T;

/** Load a results directory; a run whose k6 summary is missing keeps no op rows. */
export function loadRun(dir: string): LoadedRun {
   const context = readJson<FleetContext>(path.join(dir, "context.json"));
   const entries = readJson<FleetEntry[]>(path.join(dir, "runs.json"));
   const ops = new Map<FleetEntry, OpRow[]>();
   const summaries = new Map<FleetEntry, Summary>();
   for (const e of entries) {
      const p = path.join(dir, e.summary);
      if (!existsSync(p)) continue;
      try {
         const s = readJson<Summary>(p);
         summaries.set(e, s);
         ops.set(e, opRows(s));
      } catch {
         // An unreadable summary is reported under Problems.
      }
   }
   const m0Path = path.join(dir, "m0.json");
   const m0 = existsSync(m0Path) ? readJson<M0Result[]>(m0Path) : [];
   const fpPath = path.join(dir, "fingerprints.json");
   const fingerprints = existsSync(fpPath)
      ? readJson<FingerprintResult[]>(fpPath)
      : [];
   const checksPath = path.join(dir, "checks.json");
   const checks = existsSync(checksPath) ? readJson<Check[]>(checksPath) : [];
   return { dir, context, entries, ops, summaries, m0, fingerprints, checks };
}

export const mib = (b: number | undefined): string =>
   b === undefined || !Number.isFinite(b) ? "–" : `${(b / 2 ** 20).toFixed(0)}`;

const num = (n: number | undefined, digits = 1): string =>
   n === undefined || !Number.isFinite(n) ? "–" : n.toFixed(digits);

/** The one row of an op with exactly these tags (besides phase and op). */
export function findOp(
   rows: OpRow[],
   op: string,
   tags: Record<string, string> = {},
): OpRow | undefined {
   return rows.find(
      (r) =>
         r.tags.op === op &&
         Object.keys(r.tags).length === 2 + Object.keys(tags).length &&
         Object.entries(tags).every(([k, v]) => r.tags[k] === v),
   );
}

const ratio = (
   a: number | undefined,
   b: number | undefined,
): number | undefined =>
   a === undefined || b === undefined || b <= 0 ? undefined : a / b;

const x = (r: number | undefined): string =>
   r === undefined ? "–" : `${r.toFixed(2)}×`;

type Verdict = [claim: string, measured: string, verdict: string];

/** `after` against `before`: holds within `limit`×, or within the floor. */
function growth(
   claim: string,
   before: number | undefined,
   after: number | undefined,
   limit: number,
   unit = "ms",
   floor = unit === "ms" ? FLOOR_MS : 0,
): Verdict {
   const r = ratio(after, before);
   const measured = `${num(before)} → ${num(after)} ${unit} (${x(r)})`;
   if (after === undefined || before === undefined) {
      return [claim, measured, "no data"];
   }
   // Nothing at either end (a request that reads no catalog row at all):
   // within the floor, whatever the ratio would have been.
   if (r === undefined) {
      return [claim, measured, after - before < floor ? "holds" : "FAILS"];
   }
   return [
      claim,
      measured,
      r <= limit || after - before < floor ? "holds" : "FAILS",
   ];
}

const notMeasured = (claim: string, why: string): Verdict => [
   claim,
   why,
   "not measured",
];

const verdictTable = (rows: Verdict[]): string[] => [
   `Claims (docs/load-test.md). A ratio of milliseconds within ${FLOOR_MS} ms holds whatever its ratio. A smoke-size run is too short and too small for any verdict to mean anything.`,
   "",
   table(["claim", "measured", "verdict"], rows),
   "",
];

function rejections(e: FleetEntry): number {
   return Object.entries(e.counters)
      .filter(([k]) => k !== "http_server_requests_total")
      .reduce((a, [, v]) => a + v, 0);
}

function resourcesTable(run: LoadedRun): string {
   const rows = run.entries.map((e) => {
      const g = (k: string) => e.samples[k];
      const counters = Object.entries(e.counters)
         .filter(([k, v]) => v > 0 && k !== "http_server_requests_total")
         .map(([k, v]) => `${k.replace(/^publisher_/, "")}=${v}`)
         .join(" ");
      return [
         `${e.scenario} ${e.label}`,
         String(e.packages),
         String(e.bootMs),
         mib(e.rssAfterBootBytes),
         mib(g("server_rss_bytes")?.max),
         mib(g("server_rss_bytes")?.last),
         mib(g("publisher_heap_used_bytes")?.max),
         num(g("publisher_event_loop_lag_p99_ms")?.max),
         num(g("publisher_event_loop_lag_max_ms")?.max),
         num(g("publisher_query_active_slots")?.max, 0),
         num(g("publisher_db_sessions_in_use")?.max, 0),
         num(g("publisher_db_sessions_waiting")?.max, 0),
         num(g("publisher_duckdb_instances")?.max, 0),
         catalogPerRequest(run, e),
         counters || "–",
      ];
   });
   return table(
      [
         "run",
         "pkgs",
         "boot ms",
         "RSS boot MiB",
         "RSS peak",
         "RSS end",
         "heap peak",
         "loop p99 ms",
         "loop max ms",
         "query slots",
         "sessions",
         "waiting",
         "duckdb inst",
         "catalog stmts/req (conns)",
         "rejections",
      ],
      rows,
   );
}

/** Catalog statements per k6 request over a run, and the store's peak connections. */
function catalogPerRequest(run: LoadedRun, e: FleetEntry): string {
   if (!e.catalog) return "–";
   const reqs = metricValue(run.summaries.get(e), "http_reqs", "count");
   if (!reqs) return "–";
   const c = e.catalog;
   const net = Math.max(
      0,
      c.raw.statements - (c.idlePerS.statements * c.wallMs) / 1000,
   );
   return `${num(net / reqs, 2)} (${c.backendsMax})`;
}

const statCells = (r: OpRow, seconds: number): string[] => [
   String(r.count),
   (r.count / seconds).toFixed(2),
   ms(r.med),
   ms(r.p95),
   ms(r.p99),
   ms(r.max),
   pct(r.failRate),
];

const windowSeconds = (s: Summary | undefined, fallback: number): number =>
   ((s?.metrics["perf_measure_window_ms"]?.["value"] as number | undefined) ??
      fallback * 1000) / 1000;

const metricValue = (
   s: Summary | undefined,
   metric: string,
   field: string,
): number | undefined => {
   const v = s?.metrics[metric]?.[field];
   return typeof v === "number" ? v : undefined;
};

function tenantsSection(run: LoadedRun, e: FleetEntry): string[] {
   const rows = (run.ops.get(e) ?? []).filter((r) => r.count > 0);
   const s = run.summaries.get(e);
   const seconds = windowSeconds(s, run.context.preset.durationS);
   rows.sort(
      (a, b) =>
         (a.tags.op ?? "").localeCompare(b.tags.op ?? "") ||
         (a.tags.tier ?? "").localeCompare(b.tags.tier ?? ""),
   );
   const out = [
      `### tenants — ${e.environments} environments, ${e.packages} packages, ${e.label}`,
      "",
      table(
         ["op", "tier", "reqs", "req/s", "p50", "p95", "p99", "max", "err %"],
         rows
            .filter((r) => r.tags.tier)
            .map((r) => [r.tags.op!, r.tags.tier!, ...statCells(r, seconds)]),
      ),
      "",
   ];
   const hot = findOp(rows, "query", { tier: "hot" });
   const cold = findOp(rows, "query", { tier: "cold" });
   if (hot && cold) {
      out.push(
         `Query p95, cold tail over hot set: ${x(ratio(cold.p95, hot.p95))} (hot ${ms(hot.p95)} ms, cold ${ms(cold.p95)} ms). Informational: cold queries include first touches.`,
         "",
      );
   }
   const dropped = metricValue(s, "dropped_iterations", "count") ?? 0;
   const toolErr = metricValue(s, "perf_tool_errors", "value") ?? 0;
   const maxFail = Math.max(0, ...rows.map((r) => r.failRate));
   out.push(
      ...verdictTable([
         notMeasured(
            "T1 the cold tail does not tax the hot set",
            "needs a hot-only window or two fleet sizes (step 2)",
         ),
         notMeasured(
            "T2 a publish in one environment does not stall others",
            "needs runs at two environment counts (step 2)",
         ),
         [
            "T3 no failures at the nominal rate",
            `max err ${pct(maxFail)}%, get_context tool errors ${pct(toolErr)}%, dropped ${dropped}, rejections ${rejections(e)}`,
            !s
               ? "no data"
               : maxFail === 0 &&
                   toolErr === 0 &&
                   dropped === 0 &&
                   rejections(e) === 0
                 ? "holds"
                 : "FAILS",
         ],
         notMeasured("T4 no slower than 0.25.5", "see compare.md"),
      ]),
   );
   return out;
}

function scaleSection(run: LoadedRun): string[] {
   const steps = run.entries.filter((e) => e.scenario === "scale");
   const out = ["## Scenario: scale", ""];
   if (steps.length === 0) {
      // --steps none: only the probes ran.
      const probes = [...fingerprintSection(run), ...m0Section(run)];
      return probes.length === 0 ? [] : [...out, ...probes];
   }
   out.push(
      table(
         [
            "packages",
            "cold boot ms",
            "warm boot ms",
            "RSS boot MiB",
            "RSS warm MiB",
            "first touch ms (median)",
            "versions ms",
            "load errors",
         ],
         steps.map((e) => [
            String(e.step),
            String(e.bootMs),
            String(e.warmBootMs ?? "–"),
            mib(e.rssAfterBootBytes),
            mib(e.rssAfterWarmBootBytes),
            String(e.firstTouchMedianMs ?? "–"),
            String(e.publishVersionsMs ?? "–"),
            String(e.loadErrorsAfterBoot),
         ]),
      ),
      "",
   );
   const ops = [
      ...new Set(
         steps.flatMap((e) => (run.ops.get(e) ?? []).map((r) => r.tags.op!)),
      ),
   ];
   const first = steps[0]!;
   const last = steps.at(-1)!;
   const nRatio = (last.step ?? 1) / (first.step ?? 1);
   const verdicts: Verdict[] = [];
   const p95Rows = ops.map((op) => {
      const cells = steps.map((e) => findOp(run.ops.get(e) ?? [], op));
      const a = cells[0]?.p95;
      const b = cells.at(-1)?.p95;
      if (PER_PACKAGE_OPS.includes(op)) {
         verdicts.push(growth(`S1 ${op} flat in N`, a, b, FLAT_RATIO));
      }
      if (LISTING_OPS.includes(op)) {
         verdicts.push(
            growth(
               `S2 ${op} grows no faster than N (v0 is unpaged)`,
               a,
               b,
               nRatio,
            ),
         );
      }
      return [
         op,
         ...cells.map((c) => (c ? `${ms(c.med)} / ${ms(c.p95)}` : "–")),
         x(ratio(b, a)),
      ];
   });
   out.push(
      `p50 / p95 ms per op at each step (every package warmed first), and the p95 ratio of the largest step to the smallest (N ×${num(nRatio, 0)}):`,
      "",
      table(["op", ...steps.map((e) => `N=${e.step}`), "p95 ×"], p95Rows),
      "",
   );
   const toMib = (b: number | undefined) =>
      b === undefined ? undefined : b / 2 ** 20;
   verdicts.push(
      growth(
         "S3 warm start bounded in N",
         first.warmBootMs,
         last.warmBootMs,
         BOOT_RATIO,
      ),
      growth(
         "S4 memory after warm start bounded in N",
         toMib(first.rssAfterWarmBootBytes),
         toMib(last.rssAfterWarmBootBytes),
         BOOT_RATIO,
         "MiB",
      ),
      growth(
         "S5 first touch of a cold package flat in N",
         first.firstTouchMedianMs,
         last.firstTouchMedianMs,
         FLAT_RATIO,
      ),
      notMeasured(
         "S6 cold boot at most linear",
         "informational: see the table",
      ),
   );
   out.push(...catalogSection(steps, verdicts));
   out.push(...verdictTable(verdicts));
   out.push(...fingerprintSection(run));
   out.push(...m0Section(run));
   return out;
}

/** scale, #1727: per-load cost of entity fingerprinting, plain against indexed. */
function fingerprintSection(run: LoadedRun): string[] {
   const fp = run.fingerprints;
   if (fp.length === 0) return [];
   const plain = fp.find((f) => f.variant === "plain");
   const indexed = fp.find((f) => f.variant === "indexed");
   const cells = (f: FingerprintResult): string[] => [
      num(f.fingerprintedDimensions, 0),
      num(f.workerPlanMs),
      num(f.phaseMeanMs.worker),
      num(f.phaseMeanMs.entities),
      num(f.phaseMeanMs.index_upstreams),
      num(f.phaseMeanMs.total),
      num(f.publishMeanMs),
   ];
   const diff = (
      a: number | undefined,
      b: number | undefined,
      digits = 1,
   ): string => (a === undefined || b === undefined ? "–" : num(b - a, digits));
   const rows = fp.map((f) => [
      `${f.variant}${f.failures.length ? ` (${f.failures.length} failed)` : ""}`,
      String(f.loads),
      ...cells(f),
   ]);
   if (plain && indexed) {
      rows.push([
         "**indexed − plain**",
         "",
         diff(
            plain.fingerprintedDimensions,
            indexed.fingerprintedDimensions,
            0,
         ),
         diff(plain.workerPlanMs, indexed.workerPlanMs),
         diff(plain.phaseMeanMs.worker, indexed.phaseMeanMs.worker),
         diff(plain.phaseMeanMs.entities, indexed.phaseMeanMs.entities),
         diff(
            plain.phaseMeanMs.index_upstreams,
            indexed.phaseMeanMs.index_upstreams,
         ),
         diff(plain.phaseMeanMs.total, indexed.phaseMeanMs.total),
         diff(plain.publishMeanMs, indexed.publishMeanMs),
      ]);
   }
   return [
      `### Entity fingerprints: cost per load (#1727)`,
      "",
      `One ${fp[0]!.preset} package published under new names, each publish one load: \`plain\` has no \`#(index)\`, \`indexed\` tags the four indexable dimensions of every source. Fingerprinted dimensions and the worker's entities plan (fingerprint compiles included) are means over the "Package entities computed" log lines; the phases are means from \`publisher_package_load_phase_duration_ms\`; publish is client-side wall time. All in ms per load.`,
      "",
      table(
         [
            "variant",
            "loads",
            "fingerprinted dims",
            "entities plan",
            "worker",
            "entities",
            "index_upstreams",
            "total",
            "publish",
         ],
         rows,
      ),
      "",
   ];
}

/** Ops of the catalog probe that name one package (or one environment). */
const PROBE_PER_PACKAGE = ["env_get", "pkg_get", "models", "versions", "query"];

/** scale --store-postgres: catalog statements, rows and pages per request, and S7. */
function catalogSection(steps: FleetEntry[], verdicts: Verdict[]): string[] {
   const probed = steps.filter((e) => e.catalog?.ops);
   if (probed.length === 0) {
      verdicts.push(
         notMeasured(
            "S7 a one-package request reads only that package's rows",
            "needs --store-postgres (docs/load-test.md)",
         ),
      );
      return [];
   }
   const ops = Object.keys(probed[0]!.catalog!.ops!);
   const cell = (e: FleetEntry, op: string): string => {
      const c = e.catalog?.ops?.[op];
      if (!c) return "–";
      const cell = `${num(c.statements, 1)} / ${num(c.rows, 1)} / ${num(c.blocks, 0)}`;
      return c.failed ? `${cell} (${c.failed} failed)` : cell;
   };
   const first = probed[0]!;
   const last = probed.at(-1)!;
   const nRatio = (last.step ?? 1) / (first.step ?? 1);
   for (const op of ops) {
      const a = first.catalog!.ops![op];
      const b = last.catalog!.ops![op];
      if (!a || !b) continue;
      if (a.failed || b.failed) {
         // A failed request reads nothing, so its figures prove nothing.
         verdicts.push([
            `S7 ${op}`,
            `${a.failed} and ${b.failed} of ${a.requests} requests failed or were not counted`,
            "no data",
         ]);
         continue;
      }
      if (PROBE_PER_PACKAGE.includes(op)) {
         verdicts.push(
            growth(
               `S7 ${op}: statements/request flat in N`,
               a.statements,
               b.statements,
               FLAT_RATIO,
               "stmts",
               1,
            ),
            growth(
               `S7 ${op}: rows/request flat in N`,
               a.rows,
               b.rows,
               FLAT_RATIO,
               "rows",
               1,
            ),
         );
      } else {
         verdicts.push(
            growth(
               `S7 ${op}: rows/request grow no faster than N`,
               a.rows,
               b.rows,
               nRatio,
               "rows",
               1,
            ),
         );
      }
   }
   return [
      `Catalog cost per request on the Postgres store (pg_stat_statements; statements / rows / shared pages touched), each op sent ${probed[0]!.catalog!.ops![ops[0]!]?.requests ?? "?"} times alone after the k6 run, less the idle server's own statements:`,
      "",
      table(
         ["op", ...probed.map((e) => `N=${e.step}`)],
         ops.map((op) => [op, ...probed.map((e) => cell(e, op))]),
      ),
      "",
   ];
}

const mibOf = (b: number | undefined): string =>
   b === undefined || !Number.isFinite(b) ? "–" : (b / 2 ** 20).toFixed(2);

/**
 * The 0.31.0 plan's M0: memory per loaded version, and the versions a byte
 * budget (D27) of each size would hold at that cost.
 */
function m0Section(run: LoadedRun): string[] {
   if (run.m0.length === 0) return [];
   const out = [
      "### M0: memory per loaded version",
      "",
      "One package published as many versions, the server restarted warm, then versions loaded one by one (a query names each). Memory is the median of three samples a second after each step. RSS is from ps; heap is `publisher_heap_used_bytes`; external is RSS less the heap (what `publisher_memory_native_bytes` reports). The retained columns are the main thread's after a full garbage collection: its heap, and the part of it that is memory outside the heap its objects own. The loaded count is what `/status` reports; a warm start may already hold the `latest` version. The last two rows are the same server once every loaded version has answered eight more queries, and once every version but one is deleted.",
      "",
   ];
   for (const m of run.m0) {
      out.push(
         `**${m.preset}, ${m.shape}** (up to ${m.points.at(-1)?.versions ?? 0} versions; published in ${m.publishMs} ms${m.failures.length ? `; ${m.failures.length} failures: ${m.failures.slice(0, 3).join("; ")}` : ""}${m.stopped ? `; stopped early: ${m.stopped}` : ""})`,
         "",
         table(
            [
               "versions asked",
               "loaded",
               "RSS MiB",
               "heap MiB",
               "load workers' heap MiB",
               "external MiB",
               "retained heap MiB",
               "of it, external MiB",
               "load ms",
            ],
            (
               [
                  ["0 (warm start)", m.idle, "–"],
                  ...m.points.map((p) => [
                     String(p.versions),
                     p,
                     String(p.loadMs),
                  ]),
                  ["then queried", m.queried, "–"],
                  ["then all but one deleted", m.freed, "–"],
               ] as Array<[string, M0Result["idle"] | undefined, string]>
            ).flatMap(([label, p, loadMs]) =>
               p
                  ? [
                       [
                          label,
                          String(p.loaded),
                          mibOf(p.rssBytes),
                          mibOf(p.heapBytes),
                          mibOf(p.loadWorkerHeapBytes),
                          mibOf(p.externalBytes),
                          mibOf(p.retained?.heapBytes),
                          mibOf(p.retained?.externalBytes),
                          loadMs,
                       ],
                    ]
                  : [],
            ),
         ),
         "",
      );
   }
   out.push(
      "Per loaded version (least-squares slope of memory over versions loaded), and the loaded versions a memory budget holds at that cost, which is what a default for `packageLoad.loadedVersionsMaxBytes` (0.31.0 plan, D27) is read from:",
      "",
      table(
         [
            "package, shape",
            "RSS MiB/version",
            "heap MiB/version",
            "external MiB/version",
            "retained heap MiB/version",
            ...BUDGETS.map((b) => `versions in ${b / 2 ** 20} MiB`),
         ],
         run.m0.map((m) => [
            `${m.preset}, ${m.shape}`,
            mibOf(m.perVersion.rss),
            mibOf(m.perVersion.heap),
            mibOf(m.perVersion.external),
            mibOf(m.perVersion.retainedHeap),
            ...BUDGETS.map((b) =>
               String(versionsWithin(b, m.perVersion.rss) ?? "–"),
            ),
         ]),
      ),
      "",
      "A slope at or below zero (–) means the steps were too small for the allocator to show growth: run at a larger `--version-steps`. The encoded size of a saved compiled model is measured apart (tests/perf/compiled-model-size.ts).",
      "",
   );
   return out;
}

function churnSection(run: LoadedRun, e: FleetEntry): string[] {
   const rows = (run.ops.get(e) ?? []).filter((r) => r.count > 0);
   const dur = run.context.preset.durationS;
   const out = [`### churn — ${e.packages} packages, ${e.label}`, ""];
   const q = rows.filter((r) => r.tags.op === "query" && !r.tags.churner);
   out.push(
      table(
         ["window", "reqs", "req/s", "p50", "p95", "p99", "max", "err %"],
         q.map((r) => [r.tags.window ?? "", ...statCells(r, dur)]),
      ),
      "",
   );
   const churners = rows
      .filter((r) => r.tags.churner)
      .sort((a, b) => a.tags.churner!.localeCompare(b.tags.churner!));
   out.push(
      table(
         [
            "churner",
            "op",
            "reqs",
            "req/s",
            "p50",
            "p95",
            "p99",
            "max",
            "err %",
         ],
         churners.map((r) => [
            r.tags.churner!,
            r.tags.op!,
            ...statCells(r, dur),
         ]),
      ),
      "",
      "Reloads here are of published versions, which a reload answers unchanged: the reloader exercises the route, not a recompile (docs/load-test.md).",
      "",
   );
   const base = findOp(rows, "query", { window: "baseline" });
   const churn = findOp(rows, "query", { window: "churn" });
   const churnFail = Math.max(0, ...churners.map((r) => r.failRate));
   const waiting = e.samples["publisher_db_sessions_waiting"]?.max;
   const rss = e.samples["server_rss_bytes"];
   out.push(
      ...verdictTable([
         growth("C1 query p95 under churn", base?.p95, churn?.p95, FLAT_RATIO),
         [
            "C2 churner ops do not fail",
            `max err ${pct(churnFail)}%`,
            churners.length === 0
               ? "no data"
               : churnFail === 0
                 ? "holds"
                 : "FAILS",
         ],
         notMeasured(
            "C3 no growth that does not come back",
            rss
               ? `RSS first ${mib(rss.first)}, peak ${mib(rss.max)}, last ${mib(rss.last)} MiB; a soak decides`
               : "a soak decides",
         ),
         [
            "C4 pools and slots do not saturate",
            `sessions waiting max ${num(waiting, 0)}, rejections ${rejections(e)}`,
            (waiting ?? 0) === 0 && rejections(e) === 0 ? "holds" : "FAILS",
         ],
      ]),
   );
   return out;
}

/** The duckdb and storage scenarios: every check, then every figure. */
function checksSection(run: LoadedRun): string[] {
   const out: string[] = [];
   for (const scenario of ["duckdb", "storage"] as const) {
      const checks = run.checks.filter((c) => c.scenario === scenario);
      if (checks.length === 0) continue;
      const cell = (s: string): string => s.replace(/[|\n]/g, " ");
      const tally = new Map<string, number>();
      for (const c of checks) {
         tally.set(c.outcome, (tally.get(c.outcome) ?? 0) + 1);
      }
      out.push(
         `## Scenario: ${scenario}`,
         "",
         `${[...tally].map(([outcome, n]) => `${n} ${outcome}`).join(", ")}. "pending" waits for work that has not landed; "not judged" is a question this run or this machine cannot answer; "not measured" is a check whose reading did not come; "reported" is a figure with no bar. None of the four is a pass. Memory is judged on Linux only.`,
         "",
         table(
            ["", "check", "outcome", "answered", "refused", "measured"],
            checks.map((c) => [
               c.id,
               cell(c.claim),
               c.outcome,
               String(c.answered ?? "–"),
               String(c.refused ?? "–"),
               cell(c.detail),
            ]),
         ),
         "",
         table(
            ["figure", "value"],
            checks.flatMap((c) =>
               Object.entries(c.figures).map(([k, v]) => [k, num(v, 2)]),
            ),
         ),
         "",
      );
   }
   return out;
}

export function buildFleetReport(dir: string): string {
   const run = loadRun(dir);
   const c = run.context;
   const out: string[] = [];
   out.push(`# Publisher fleet run — ${c.startedAt}`, "");
   out.push(
      `Server **${c.server}** (reports version ${c.publisherVersion}); harness at \`${c.gitSha.slice(0, 12)}\`${c.gitDirty ? " (dirty)" : ""}; size \`${c.size}\`.`,
      "",
   );
   const m = c.machine;
   out.push(
      table(
         ["item", "value"],
         [
            ["command", `\`${c.command}\``],
            ["machine", `${m.cpu}, ${m.cores} cores, ${m.memGiB} GiB, ${m.os}`],
            [
               "load avg start → end",
               `${m.loadAvgStart.join(" / ")} → ${(m.loadAvgEnd ?? []).join(" / ")}`,
            ],
            [
               "runtimes",
               Object.entries(c.runtimes)
                  .map(([k, v]) => `${k} ${v}`)
                  .join("; "),
            ],
            ...Object.entries(c.serverEnv).map(([scenario, env]) => [
               `server env (${scenario})`,
               Object.entries(env)
                  .map(([k, v]) => `${k}=${v}`)
                  .join("; "),
            ]),
            ["preset", `\`${JSON.stringify(c.preset)}\``],
         ],
      ),
      "",
   );
   if (run.entries.length > 0)
      out.push(
         "## Resources",
         "",
         resourcesTable(run),
         "",
         "RSS is the server process's (ps: the largest process the runner started, so an npx wrapper is not counted), sampled each second. Heap, event-loop delay, query slots, database sessions and DuckDB instances are the server's own /metrics gauges: – where the server does not export one (0.25.5 exports none of the event-loop or session gauges). Rejections are counter deltas over the run. Catalog statements per request (and, in brackets, the store's peak open connections) are counted only when the run put the catalog on Postgres (`--store-postgres`): Publisher exports no such metric, so the harness reads pg_stat_statements; k6 requests include setup and warm-up.",
         "",
      );
   const tenants = run.entries.filter((e) => e.scenario === "tenants");
   if (tenants.length > 0) {
      out.push("## Scenario: tenants", "");
      for (const e of tenants) out.push(...tenantsSection(run, e));
   }
   out.push(...scaleSection(run), ...checksSection(run));
   const churn = run.entries.filter((e) => e.scenario === "churn");
   if (churn.length > 0) {
      out.push("## Scenario: churn", "");
      for (const e of churn) out.push(...churnSection(run, e));
   }
   const failed = run.entries.filter(
      (e) =>
         e.k6ExitCode !== 0 || e.loadErrorsAfter !== 0 || !run.summaries.has(e),
   );
   if (failed.length > 0) {
      out.push("## Problems", "");
      for (const e of failed) {
         out.push(
            `- ${e.scenario} ${e.label}: k6 exit ${e.k6ExitCode}${e.k6ExitCode === 99 ? " (error-rate threshold crossed)" : ""}${run.summaries.has(e) ? "" : ", no k6 summary"}, ${e.loadErrorsAfter} load errors after; see ${e.k6Log}.`,
         );
      }
      out.push("");
   }
   out.push(
      "Latencies are client-side k6 `http_req_duration` in ms, measured phase only (warm-up excluded).",
      "",
   );
   return out.join("\n");
}

export function writeFleetReport(dir: string): string {
   const report = buildFleetReport(dir);
   writeFileSync(path.join(dir, "report.md"), report);
   return report;
}

if (import.meta.main) {
   const dir = process.argv[2];
   if (!dir) {
      console.error("usage: bun perf/fleet-report.ts <results-dir>");
      process.exit(2);
   }
   console.log(writeFleetReport(path.resolve(dir)));
}
