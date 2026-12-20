// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Turns a fleet results directory (written by perf/fleet.ts) into report.md:
// the resources each run used, per-op latency (by tier for `tenants`, by
// step for `scale`, by window for `churn`), and a verdict row for every claim
// in perf/CLAIMS.md: holds, FAILS, or not measured by this run. Also the
// loader perf/compare.ts uses.
//
//   bun perf/fleet-report.ts <results-dir>

import { existsSync, readFileSync, writeFileSync } from "fs";
import path from "path";
import type { FleetContext, FleetEntry } from "./fleet.ts";
import { ms, opRows, pct, table, type OpRow, type Summary } from "./report.ts";

/** CLAIMS.md S1, S5, C1: largest over smallest (or churn over baseline). */
export const FLAT_RATIO = 1.5;
/** CLAIMS.md S3, S4: warm start and RSS after it, largest step over smallest. */
export const BOOT_RATIO = 2;
/**
 * A ratio judged on milliseconds that differ by less than this holds: at a
 * few milliseconds, 3 → 5 ms is timer noise, not growth.
 */
export const FLOOR_MS = 5;
/** Ops that touch one package (or one environment) and must stay flat in N. */
export const PER_PACKAGE_OPS = [
   "env_get",
   "pkg_get",
   "models",
   "versions",
   "query_hot",
   "query_any",
];
/** Ops that read the whole environment or server: may grow with N, no faster. */
export const LISTING_OPS = ["pkg_list", "status"];

export interface LoadedRun {
   dir: string;
   context: FleetContext;
   entries: FleetEntry[];
   ops: Map<FleetEntry, OpRow[]>;
   summaries: Map<FleetEntry, Summary>;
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
   return { dir, context, entries, ops, summaries };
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
   if (r === undefined || after === undefined || before === undefined) {
      return [claim, measured, "no data"];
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
   `Claims (perf/CLAIMS.md). A ratio of milliseconds within ${FLOOR_MS} ms holds whatever its ratio. A smoke-size run is too short and too small for any verdict to mean anything.`,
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
         "rejections",
      ],
      rows,
   );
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
   if (steps.length === 0) return [];
   const out = ["## Scenario: scale", ""];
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
   out.push(...verdictTable(verdicts));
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
      "Reloads here are of published versions, which a reload answers unchanged: the reloader exercises the route, not a recompile (CLAIMS.md).",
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
   out.push("## Resources", "", resourcesTable(run), "");
   out.push(
      "RSS is the server process's (ps: the largest process the runner started, so an npx wrapper is not counted), sampled each second. Heap, event-loop delay, query slots, database sessions and DuckDB instances are the server's own /metrics gauges: – where the server does not export one (0.25.5 exports none of the event-loop or session gauges). Rejections are counter deltas over the run. Catalog statements per request are not reported: Publisher exports no such metric yet (see CLAIMS.md).",
      "",
   );
   const tenants = run.entries.filter((e) => e.scenario === "tenants");
   if (tenants.length > 0) {
      out.push("## Scenario: tenants", "");
      for (const e of tenants) out.push(...tenantsSection(run, e));
   }
   out.push(...scaleSection(run));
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
