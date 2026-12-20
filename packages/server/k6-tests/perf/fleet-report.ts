// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Turns a fleet results directory (written by perf/fleet.ts) into report.md:
// the resources each run used, per-op latency (by tier for `tenants`, by
// step for `scale`, by window for `churn`), and the verdict on each claim in
// perf/CLAIMS.md the run can speak to. Also the loader perf/compare.ts uses.
//
//   bun perf/fleet-report.ts <results-dir>

import { readFileSync, writeFileSync } from "fs";
import path from "path";
import type { FleetContext, FleetEntry } from "./fleet.ts";
import { ms, opRows, pct, table, type OpRow, type Summary } from "./report.ts";

/** CLAIMS.md S1: a per-package op's p95 at the largest step over the smallest. */
export const FLAT_RATIO = 1.5;
/** CLAIMS.md S3/S4: warm start and RSS after it, largest step over smallest. */
export const BOOT_RATIO = 2;
/** Ops that touch one package (or one environment) and must stay flat in N. */
export const PER_PACKAGE_OPS = [
   "env_get",
   "pkg_get",
   "models",
   "versions",
   "query_hot",
   "query_any",
];

export interface LoadedRun {
   dir: string;
   context: FleetContext;
   entries: FleetEntry[];
   ops: Map<FleetEntry, OpRow[]>;
   summaries: Map<FleetEntry, Summary>;
}

const readJson = <T>(p: string): T => JSON.parse(readFileSync(p, "utf8")) as T;

export function loadRun(dir: string): LoadedRun {
   const context = readJson<FleetContext>(path.join(dir, "context.json"));
   const entries = readJson<FleetEntry[]>(path.join(dir, "runs.json"));
   const ops = new Map<FleetEntry, OpRow[]>();
   const summaries = new Map<FleetEntry, Summary>();
   for (const e of entries) {
      const s = readJson<Summary>(path.join(dir, e.summary));
      summaries.set(e, s);
      ops.set(e, opRows(s));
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
         mib(g("tree_rss_bytes")?.max),
         mib(g("tree_rss_bytes")?.last),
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

function tenantsSection(run: LoadedRun, e: FleetEntry): string[] {
   const rows = (run.ops.get(e) ?? []).filter((r) => r.count > 0);
   const seconds = windowSeconds(
      run.summaries.get(e),
      run.context.preset.durationS,
   );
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
   const s = run.summaries.get(e);
   const dropped = s?.metrics["dropped_iterations"]?.["count"];
   const toolErr = s?.metrics["perf_tool_errors"]?.["value"];
   const notes: string[] = [];
   if (typeof dropped === "number" && dropped > 0) {
      notes.push(
         `- k6 dropped ${dropped} iterations: the arrival rate was not sustained.`,
      );
   }
   if (typeof toolErr === "number" && toolErr > 0) {
      notes.push(
         `- ${pct(toolErr)}% of get_context calls returned a tool error (they answer 200).`,
      );
   }
   // T1: the cold tail does not slow the hot set beyond what a cold load costs.
   const hot = findOp(rows, "query", { tier: "hot" });
   const cold = findOp(rows, "query", { tier: "cold" });
   if (hot && cold) {
      notes.push(
         `- query p95, cold tail over hot set: ${x(ratio(cold.p95, hot.p95))} (hot p95 ${ms(hot.p95)} ms).`,
      );
   }
   return notes.length > 0 ? [...out, ...notes, ""] : out;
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
            "first get ms",
            "first query ms",
            "versions ms",
            "load errors",
         ],
         steps.map((e) => [
            String(e.step),
            String(e.bootMs),
            String(e.warmBootMs ?? "–"),
            mib(e.rssAfterBootBytes),
            mib(e.rssAfterWarmBootBytes),
            String(e.firstTouch?.pkgGetMs ?? "–"),
            String(e.firstTouch?.queryMs ?? "–"),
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
   const verdicts: string[][] = [];
   const p95Rows = ops.map((op) => {
      const cells = steps.map((e) => findOp(run.ops.get(e) ?? [], op));
      const r = ratio(cells.at(-1)?.p95, cells[0]?.p95);
      if (PER_PACKAGE_OPS.includes(op)) {
         verdicts.push([
            `S1 ${op} flat in N`,
            `p95 ×${num(r, 2)} for N ×${num(nRatio, 0)}`,
            r === undefined ? "no data" : r <= FLAT_RATIO ? "holds" : "FAILS",
         ]);
      }
      if (op === "pkg_list") {
         verdicts.push([
            "S2 list grows no faster than the page (v0: than N)",
            `p95 ×${num(r, 2)} for N ×${num(nRatio, 0)}`,
            r === undefined ? "no data" : r <= nRatio ? "holds" : "FAILS",
         ]);
      }
      return [
         op,
         ...cells.map((c) => (c ? `${ms(c.med)} / ${ms(c.p95)}` : "–")),
         x(r),
      ];
   });
   out.push(
      "p50 / p95 ms per op at each step, and the p95 ratio of the largest step to the smallest:",
      "",
      table(["op", ...steps.map((e) => `N=${e.step}`), "p95 ×"], p95Rows),
      "",
   );
   const warm = ratio(last.warmBootMs, first.warmBootMs);
   verdicts.push([
      "S3 warm start bounded in N",
      `×${num(warm, 2)} for N ×${num(nRatio, 0)}`,
      warm === undefined ? "no data" : warm <= BOOT_RATIO ? "holds" : "FAILS",
   ]);
   const rss = ratio(last.rssAfterWarmBootBytes, first.rssAfterWarmBootBytes);
   verdicts.push([
      "S4 memory after warm start bounded in N",
      `×${num(rss, 2)} for N ×${num(nRatio, 0)}`,
      rss === undefined ? "no data" : rss <= BOOT_RATIO ? "holds" : "FAILS",
   ]);
   const touch = ratio(last.firstTouch?.queryMs, first.firstTouch?.queryMs);
   verdicts.push([
      "S5 first touch of a cold package flat in N",
      `×${num(touch, 2)} for N ×${num(nRatio, 0)}`,
      touch === undefined ? "no data" : touch <= FLAT_RATIO ? "holds" : "FAILS",
   ]);
   out.push(
      `Claims (perf/CLAIMS.md; thresholds: flat ≤ ${FLAT_RATIO}×, bounded ≤ ${BOOT_RATIO}×). A smoke-size run is too short and too small for a verdict to mean anything:`,
      "",
      table(["claim", "measured", "verdict"], verdicts),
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
   const base = findOp(rows, "query", { window: "baseline" });
   const churn = findOp(rows, "query", { window: "churn" });
   out.push(
      `- C1 query latency under churn: p50 ${x(ratio(churn?.med, base?.med))}, p95 ${x(ratio(churn?.p95, base?.p95))} of the baseline window.`,
   );
   const rss = e.samples["tree_rss_bytes"];
   if (rss) {
      out.push(
         `- C3 RSS over the run: first ${mib(rss.first)} MiB, peak ${mib(rss.max)} MiB, last ${mib(rss.last)} MiB (a soak, not this run, decides a leak).`,
      );
   }
   out.push("");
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
         rows
            .filter((r) => r.tags.churner)
            .sort((a, b) => a.tags.churner!.localeCompare(b.tags.churner!))
            .map((r) => [r.tags.churner!, r.tags.op!, ...statCells(r, dur)]),
      ),
      "",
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
            [
               "server env",
               Object.entries(c.serverEnv)
                  .map(([k, v]) => `${k}=${v}`)
                  .join("; "),
            ],
            ["preset", `\`${JSON.stringify(c.preset)}\``],
         ],
      ),
      "",
   );
   out.push("## Resources", "", resourcesTable(run), "");
   out.push(
      "RSS is the server process tree's (ps), sampled each second; heap, event-loop delay, query slots, database sessions and DuckDB instances are the server's own /metrics gauges (– where the server does not export one). Rejections are counter deltas over the run. Catalog queries per request are not reported: Publisher exports no per-request store-query metric yet (see CLAIMS.md).",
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
      (e) => e.k6ExitCode !== 0 || e.loadErrorsAfter > 0,
   );
   if (failed.length > 0) {
      out.push("## Problems", "");
      for (const e of failed) {
         out.push(
            `- ${e.scenario} ${e.label}: k6 exit ${e.k6ExitCode}${e.k6ExitCode === 99 ? " (error-rate threshold crossed)" : ""}, ${e.loadErrorsAfter} load errors after; see ${e.k6Log}.`,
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
