// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Old-versus-new: run fleet scenarios against a released Publisher (by
// default the last release before the catalog became the system of record;
// see docs/load-test.md) and against this checkout's build, on the same
// generated data and the same machine, one after the other, and write a
// side-by-side compare.md.
//
//   bun perf/compare.ts [--baseline 0.25.5] [--scenarios scale,tenants] [fleet options…]
//
// Every other option goes to both runs unchanged (perf/fleet.ts --help).
// The release is installed under results/releases/<version> and run under
// Bun like this checkout; --release-runtime npx runs it through npx under
// Node instead (download it first, `npx --yes @malloy-publisher/server@<v>
// --help`, so the download is not counted as boot).

import { spawn } from "bun";
import { mkdirSync, writeFileSync } from "fs";
import path from "path";
import {
   findOp,
   loadRun,
   mib,
   PER_PACKAGE_OPS,
   type LoadedRun,
} from "./fleet-report.ts";
import { ms, table } from "./report.ts";
import type { FleetEntry } from "./fleet.ts";
import { BASELINE_BARS } from "./lib/drive.ts";
import { JUDGES_MEMORY } from "./lib/load-context.ts";

const K6_DIR = path.resolve(import.meta.dir, "..");
export const DEFAULT_BASELINE = "0.25.5";

function parse(argv: string[]): {
   baseline: string;
   scenarios: string;
   rest: string[];
   out: string;
} {
   let baseline = DEFAULT_BASELINE;
   let scenarios = "scale,tenants";
   let out: string | undefined;
   const rest: string[] = [];
   for (let i = 0; i < argv.length; i++) {
      const a = argv[i]!;
      if (a === "--help" || a === "-h") {
         console.log(
            "usage: bun perf/compare.ts [--baseline <version>] [--scenarios scale,tenants] [--out DIR] [fleet options]",
         );
         process.exit(0);
      }
      if (a === "--baseline") baseline = argv[++i]!;
      else if (a === "--scenarios") scenarios = argv[++i]!;
      else if (a === "--out") out = argv[++i]!;
      else if (a === "--server")
         throw new Error("--server is set by compare.ts itself");
      else if (a === "--store-postgres")
         // The release has no Postgres store, so the two sides would read
         // different stores and the comparison would not be like for like.
         throw new Error(
            "--store-postgres is for fleet.ts runs of this checkout; a comparison keeps both sides on the default store",
         );
      else rest.push(a);
   }
   const stamp = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
   return {
      baseline,
      scenarios,
      rest,
      out: path.resolve(
         out ??
            path.join(
               K6_DIR,
               "results",
               `compare-${baseline}-vs-local-${stamp}`,
            ),
      ),
   };
}

async function runFleet(args: string[]): Promise<number> {
   const proc = spawn(
      ["bun", path.join(import.meta.dir, "fleet.ts"), ...args],
      {
         cwd: K6_DIR,
         stdout: "inherit",
         stderr: "inherit",
      },
   );
   return await proc.exited;
}

const key = (e: FleetEntry): string => `${e.scenario}/${e.label}`;

const cmp = (a: number | undefined, b: number | undefined): string =>
   a === undefined || b === undefined || a <= 0
      ? "–"
      : `${(b / a).toFixed(2)}×`;

interface Compared {
   figure: string;
   was?: number;
   now?: number;
   /** `holds` or `–` where nothing is wrong. */
   verdict: string;
}

/** Every figure either side has, held to the bars set against the baseline. */
function compareFigures(old: LoadedRun, cur: LoadedRun): Compared[] {
   const [before, after] = [old, cur].map(
      (run) => new Map(run.checks.flatMap((c) => Object.entries(c.figures))),
   ) as [Map<string, number>, Map<string, number>];
   const figures = new Set([...after.keys(), ...before.keys()]);
   // A bar whose check ran and that neither side has a figure for is no data,
   // not a pass. Off Linux no memory is read (lib/proc.ts), so none is missing.
   const ran = new Set(
      [...old.checks, ...cur.checks]
         .filter((c) => c.outcome !== "pending")
         .map((c) => c.id),
   );
   for (const [bar] of BASELINE_BARS) {
      if (
         ran.has(bar.split(" ")[0]!) &&
         (JUDGES_MEMORY || !bar.includes("MiB")) &&
         ![...figures].some((f) => f.startsWith(bar))
      ) {
         figures.add(bar);
      }
   }
   return [...figures].map((figure) => {
      const was = before.get(figure);
      const now = after.get(figure);
      const bar = BASELINE_BARS.find(([p]) => figure.startsWith(p))?.[1];
      const verdict =
         bar === undefined
            ? "–"
            : was === undefined || was <= 0 || now === undefined
              ? "no data"
              : now <= was * bar || (/ ms/.test(figure) && now - was < 5)
                ? "holds"
                : `OVER ${bar}×`;
      return { figure, was, now, verdict };
   });
}

/**
 * What makes a comparison fail: the new build's own checks, and the bars
 * against the baseline, one it has no figure for included. What the baseline
 * fails is listed in compare.md and is no fault of this checkout.
 */
export function comparisonFaults(
   old: LoadedRun,
   cur: LoadedRun,
   exits: { old: number; new: number },
): string[] {
   const fails = (run: LoadedRun): boolean =>
      run.checks.some((c) => c.outcome === "FAILS");
   return [
      ...(exits.new !== 0 ? ["this checkout's run failed"] : []),
      // With no failing check to explain it, the baseline's run broke.
      ...(exits.old !== 0 && !fails(old) ? ["the baseline's run broke"] : []),
      ...compareFigures(old, cur)
         .filter((f) => f.verdict !== "–" && f.verdict !== "holds")
         .map((f) => `${f.figure}: ${f.verdict}`),
   ];
}

/** The duckdb and storage scenarios side by side. */
function checksCompare(old: LoadedRun, cur: LoadedRun): string[] {
   const num2 = (v: number | undefined): string =>
      v === undefined ? "–" : v.toFixed(2);
   const rows = compareFigures(old, cur).map((f) => [
      f.figure,
      num2(f.was),
      num2(f.now),
      cmp(f.was, f.now),
      f.verdict,
   ]);
   const counts = cur.checks
      .filter((c) => c.answered !== undefined)
      .map((c) => {
         const was = old.checks.find(
            (o) => o.id === c.id && o.claim === c.claim,
         );
         const both = (r?: typeof c): string[] => [
            String(r?.answered ?? "–"),
            String(r?.refused ?? "–"),
         ];
         return [c.id, c.claim, ...both(was), ...both(c)];
      });
   const failing = (run: LoadedRun): string[] =>
      run.checks
         .filter((c) => c.outcome === "FAILS")
         .map((c) => `- ${c.id} ${c.outcome}: ${c.claim}: ${c.detail}`);
   const list = (what: string, items: string[]): string[] => [
      `**${what}**${items.length ? "" : ": none"}`,
      "",
      ...(items.length ? [...items, ""] : []),
   ];
   return [
      "## duckdb and storage",
      "",
      ...list("Failing on the baseline", failing(old)),
      ...list("Failing on this checkout", failing(cur)),
      "Right answers, and requests a 503 refused:",
      "",
      table(
         [
            "",
            "check",
            "answered old",
            "refused old",
            "answered new",
            "refused new",
         ],
         counts,
      ),
      "",
      table(["figure", "old", "new", "new/old", "verdict"], rows),
      "",
      "Runs on GitHub's hosted machines varied by 10 to 20%; other machines have not been measured. Read a single result near its bar as undecided.",
      "",
   ];
}

export function buildCompare(old: LoadedRun, cur: LoadedRun): string {
   const out: string[] = [];
   out.push(
      `# Old versus new: ${old.context.server} (${old.context.publisherVersion}) → ${cur.context.server} (${cur.context.publisherVersion})`,
      "",
      `Same templates, seed ${cur.context.seed}, size \`${cur.context.size}\`, one machine (${cur.context.machine.cpu}, ${cur.context.machine.cores} cores), runs one after the other. "new/old" below 1× means the new build is faster or smaller.`,
      "",
   );
   const pairs = cur.entries
      .map((e) => [old.entries.find((o) => key(o) === key(e)), e] as const)
      .filter(
         (p): p is readonly [FleetEntry, FleetEntry] => p[0] !== undefined,
      );

   if (pairs.length > 0)
      out.push(
         "## Boot and memory",
         "",
         table(
            [
               "run",
               "boot old",
               "boot new",
               "new/old",
               "warm old",
               "warm new",
               "new/old",
               "RSS warm old MiB",
               "RSS warm new MiB",
               "RSS peak old",
               "RSS peak new",
            ],
            pairs.map(([o, n]) => [
               key(n),
               String(o.bootMs),
               String(n.bootMs),
               cmp(o.bootMs, n.bootMs),
               String(o.warmBootMs ?? "–"),
               String(n.warmBootMs ?? "–"),
               cmp(o.warmBootMs, n.warmBootMs),
               mib(o.rssAfterWarmBootBytes),
               mib(n.rssAfterWarmBootBytes),
               mib(o.samples["server_rss_bytes"]?.max),
               mib(n.samples["server_rss_bytes"]?.max),
            ]),
         ),
         "",
         old.context.server.endsWith("-npx")
            ? "The release ran under Node through npx and this checkout under Bun: every ratio here also compares runtimes, and the old boot includes npx's start-up. Compare curves over N more than single cells, or re-run with --release-runtime bun."
            : "Both ran under Bun (the release installed from npm). Compare curves over N more than single cells: one cell is one sample.",
         "",
      );

   const scale = pairs.filter(([, n]) => n.scenario === "scale");
   if (scale.length > 0) {
      out.push("## scale: p95 ms per op as the environment grows", "");
      const ops = [
         ...new Set(
            scale.flatMap(([, n]) =>
               (cur.ops.get(n) ?? []).map((r) => r.tags.op!),
            ),
         ),
      ];
      out.push(
         table(
            [
               "op",
               ...scale.flatMap(([, n]) => [
                  `old N=${n.step}`,
                  `new N=${n.step}`,
               ]),
               "old growth",
               "new growth",
            ],
            ops.map((op) => {
               const o = scale.map(
                  ([oe]) => findOp(old.ops.get(oe) ?? [], op)?.p95,
               );
               const n = scale.map(
                  ([, ne]) => findOp(cur.ops.get(ne) ?? [], op)?.p95,
               );
               return [
                  `${op}${PER_PACKAGE_OPS.includes(op) ? " *" : ""}`,
                  ...o.flatMap((v, i) => [
                     v === undefined ? "–" : ms(v),
                     n[i] === undefined ? "–" : ms(n[i]!),
                  ]),
                  cmp(o[0], o.at(-1)),
                  cmp(n[0], n.at(-1)),
               ];
            }),
         ),
         "",
         "\\* a per-package op: docs/load-test.md S1 expects its growth to stay near 1× on the new build. Growth is p95 at the largest step over the smallest.",
         "",
      );
   }

   for (const [o, n] of pairs.filter(([, e]) => e.scenario === "tenants")) {
      out.push(
         `## tenants (${n.environments} environments, ${n.packages} packages)`,
         "",
      );
      const rows = (cur.ops.get(n) ?? []).filter(
         (r) => r.tags.tier && r.count > 0,
      );
      out.push(
         table(
            [
               "op",
               "tier",
               "p50 old",
               "p50 new",
               "p95 old",
               "p95 new",
               "p95 new/old",
               "err % old",
               "err % new",
            ],
            rows
               .sort(
                  (a, b) =>
                     a.tags.op!.localeCompare(b.tags.op!) ||
                     a.tags.tier!.localeCompare(b.tags.tier!),
               )
               .map((r) => {
                  const or = findOp(old.ops.get(o) ?? [], r.tags.op!, {
                     tier: r.tags.tier!,
                  });
                  return [
                     r.tags.op!,
                     r.tags.tier!,
                     or ? ms(or.med) : "–",
                     ms(r.med),
                     or ? ms(or.p95) : "–",
                     ms(r.p95),
                     cmp(or?.p95, r.p95),
                     or ? (or.failRate * 100).toFixed(1) : "–",
                     (r.failRate * 100).toFixed(1),
                  ];
               }),
         ),
         "",
      );
   }
   if (old.m0.length > 0 || cur.m0.length > 0) {
      const mibv = (b: number | undefined): string =>
         b === undefined ? "–" : (b / 2 ** 20).toFixed(2);
      out.push("## scale, M0: memory per loaded version", "");
      out.push(
         table(
            [
               "package, shape",
               "RSS MiB/version old",
               "new",
               "new/old",
               "loaded at last step old",
               "new",
            ],
            cur.m0.map((n) => {
               const o = old.m0.find(
                  (m) => m.shape === n.shape && m.preset === n.preset,
               );
               return [
                  `${n.preset}, ${n.shape}`,
                  mibv(o?.perVersion.rss),
                  mibv(n.perVersion.rss),
                  cmp(o?.perVersion.rss, n.perVersion.rss),
                  String(o?.points.at(-1)?.loaded ?? "–"),
                  String(n.points.at(-1)?.loaded ?? "–"),
               ];
            }),
         ),
         "",
      );
   }
   if (cur.checks.length > 0) out.push(...checksCompare(old, cur));
   // docs/load-test.md T4: per-package ops no slower, memory lower.
   const verdicts: string[][] = [];
   const tenantPair = pairs.find(([, n]) => n.scenario === "tenants");
   if (tenantPair) {
      const [o, n] = tenantPair;
      const compared = (cur.ops.get(n) ?? [])
         .filter((r) => r.tags.tier && r.count > 0)
         .map((r) => {
            const or = findOp(old.ops.get(o) ?? [], r.tags.op!, {
               tier: r.tags.tier!,
            });
            if (!or || or.p95 <= 0) return undefined;
            return r.p95 - or.p95 >= 5 ? r.p95 / or.p95 : 1;
         })
         .filter((v): v is number => v !== undefined);
      const worst = compared.length > 0 ? Math.max(...compared) : undefined;
      const rssOld = o.samples["server_rss_bytes"]?.max;
      const rssNew = n.samples["server_rss_bytes"]?.max;
      verdicts.push([
         "T4 tenants p95 new/old ≤ 1.2 for every op and tier (within 5 ms holds)",
         worst === undefined
            ? "no op pair to compare"
            : `worst ${worst.toFixed(2)}×`,
         worst === undefined ? "no data" : worst <= 1.2 ? "holds" : "FAILS",
      ]);
      verdicts.push([
         "T4 RSS peak new < old",
         `${mib(rssOld)} → ${mib(rssNew)} MiB`,
         rssOld === undefined || rssNew === undefined
            ? "no data"
            : rssNew < rssOld
              ? "holds"
              : "FAILS",
      ]);
      out.push(
         "## Verdicts",
         "",
         table(["claim", "measured", "verdict"], verdicts),
         "",
         "A smoke-size comparison decides nothing.",
         "",
      );
   }
   out.push(
      `Raw runs: [old](${path.relative(path.dirname(cur.dir), old.dir)}/report.md), [new](${path.relative(path.dirname(cur.dir), cur.dir)}/report.md).`,
      "",
   );
   return out.join("\n");
}

if (import.meta.main) {
   const o = parse(process.argv.slice(2));
   mkdirSync(o.out, { recursive: true });
   const dataDir = path.join(o.out, "data");
   const oldDir = path.join(o.out, `old-${o.baseline}`);
   const newDir = path.join(o.out, "new-local");
   const common = [o.scenarios, "--data-dir", dataDir, ...o.rest];
   console.log(
      `[compare] baseline ${o.baseline}, then this checkout; results in ${o.out}`,
   );
   const oldExit = await runFleet([
      ...common,
      "--server",
      o.baseline,
      "--out",
      oldDir,
   ]);
   const newExit = await runFleet([
      ...common,
      "--server",
      "local",
      "--out",
      newDir,
   ]);
   for (const [dir, code] of [
      [oldDir, oldExit],
      [newDir, newExit],
   ] as const) {
      if (!(await Bun.file(path.join(dir, "runs.json")).exists())) {
         console.error(
            `[compare] ${dir} has no results (fleet exited ${code}); see its logs`,
         );
         process.exit(1);
      }
   }
   const [old, cur] = [loadRun(oldDir), loadRun(newDir)];
   const faults = comparisonFaults(old, cur, { old: oldExit, new: newExit });
   const result = faults.length
      ? `**The comparison fails:** ${faults.join("; ")}.`
      : "**The comparison holds.**";
   const report = `${buildCompare(old, cur)}\n${result}\n`;
   writeFileSync(path.join(o.out, "compare.md"), report);
   console.log(`\n${report}`);
   console.log(`[compare] results in ${o.out}`);
   if (faults.length > 0) process.exitCode = 1;
}
