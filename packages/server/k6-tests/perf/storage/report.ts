// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The before-and-after tables, from the result files of one release or two.
//
//   bun report.ts --out DIR [--before image-0.30.0] [--after image-0.31.0] [--recompile npm-0.30.0-linux,npm-0.31.0-linux]
//
// A figure is the median of its runs, with the lowest and highest in brackets. A change counts only
// when the two ranges do not touch: otherwise it says "within the spread". A case that one release
// has no result for says "not run".
import { existsSync, readdirSync, readFileSync } from "fs";
import path from "path";
import { arg, quantile, round } from "./common.ts";

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- result files of several shapes
type Json = Record<string, any>;
const root = path.resolve(arg("out"));
const releases = [arg("before", "image-0.30.0"), arg("after", "image-0.31.0")];
const profiles = arg("recompile", "npm-0.30.0-linux,npm-0.31.0-linux").split(
   ",",
);
const titles = releases.map((r) => r.replace(/^(image|npm)-/, ""));

const dirs = (release: string): string[] =>
   existsSync(path.join(root, release))
      ? readdirSync(path.join(root, release)).sort()
      : [];
/** The finished runs in one folder whose name fits. */
function runs(release: string, dir: string, fits: RegExp): Json[] {
   const at = path.join(root, release, dir);
   if (!existsSync(at)) return [];
   return readdirSync(at)
      .filter((f) => f.endsWith(".json") && fits.test(f.slice(0, -5)))
      .map((f) => JSON.parse(readFileSync(path.join(at, f), "utf8")) as Json);
}
const union = (names: string[][]): string[] =>
   [...new Set(names.flat())].sort();

interface Figure {
   mid: number;
   low: number;
   high: number;
   n: number;
}
function figure(values: unknown[]): Figure | undefined {
   const v = values
      .filter((x): x is number => typeof x === "number" && Number.isFinite(x))
      .sort((a, b) => a - b);
   if (!v.length) return undefined;
   const mid =
      v.length % 2
         ? v[v.length >> 1]!
         : (v[v.length / 2 - 1]! + v[v.length / 2]!) / 2;
   return { mid, low: v[0]!, high: v.at(-1)!, n: v.length };
}
const show = (x: number): string =>
   Math.abs(x) >= 100
      ? String(Math.round(x))
      : Math.abs(x) >= 10
        ? x.toFixed(1)
        : x.toFixed(2);
const cell = (f?: Figure): string =>
   !f
      ? "not run"
      : f.n === 1
        ? `${show(f.mid)} (one run)`
        : `${show(f.mid)} (${show(f.low)} to ${show(f.high)})`;
function change(a?: Figure, b?: Figure): string {
   if (!a || !b) return "";
   if (a.low <= b.high && b.low <= a.high) return "within the spread";
   if (a.mid === 0) return "";
   const by = Math.round((b.mid / a.mid - 1) * 100);
   return `${by > 0 ? "+" : ""}${by}%${a.n < 3 || b.n < 3 ? ", fewer than three runs" : ""}`;
}
const table = (
   title: string,
   note: string,
   head: string[],
   rows: string[][],
): void => {
   if (!rows.length) return console.log(`\n## ${title}\n\nNo results yet.`);
   console.log(
      `\n## ${title}\n${note ? `\n${note}\n` : ""}\n| ${head.join(" | ")} |\n|${head.map(() => " --- ").join("|")}|`,
   );
   for (const r of rows) console.log(`| ${r.join(" | ")} |`);
};
type Measure = [string, (r: Json) => unknown];
/** One row for each measure: the two releases, and the change. */
const compare = (
   label: string,
   by: Json[][],
   measures: Measure[],
): string[][] =>
   measures.flatMap(([m, of]) => {
      const f = by.map((r) => figure(r.map(of)));
      return f.some(Boolean)
         ? [[label, m, ...f.map(cell), change(f[0], f[1])]]
         : [];
   });
const head = ["Case", "Measure", ...titles, "Change"];

// ── Which results may not be used ──
const faults: string[] = [];
let files = 0;
for (const release of [...releases, ...profiles])
   for (const d of dirs(release)) {
      for (const f of readdirSync(path.join(root, release, d)).filter(
         (f) => f.endsWith(".json") && !/summary|calibrate/.test(f),
      )) {
         files++;
         const r = JSON.parse(
            readFileSync(path.join(root, release, d, f), "utf8"),
         ) as Json;
         const counted = [
            r.all?.others,
            r.steady?.queries,
            r.event?.queries,
            r.all ? undefined : r.steady?.others,
            r.during?.others,
         ];
         const wrong =
            (typeof r.wrong === "number" ? r.wrong : (r.wrong?.length ?? 0)) +
            counted.reduce((n, c) => n + (c?.wrongCount ?? 0), 0) +
            ((r.queries as Json[] | undefined)?.filter((q) => q.wrong).length ??
               0);
         if (wrong) faults.push(`${release}/${d}/${f}: ${wrong} wrong answers`);
         if (r.killed) faults.push(`${release}/${d}/${f}: killed for memory`);
         if ((r.generatorLateMs ?? 0) > 100)
            faults.push(
               `${release}/${d}/${f}: the load generator was ${r.generatorLateMs} ms late`,
            );
      }
   }
console.log(
   `# Before and after: ${titles.join(" and ")}\n\nFrom ${files} finished runs.`,
);
console.log(
   faults.length
      ? `\n**Look at these first:**\n${faults.map((f) => `- ${f}`).join("\n")}`
      : "No wrong answer, no server killed for memory, and no other job seen at the start of a run.",
);

// ── 1. Start ──
const starts = union(
   releases.map((r) => dirs(r).filter((d) => d.startsWith("start-"))),
);
table(
   "1. Start-up time",
   `Compare "every version has answered". At ready, 0.30.0 has still to compile most versions; 0.31.0 has every version saved, and reads each from disk at its first query, so its memory fills only then. A case is size-count; "stored" means stored tables in every version.`,
   head,
   starts.flatMap((d) =>
      union(
         releases.map((r) =>
            runs(r, d, /^(kept|empty)-/).map((x) => `${x.disk}-${x.cores}`),
         ),
      ).flatMap((c) => {
         const [disk, cores] = c.split("-");
         return compare(
            `${d.slice(6)}, ${disk} disk, ${cores} core${cores === "1" ? "" : "s"}`,
            releases.map((r) => runs(r, d, new RegExp(`^${disk}-${cores}c-`))),
            [
               ["**every version has answered**, s", (r) => r.everyAnswerS],
               ["ready, s", (r) => r.readyS],
               ["CPU until every answer, s", (r) => r.cpuS],
               ["loads that compiled, until ready", (r) => r.compilesAtReady],
               ["loads that compiled, in all", (r) => r.compiles],
               ["memory at ready, MiB", (r) => r.memoryAtReadyMib],
               [
                  "memory once every version has answered, MiB",
                  (r) => r.memoryAnsweredMib,
               ],
               [
                  "highest memory until then, MiB",
                  (r) =>
                     r.untilAnswered
                        ? Math.max(
                             r.untilAnswered.peakMib,
                             r.memoryAtReadyMib ?? 0,
                             r.memoryAnsweredMib ?? 0,
                          )
                        : undefined,
               ],
               [
                  "first query of a version that is not its package's latest, median ms",
                  (r) => r.firstQueryMs?.older.median,
               ],
               ["the same, worst ms", (r) => r.firstQueryMs?.older.worst],
               [
                  "first query of a latest version, median ms",
                  (r) => r.firstQueryMs?.latest.median,
               ],
               [
                  "peak after ready, cores over 10 s",
                  (r) => r.afterReady?.peakCores10s,
               ],
            ],
         );
      }),
   ),
);

// ── 2. Cold query ──
const answered = (r: Json[]): Json[] =>
   r.flatMap((b) => b.queries as Json[]).filter((q) => q.status === 200);
const spreadOf = (
   by: Json[][],
   label: string,
   of: (q: Json) => number | undefined,
): string[] => {
   const v = by.map((r) =>
      answered(r)
         .map(of)
         .filter((x): x is number => x !== undefined),
   );
   const [a, b] = v.map((x) => quantile(x, 0.5));
   return [
      label,
      ...v.map((x) =>
         x.length
            ? `${[0.5, 0.95, 1].map((q) => show(quantile(x, q)!)).join(" / ")} (${x.length})`
            : "not run",
      ),
      a && b
         ? `median ${b > a ? "+" : ""}${Math.round((b / a - 1) * 100)}%`
         : "",
   ];
};
const colds = union(
   releases.map((r) => dirs(r).filter((d) => d.startsWith("cold-"))),
);
table(
   "2. Cold query",
   "Median / p95 / worst, and how many queries, in milliseconds unless it says otherwise. CPU is what the query added to the steady traffic beside it. With 60 queries, p95 rests on three.",
   head,
   colds.flatMap((d) => {
      const by = releases.map((r) => runs(r, d, /^batch-/));
      const name = d.slice(5);
      const more = (what: string, fits: RegExp, m: Measure[]) =>
         compare(
            `${name}, ${what}`,
            releases.map((r) => runs(r, d, fits)),
            m,
         );
      return [
         [name, ...spreadOf(by, "**first query**", (q) => q.ms)],
         [name, ...spreadOf(by, "the same query again", (q) => q.againMs)],
         [
            name,
            ...spreadOf(by, "first query, CPU ms", (q) => q.ownCpuS * 1000),
         ],
         ...(d.endsWith("-stored")
            ? [
                 [
                    name,
                    ...spreadOf(
                       by,
                       "first query of a stored table",
                       (q) => q.storedFirstMs,
                    ),
                 ],
              ]
            : []),
         [
            name,
            ...spreadOf(
               by,
               "p95 of other queries meanwhile",
               (q) => q.others.p95,
            ),
         ],
         [
            name,
            ...spreadOf(by, "longest stall meanwhile", (q) => q.longestStallMs),
         ],
         ...compare(name, by, [
            ["p95 of other queries, steady", (b) => b.steady.others.p95],
            ["loads that compiled, each batch", (b) => b.compiles],
            ["peak, cores over 10 s", (b) => b.during?.peakCores10s],
            ["peak memory, MiB", (b) => b.during?.peakMib],
         ]),
         ...more("new process", /^fresh-/, [
            ["first query", (r) => r.ms],
            ["a second version's first query", (r) => r.secondVersionMs],
            ["CPU of the first query, s", (r) => r.cpuS],
         ]),
         ...more("ten versions at once", /^at-once-/, [
            ["until the last answer", (r) => r.wallMs],
            ["CPU, s", (r) => r.ownCpuS],
            ["p95 of other queries", (r) => r.during?.others.p95],
            ["longest stall", (r) => r.during?.longestStallMs],
         ]),
         ...more("ten queries at once on one version", /^same-version-/, [
            ["until the last answer", (r) => r.wallMs],
            ["loads", (r) => r.loads],
            ["CPU, s", (r) => r.ownCpuS],
         ]),
      ];
   }),
);
table(
   "2b. What served forms cost in a cold query",
   "Medians: the same files with their stored tables bound, less the same with nothing bound.",
   ["Size", ...titles.flatMap((t) => [`${t}, ms`, `${t}, CPU ms`])],
   ["tiny", "small", "medium", "large"].flatMap((s) => {
      const cells = releases.flatMap((r) =>
         [
            (q: Json) =>
               q.ms + (q.storedFirstMs ?? 0) - (q.storedSecondMs ?? 0),
            (q: Json) => q.ownCpuS * 1000,
         ].map((of) => {
            const [a, b] = ["stored", "unbound"].map((v) =>
               quantile(
                  answered(runs(r, `cold-${s}-${v}`, /^batch-/)).map(of),
                  0.5,
               ),
            );
            return a === undefined || b === undefined ? "not run" : show(a - b);
         }),
      );
      return cells.every((c) => c === "not run") ? [] : [[s, ...cells]];
   }),
);

// ── 3 and 4. CPU, memory and peaks ──
const phases = [
   "steady",
   "restart",
   "upgrade",
   "publish1",
   "publish5",
   "bind-same",
   "bind-new",
   "read20",
   "credentials",
   "new20",
];
const over =
   (key: string): ((r: Json) => unknown) =>
   (r) =>
      figure(
         (r.detail?.versions ?? []).map((v: Json) =>
            key === "firstStored" ? v.firstStored?.ms : v[key],
         ),
      )?.mid;
const afterReady = (r: Json): Json | undefined => r.afterReady ?? r.event;
for (const d of union(
   releases.map((r) => dirs(r).filter((d) => d.startsWith("cost-"))),
)) {
   table(
      `3. CPU, memory and peak: ${d.slice(5)}`,
      "The CPU of an event is what it used above the steady traffic. After the restart every version is asked once on both releases, so that its CPU and memory are for the same work.",
      head,
      phases.flatMap((p) =>
         compare(
            p,
            releases.map((r) => runs(r, d, new RegExp(`^${p}-\\d+$`))),
            p === "steady"
               ? [
                    ["average, cores", (r) => r.steady.averageCores],
                    ["highest 10 s, cores", (r) => r.steady.peakCores10s],
                    ["p95 of queries, ms", (r) => r.steady.queries.p95],
                    ["peak memory, MiB", (r) => r.steady.peakMib],
                    ["longest stall, ms", (r) => r.steady.longestStallMs],
                 ]
               : [
                    ["CPU of the event, s", (r) => r.ownCpuS],
                    ["highest 10 s, cores", (r) => afterReady(r)?.peakCores10s],
                    [
                       "highest 10 s over the steady average",
                       (r) =>
                          afterReady(r)?.peakCores10s && r.steady
                             ? afterReady(r)!.peakCores10s /
                               r.steady.averageCores
                             : undefined,
                    ],
                    ["peak memory, MiB", (r) => r.event?.peakMib],
                    ["p95 of queries, ms", (r) => r.event?.queries?.p95],
                    ["longest stall, ms", (r) => afterReady(r)?.longestStallMs],
                    ["ready, s", (r) => r.detail?.readyS ?? r.readyS],
                    ["memory at ready, MiB", (r) => r.detail?.memoryAtReadyMib],
                    [
                       "memory once every version has answered, MiB",
                       (r) => r.detail?.memoryAnsweredMib,
                    ],
                    [
                       "first query of a version that is not its package's latest, median ms",
                       (r) => r.detail?.firstQueryMs?.median,
                    ],
                    [
                       "every version has answered, s",
                       (r) => r.detail?.everyAnswerS ?? r.everyAnswerS,
                    ],
                    ["publish, ms", over("publishMs")],
                    ["bind, ms", over("bindMs")],
                    [
                       "first query after it, ms",
                       over(p.startsWith("bind") ? "firstStored" : "ms"),
                    ],
                 ],
         ),
      ),
   );
   const all = releases.map((r) =>
      runs(r, d, new RegExp(`^(${phases.join("|")})-\\d+$`)).filter(
         (x) => x.provision,
      ),
   );
   const top = (k: string): (number | undefined)[] =>
      all.map((a) =>
         a.length ? Math.max(...a.map((x) => x.provision[k])) : undefined,
      );
   const buy = (x: number, sizes: number[]): string =>
      String(sizes.find((s) => s >= x) ?? `more than ${sizes.at(-1)}`);
   const [c, m] = [top("cores10s"), top("memoryMib")];
   table(
      `4. What a server must be provisioned with: ${d.slice(5)}`,
      "Cores: the highest 10 seconds of any phase after ready. Memory: the highest peak plus a fifth. The size to buy stands only when a run at that size has passed.",
      ["", ...titles],
      all.every((a) => !a.length)
         ? []
         : [
              ["real peak, cores", ...c.map((x) => x?.toFixed(1) ?? "not run")],
              [
                 "peak memory plus a fifth, MiB",
                 ...m.map((x) => (x === undefined ? "not run" : String(x))),
              ],
              [
                 "size to buy",
                 ...c.map((x, i) =>
                    x === undefined
                       ? "not run"
                       : `${buy(x, [1, 2, 4])} cores, ${buy(m[i]! / 1024, [2, 4, 8, 16])} GiB`,
                 ),
              ],
           ],
   );
}

// ── 5. Time before ready ──
/** Ready times by count, of the starts after which no version is left to compile. */
const counts = (
   release: string,
   size: string,
   cores: number,
   disk: string,
): Map<number, Figure> =>
   new Map(
      dirs(release).flatMap((d): [number, Figure][] => {
         const m = new RegExp(`^start-${size}-(\\d+)$`).exec(d);
         const f =
            m &&
            figure(
               runs(release, d, new RegExp(`^${disk}-${cores}c-`)).map((r) =>
                  r.loadedAtReady === r.versions ? r.readyS : undefined,
               ),
            );
         return m && f ? [[Number(m[1]), f]] : [];
      }),
   );
const time = (s: number): string =>
   s < 100 ? `${show(s)} s` : `${show(s / 60)} min`;
function estimate(at: Map<number, Figure>, n: number): string {
   const exact = at.get(n);
   if (exact)
      return `**${time(exact.mid)}, measured** (${exact.n} run${exact.n > 1 ? "s" : ""})`;
   const known = [...at.keys()].sort((a, b) => a - b);
   if (!known.length) return "not run";
   if (known.length === 1)
      return `${time((at.get(known[0]!)!.mid * n) / known[0]!)}, reckoned in proportion from ${known[0]}`;
   // The two counts beside it, or the nearest two on one side.
   const i = Math.min(
      Math.max(
         known.findIndex((k) => k > n) === -1
            ? known.length - 1
            : known.findIndex((k) => k > n),
         1,
      ),
      known.length - 1,
   );
   const [a, b] = [known[i - 1]!, known[i]!];
   const s =
      at.get(a)!.mid + ((at.get(b)!.mid - at.get(a)!.mid) / (b - a)) * (n - a);
   return `${time(s)}, reckoned from ${a} and ${b}${n > b ? ` (${show(n / b)} times further)` : ""}`;
}
for (const [disk, what] of [
   ["empty", "no saves, nothing shared"],
   ["kept", "kept disk"],
] as const)
   for (const [i, r] of releases.entries()) {
      const rows = ["tiny", "small", "medium", "large"].flatMap((size) => {
         const at = [1, 2, 4].map((c) => counts(r, size, c, disk));
         return at.every((m) => !m.size)
            ? []
            : [100, 1000].map((n) => [
                 `${n.toLocaleString("en")} ${size} versions`,
                 ...at.map((m) => estimate(m, n)),
              ]);
      });
      if (rows.length)
         table(
            `5. Time before ready, ${titles[i]}, ${what}`,
            "Only from starts that leave no version to compile after ready: in memory on 0.30.0, saved on 0.31.0. A reckoned figure follows a straight line.",
            ["", "1 core", "2 cores", "4 cores"],
            rows,
         );
   }

// ── 6. The recompile ──
const mean = (v: number[]): number => v.reduce((a, b) => a + b, 0) / v.length;
const recompiles = union(
   profiles.map((r) => dirs(r).filter((x) => x.startsWith("recompile-"))),
);
for (const d of recompiles)
   for (const cold of [true, false]) {
      const split = profiles.map((r) => {
         const loads = (kind: string): Json[] =>
            runs(r, d, new RegExp(`^${kind}-`)).flatMap((x) =>
               (x.loads as Json[]).filter((l) => l.cold === cold),
            );
         const [plain, seen] = [loads("plain"), loads("profiled")];
         if (!plain.length || !seen.length) return undefined;
         // Shares of the profiled loads, set against the CPU of the plain ones: the profiler has a cost of its own.
         const whole = mean(seen.map((l) => l.cpuS));
         const share: Record<string, number> = {};
         const add = (k: string, s: number): void =>
            void (share[k] = (share[k] ?? 0) + s / seen.length / whole);
         for (const l of seen) {
            for (const [p, s] of Object.entries(
               l.parts as Record<string, number>,
            ))
               add(p, s);
            for (const [t, s] of Object.entries(
               l.byThread as Record<string, number>,
            ))
               if (t !== "main" && t !== "load worker")
                  add(
                     t === "gc"
                        ? "8 garbage collection"
                        : t === "jit"
                          ? "8 JIT, the engine's own compiling"
                          : `threads named "${t}"`,
                     s,
                  );
         }
         const named = Object.entries(share)
            .filter(([k]) => /^[1-9] /.test(k))
            .reduce((n, [, s]) => n + s, 0);
         return {
            cpu: mean(plain.map((l) => l.cpuS)),
            share,
            named,
            rest: 1 - Object.values(share).reduce((a, b) => a + b, 0),
            n: plain.length,
         };
      });
      if (split.every((s) => !s)) continue;
      const part = (s: (typeof split)[0], x = 0): string =>
         !s ? "not run" : `${round(x * s.cpu)} s, ${Math.round(x * 100)}%`;
      table(
         `6. CPU of one recompile: ${d.slice(10)}, ${cold ? "new process" : "warm"}`,
         "",
         ["Part", ...profiles],
         [
            [
               "**all**",
               ...split.map((s) =>
                  s ? `${round(s.cpu)} s (${s.n} loads)` : "not run",
               ),
            ],
            ...union(split.map((s) => Object.keys(s?.share ?? {}))).map((p) => [
               p,
               ...split.map((s) => part(s, s?.share[p])),
            ]),
            [
               "in no sample and no other thread",
               ...split.map((s) => part(s, s?.rest)),
            ],
            [
               "**in parts 1 to 7, garbage collection, JIT and forms**",
               ...split.map((s) =>
                  s
                     ? `${Math.round(s.named * 100)}% (the bar is 90%)`
                     : "not run",
               ),
            ],
         ],
      );
   }
table(
   "7. Many versions at once, one core for each worker",
   "",
   ["Case", "Measure", ...profiles, "Change"],
   recompiles.flatMap((d) =>
      [1, 2, 4].flatMap((n) =>
         compare(
            `${d.slice(10)}, ${n} worker${n > 1 ? "s" : ""}`,
            profiles.map((r) => runs(r, d, new RegExp(`^workers-${n}-`))),
            [
               ["time for one version, s", (r) => r.perVersionS],
               ["CPU for one version, s", (r) => r.cpuPerVersionS],
            ],
         ),
      ),
   ),
);
process.exit(0);
