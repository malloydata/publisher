// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What compiling one version costs, by part, on the published build: no checkout, and nothing of
// the server's source, so the same command measures any release.
//
//   bun recompile.ts --server npm:0.30.0 --home DIR --out DIR --size medium --runs 3 --cpus 4-7 [--bun PATH]
//
// --by query: the first query of a version not in memory, which compiles on 0.30.0 only.
// --by publish: a new version's publish, which compiles on every release: compare releases by it. For each
// run: a new process loads one version (cold), then --warm more, one at a time. Runs come in pairs:
// "plain" gives the CPU, "profiled" gives how it divides. Then --workers a,b,c: many at once.
import {
   cpSync,
   existsSync,
   mkdirSync,
   readFileSync,
   rmSync,
   writeFileSync,
} from "fs";
import path from "path";
import { releaseEntry } from "../lib/server.ts";
import {
   arg,
   askTag,
   common,
   cores,
   each,
   groupOf,
   labelOf,
   machine,
   num,
   prepared,
   publish,
   restore,
   Results,
   round,
   Server,
   sizesOf,
   sleep,
   spread,
   type Reply,
   type Version,
} from "./common.ts";
import { modules, partOf, PARTS, type Part } from "./parts.ts";
import { threads } from "./threads.ts";

const o = common();
if (o.kind.how !== "npm")
   throw new Error(
      "the profile needs --server npm:<version>, with --bun for the image's own Bun",
   );
const size = arg("size", "medium");
const warm = num("warm", 7);
const share = arg("share", "none") as "none";
const counts = arg("workers", "1,2,4").split(",").filter(Boolean).map(Number);
const by = arg("by", "query");
if (by !== "query" && by !== "publish")
   throw new Error("--by is query or publish");
/** Four stored sources in every version, bound or not: the difference is the served forms. */
const tables = process.argv.includes("--stored")
   ? "-stored"
   : process.argv.includes("--unbound")
     ? "-unbound"
     : "";
const most = Math.max(...counts, 1);
const out = new Results(
   path.join(
      o.out,
      `${labelOf(o.kind)}-${process.platform}`,
      `recompile-${size}-${by}${share === "none" ? "" : `-share-${share}`}${tables}`,
   ),
);
const perWorker = num("per-worker", 4);
const versions =
   Math.max(warm + 1, 2 * most + Math.max(8, perWorker * most)) + 1;
const { dir, sets } = await prepared({
   ...o,
   name: `recompile-${size}-${versions}-${share}${tables}`,
   cpus: cores(o.cpus, most),
   workers: most,
   sets: [
      {
         prefix: "cold",
         sizes: sizesOf(size),
         packages: 1,
         versions,
         share,
         boundEvery: tables ? 1 : 0,
         leaveUnbound: tables === "-unbound",
         firstTag: 1,
         tinyLatest: true,
      },
   ],
});
const set = sets[0]!;
const older = set.older;
/** Versions that the server has not seen, one after the other. */
const unseen = Array.from({ length: versions }, (_, i) =>
   set.version(0, versions + 1 + i, 10_001 + i),
);
if (by === "publish") for (const v of unseen) await set.write(v);
const targets = by === "publish" ? unseen : older;
/** What compiles one version: its publish, or its first query on a release that kept no save. */
async function compile(server: Server, v: Version): Promise<number> {
   if (by === "query") return right(await askTag(server, v)).ms;
   const t = performance.now();
   await publish(server, set, v);
   return performance.now() - t;
}

/** The release's own files, with the profiler loaded first by both kinds of thread. */
const dist = path.dirname(releaseEntry(o.kind.version));
const profiled = path.join(path.dirname(dist), "dist-profiled");
if (!existsSync(path.join(profiled, "made"))) {
   rmSync(profiled, { recursive: true, force: true });
   cpSync(dist, profiled, { recursive: true });
   cpSync(
      path.join(import.meta.dir, "profile-thread.mjs"),
      path.join(profiled, "profile-thread.mjs"),
   );
   for (const f of ["server.mjs", "package_load_worker.mjs"]) {
      const text = readFileSync(path.join(profiled, f), "utf8");
      // Before the first import, on its line, so that every line keeps its number.
      const first = 'import { createRequire } from "node:module";';
      if (!text.includes(first))
         throw new Error(`${f}: its first import has changed`);
      writeFileSync(
         path.join(profiled, f),
         text.replace(first, () => `import "./profile-thread.mjs"; ${first}`),
      );
   }
   writeFileSync(path.join(profiled, "made"), "");
}
const moduleOf = {
   main: modules(path.join(dist, "server.mjs")),
   worker: modules(path.join(dist, "package_load_worker.mjs")),
};

const start = (
   as: string,
   workers: number,
   cpus: number,
   profile?: string,
): Promise<Server> =>
   Server.start({
      kind: o.kind,
      root: path.join(dir, "run"),
      config: path.join(dir, "config.json"),
      work: dir,
      log: path.join(out.dir, `${as}.log`),
      cpus: cores(o.cpus, cpus),
      workers,
      port: o.port,
      bun: o.bun,
      ...(profile
         ? { dist: "dist-profiled", env: { STORAGE_PROFILE: profile } }
         : {}),
   });
const right = (r: Reply): Reply => {
   if (r.wrong || r.status !== 200)
      throw new Error(`not answered: ${r.status} ${r.wrong}`);
   return r;
};
const groups = (
   from: ReturnType<typeof threads>,
   to: ReturnType<typeof threads>,
): Record<string, number> => {
   const by: Record<string, number> = {};
   for (const [id, t] of to) {
      const used = t.cpu - (from.get(id)?.cpu ?? 0);
      if (used > 0) by[groupOf(t.name)] = (by[groupOf(t.name)] ?? 0) + used;
   }
   return by;
};
const minus = (
   a: Record<string, number>,
   b: Record<string, number>,
   times: number,
): Record<string, number> =>
   Object.fromEntries(
      Object.entries(a).map(([k, v]) => [k, round(v - (b[k] ?? 0) * times)]),
   );

async function one(run: number, profile: boolean): Promise<unknown> {
   restore(dir);
   const as = `${profile ? "profiled" : "plain"}-${run}`;
   const cuts = path.join(out.dir, `${as}-cuts`);
   rmSync(cuts, { recursive: true, force: true });
   mkdirSync(cuts, { recursive: true });
   const at = machine();
   const server = await start(
      as,
      1,
      Math.min(most, 4),
      profile ? cuts : undefined,
   );
   try {
      let cut = 0;
      const next = async (): Promise<
         Record<
            string,
            {
               interval: number;
               samples: number;
               folded: Record<string, number>;
            }
         >
      > => {
         if (!profile) return {};
         writeFileSync(path.join(cuts, "cut"), String(++cut));
         const files = ["main", "worker"].map((t) => ({ t, file: "" }));
         const { readdirSync } = await import("fs");
         for (let i = 0; i < 200; i++) {
            await sleep(100);
            for (const f of files)
               f.file ||=
                  readdirSync(cuts).find(
                     (n) => n.startsWith(f.t) && n.endsWith(`-${cut}.json`),
                  ) ?? "";
            if (files.every((f) => f.file)) break;
         }
         return Object.fromEntries(
            files
               .filter((f) => f.file)
               .map((f) => [
                  f.t,
                  JSON.parse(readFileSync(path.join(cuts, f.file), "utf8")),
               ]),
         );
      };
      await sleep(5000);
      await next();
      const a = threads(server.pid);
      const a0 = server.cpu();
      await sleep(4000);
      const idle = groups(a, threads(server.pid));
      const idleS = server.cpu() - a0;
      const loads: unknown[] = [];
      for (const [i, v] of targets.slice(0, warm + 1).entries()) {
         await next();
         const t0 = threads(server.pid);
         const c0 = server.cpu();
         const w0 = performance.now();
         const ms = await compile(server, v);
         await sleep(500);
         const cpuS = server.cpu() - c0;
         const by = groups(t0, threads(server.pid));
         const s = (performance.now() - w0) / 4000;
         const seen = await next();
         const parts: Partial<Record<Part, number>> = {};
         const unnamed: Record<string, number> = {};
         for (const [t, p] of Object.entries(seen))
            for (const [stack, n] of Object.entries(p.folded)) {
               const part = partOf(
                  stack,
                  t,
                  t === "main" ? moduleOf.main : moduleOf.worker,
               );
               parts[part] = (parts[part] ?? 0) + n * p.interval;
               if (part === "other")
                  unnamed[stack.split("\n").slice(0, 6).join(" < ")] =
                     (unnamed[stack.split("\n").slice(0, 6).join(" < ")] ?? 0) +
                     n * p.interval;
            }
         const q0 = server.cpu();
         const again = right(await askTag(server, v));
         const queryCpuS = server.cpu() - q0;
         loads.push({
            cold: i === 0,
            ms: round(ms, 1),
            nextQueryCpuS: round(queryCpuS),
            againMs: round(again.ms, 1),
            cpuS: round(cpuS - idleS * s),
            byThread: minus(by, idle, s),
            ...(profile
               ? {
                    sampledS: Object.fromEntries(
                       Object.entries(seen).map(([t, p]) => [
                          t,
                          round(p.samples * p.interval),
                       ]),
                    ),
                    parts: Object.fromEntries(
                       PARTS.filter((p) => parts[p]).map((p) => [
                          p,
                          round(parts[p]!),
                       ]),
                    ),
                    unnamed: Object.entries(unnamed)
                       .sort((x, y) => y[1] - x[1])
                       .slice(0, 5)
                       .map(([k, n]) => `${round(n)} ${k}`),
                 }
               : {}),
         });
      }
      return {
         machine: at,
         bun: o.bun ?? "bun",
         size,
         readyMs: server.readyMs,
         idleCores: round(idleS / 4),
         loads,
      };
   } finally {
      await server.stop();
   }
}

for (let run = 1; run <= num("runs", 3); run++) {
   await out.once(`plain-${run}`, () => one(run, false));
   await out.once(`profiled-${run}`, () => one(run, true));
}
for (const n of counts) {
   for (let run = 1; run <= num("runs", 3); run++) {
      await out.once(`workers-${n}-${run}`, async () => {
         restore(dir);
         const server = await start(`workers-${n}-${run}`, n, n);
         try {
            // Two each first: a start pays for a new worker once.
            await Promise.all(
               targets.slice(0, 2 * n).map((v) => compile(server, v)),
            );
            await sleep(1500);
            const versions: Version[] = targets.slice(
               2 * n,
               2 * n + Math.max(8, perWorker * n),
            );
            const c0 = server.cpu();
            const t0 = performance.now();
            const ms: number[] = [];
            await each(versions, 2 * n, async (v) =>
               ms.push(await compile(server, v)),
            );
            const wallS = (performance.now() - t0) / 1000;
            await sleep(500);
            return {
               workers: n,
               versions: versions.length,
               wallS: round(wallS),
               perVersionS: round(wallS / versions.length),
               cpuPerVersionS: round((server.cpu() - c0) / versions.length),
               ms: spread(ms),
            };
         } finally {
            await server.stop();
         }
      });
   }
}
process.exit(0);
