// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// One load of a version, as the running server makes it: nothing else is asked meanwhile.
//
//   bun whole.ts --server image:0.30.0 --home DIR --out DIR --cpus 4-7 [--hold main] [--sizes small,medium,large] [--run 1]
//   bun whole.ts --server dir:/path/to/packages/server --label my-change ...
//   bun whole.ts --table --out DIR
//
// The first query on a version compiles it on 0.30.0, and reads its save from 0.31.0 on: the same
// query on both, so the two can be held against each other on one day. Each row says how many
// compiles the server counted. CPU includes the query itself, which is a few milliseconds.
//
// --hold is how many versions the server holds, of which some have been queried and the rest are
// idle: small (10, 2 queried), main (50, 5 queried) or large (200, 5 queried).
//
// What the server uses with nothing asked is measured for --idle-s seconds after those queries. Keep
// it at minutes: its bursts come seconds or minutes apart, so a short window measures whether one fell in it.
import { existsSync, readFileSync, readdirSync } from "fs";
import path from "path";
import {
   arg,
   askTag,
   common,
   cores,
   labelOf,
   machine,
   num,
   prepared,
   restore,
   Results,
   round,
   Server,
   sleep,
   spread,
   type Reply,
   type Version,
} from "./common.ts";
import { threads } from "./threads.ts";

const SIZES = ["tiny", "small", "medium", "large"];
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- a result file
type Json = Record<string, any>;
/** `queried` before the first measured load, then `count` loads timed and `probed` more. */
const HOLDS: Record<
   string,
   { versions: number; queried: number; count: number; probed: number }
> = {
   small: { versions: 10, queried: 2, count: 4, probed: 2 },
   main: { versions: 50, queried: 5, count: 12, probed: 5 },
   large: { versions: 200, queried: 5, count: 12, probed: 5 },
};
if (process.argv.includes("--table")) {
   const out = path.resolve(arg("out"));
   const cell = (
      dir: string,
      hold: string,
      size: string,
      get: (r: Json) => unknown,
   ) =>
      readdirSync(dir)
         .filter((f) => new RegExp(`^${hold}-${size}-run-\\d+\\.json$`).test(f))
         .sort()
         .map((f) => get(JSON.parse(readFileSync(path.join(dir, f), "utf8"))))
         .join(" / ");
   const kinds = readdirSync(out).filter((k) =>
      existsSync(path.join(out, k, "whole")),
   );
   for (const [hold, size] of Object.keys(HOLDS).flatMap((h) =>
      SIZES.map((s) => [h, s] as const),
   )) {
      const rows = kinds
         .map((k) => {
            const at = (get: (r: Json) => unknown) =>
               cell(path.join(out, k, "whole"), hold, size, get);
            return [
               k,
               at((r) => r.compilesEach),
               at((r) => r.cpuMs.median),
               at((r) => r.mainCpuMs.median),
               at((r) => r.ms.median),
               at((r) => r.stretchMs.median),
               at((r) => r.peakMib),
               at((r) => r.peakMib - r.beforeMib),
               at((r) => r.idleCpuMs),
            ];
         })
         .filter((r) => r[2]);
      if (rows.length)
         console.log(
            `\n${hold} (${HOLDS[hold]!.versions} versions held, ${HOLDS[hold]!.queried} queried), ${size} models, runs side by side\n| Server | Compiles a load | CPU, ms | Main thread CPU, ms | First answer, ms | Longest time the main thread answered nothing, ms | Peak memory, MiB | Of it, the load's, MiB | CPU with nothing asked, ms a second over --idle-s |\n|${" --- |".repeat(9)}\n` +
               rows.map((r) => `| ${r.join(" | ")} |`).join("\n"),
         );
   }
   process.exit(0);
}

const o = common();
const hold = arg("hold", "main");
const held = HOLDS[hold];
if (!held) throw new Error(`--hold is one of ${Object.keys(HOLDS).join(", ")}`);
const { queried: warm, count, probed } = held;
const run = num("run", 1);
const workers = num("workers", 4);
const idleS = num("idle-s", 240);
if (!(idleS > 0)) throw new Error("--idle-s is a number of seconds above 0");
// Four versions of the size measured and a tiny latest, so that a start loads only the tiny ones.
const per = 4;
const out = new Results(path.join(o.out, labelOf(o.kind), "whole"));
const right = (r: Reply): number => {
   if (r.status !== 200 || r.wrong)
      throw new Error(`${r.status} ${r.wrong ?? "no answer"}`);
   return r.ms;
};

for (const size of arg("sizes", "small,medium,large").split(",")) {
   await out.once(`${hold}-${size}-run-${run}`, async () => {
      const at = machine();
      const { dir, sets } = await prepared({
         ...o,
         name: `whole-${size}-${held.versions}`,
         cpus: cores(o.cpus, workers),
         workers,
         sets: [
            {
               prefix: "whole",
               sizes: [size],
               packages: held.versions / (per + 1),
               versions: per + 1,
               share: "none",
               boundEvery: 0,
               firstTag: 1,
               tinyLatest: true,
            },
         ],
      });
      const cold = sets[0]!.older;
      const start = (as: string): Promise<Server> => {
         restore(dir);
         return Server.start({
            kind: o.kind,
            root: path.join(dir, "run"),
            config: path.join(dir, "config.json"),
            work: dir,
            log: path.join(out.dir, `${hold}-${size}-${run}-${as}.log`),
            cpus: cores(o.cpus, workers),
            workers,
            port: o.port,
            memoryMib: o.memoryMib,
            bun: o.bun,
         });
      };
      const main = (s: Server): number =>
         [...threads(s.pid).values()].find((t) => t.name === "main")?.cpu ??
         NaN;
      const cpuS: number[] = [];
      const mainCpuS: number[] = [];
      const ms: number[] = [];
      const stretchMs: number[] = [];
      const server = await start("cpu");
      let compiles: number;
      let idle: { cpuMs: ReturnType<typeof spread>; averageMs: number };
      try {
         await server.cold(cold);
         for (const v of cold.slice(0, warm)) right(await askTag(server, v));
         const steps: { cpu: number; main: number }[] = [];
         const stepCount = Math.ceil(idleS / 5);
         const from = { cpu: server.cpu(), at: Date.now() };
         let last = { ...from, main: main(server) };
         while (steps.length < stepCount) {
            await sleep((idleS * 1000) / stepCount);
            const now = {
               cpu: server.cpu(),
               main: main(server),
               at: Date.now(),
            };
            const s = (now.at - last.at) / 1000;
            steps.push({
               cpu: (now.cpu - last.cpu) / s,
               main: (now.main - last.main) / s,
            });
            last = now;
         }
         idle = {
            averageMs: round(
               ((last.cpu - from.cpu) / (last.at - from.at)) * 1e6,
               1,
            ),
            cpuMs: spread(steps.map((s) => s.cpu * 1000)),
         };
         // Taken off each load: the median step, for a burst is no part of most loads.
         const idleCpu = (idle.cpuMs.median ?? 0) / 1000;
         const idleMain =
            (spread(steps.map((s) => s.main * 1000)).median ?? 0) / 1000;
         const before = await server.compiles();
         const one = async (v: Version): Promise<void> => {
            const [c, m, t] = [server.cpu(), main(server), Date.now()];
            const took = right(await askTag(server, v));
            await sleep(500); // What follows the answer, such as a collection, is the load's too.
            const s = (Date.now() - t) / 1000;
            cpuS.push(server.cpu() - c - idleCpu * s);
            mainCpuS.push(main(server) - m - idleMain * s);
            ms.push(took);
         };
         for (const v of cold.slice(warm, warm + count)) await one(v);
         compiles = (await server.compiles()) - before;
         // Apart, for the probes cost CPU: a busy main thread answers nothing.
         for (const v of cold.slice(warm + count, warm + count + probed)) {
            let on = true;
            let longest = 0;
            const probe = (async () => {
               while (on) {
                  const t = performance.now();
                  await (await fetch(`${server.url}/health/liveness`)).text();
                  longest = Math.max(longest, performance.now() - t);
                  await sleep(2);
               }
            })();
            await sleep(100);
            longest = 0;
            right(await askTag(server, v));
            on = false;
            await probe;
            stretchMs.push(longest);
            await sleep(500);
         }
      } finally {
         await server.stop();
      }
      const fresh = await start("memory");
      let beforeMib: number;
      let peakMib: number;
      try {
         for (const v of cold.slice(0, warm)) right(await askTag(fresh, v));
         await sleep(5000);
         beforeMib = peakMib = fresh.memoryNow();
         let on = true;
         const watch = (async () => {
            while (on) {
               peakMib = Math.max(peakMib, fresh.memoryNow());
               await sleep(20);
            }
         })();
         right(await askTag(fresh, cold[warm]!));
         await sleep(500);
         on = false;
         await watch;
      } finally {
         await fresh.stop();
      }
      return {
         machine: at,
         workers,
         versions: held.versions,
         queried: warm,
         idleS,
         idleCpuMs: idle.averageMs,
         idleStepCpuMs: idle.cpuMs,
         compilesEach: round(compiles / count, 2),
         cpuMs: spread(cpuS.map((s) => s * 1000)),
         mainCpuMs: spread(mainCpuS.map((s) => s * 1000)),
         ms: spread(ms),
         stretchMs: spread(stretchMs),
         beforeMib,
         peakMib,
      };
   });
}
process.exit(0);
