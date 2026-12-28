// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// How long a start takes, and what it costs: until ready, and until every version has answered.
//
//   bun start.ts --home DIR --out DIR --size medium --count 60 --per-package 5 --disk kept,empty --cores 1,2,4 --runs 3 --cpus 4-7
//
// kept: a root that holds every version, --count of them in packages of --per-package.
// empty: no store and no files, so the start fetches the versions that the config names; it can
// name one of each package, so there every version is a package of its own.
import { rmSync } from "fs";
import path from "path";
import {
   arg,
   askStored,
   askTag,
   common,
   cores,
   each,
   labelOf,
   machine,
   num,
   prepared,
   restore,
   Results,
   round,
   samples,
   Server,
   sizesOf,
   sleep,
   spread,
   Versions,
   window,
   writeConfig,
} from "./common.ts";

const o = common();
const size = arg("size");
const count = num("count", 60);
const per = num("per-package", 5);
const most = Math.max(...arg("cores", "1,2,4").split(",").map(Number));
const share = arg("share", "none") as "none";
/** Every version has stored tables, bound before the start: only a kept disk knows them. */
const stored = process.argv.includes("--stored");
const variant = `${share === "none" ? "" : `-share-${share}`}${stored ? "-stored" : ""}`;
const out = new Results(
   path.join(o.out, labelOf(o.kind), `start-${size}-${count}${variant}`),
);

for (const disk of arg("disk", stored ? "kept" : "kept,empty").split(",")) {
   let dir: string;
   let versions: Versions;
   const shape = {
      prefix: "p",
      sizes: sizesOf(size),
      share,
      boundEvery: stored ? 1 : 0,
      firstTag: 1,
   };
   if (disk === "kept") {
      const made = await prepared({
         ...o,
         name: `start-${size}-${count}x${per}${variant}`,
         cpus: cores(o.cpus, most),
         workers: most,
         sets: [{ ...shape, packages: Math.ceil(count / per), versions: per }],
      });
      dir = made.dir;
      versions = made.sets[0]!;
   } else {
      dir = path.join(o.home, "prepared", `empty-${size}-${count}${variant}`);
      versions = new Versions(dir, { ...shape, packages: count, versions: 1 });
      for (const v of versions.all) await versions.write(v);
      await writeConfig(path.join(dir, "config.json"), [versions]);
   }
   for (const n of arg("cores", "1,2,4").split(",").map(Number)) {
      for (let run = 1; run <= num("runs", 3); run++) {
         const as = `${disk}-${n}c-${run}`;
         await out.once(as, async () => {
            const root = disk === "kept" ? restore(dir) : path.join(dir, "run");
            if (disk === "empty")
               rmSync(root, { recursive: true, force: true });
            const at = machine();
            const file = path.join(out.dir, `${as}.samples.jsonl`);
            const server = await Server.start({
               kind: o.kind,
               root,
               config: path.join(dir, "config.json"),
               work: dir,
               log: path.join(out.dir, `${as}.log`),
               samples: file,
               cpus: cores(o.cpus, n),
               workers: n,
               port: o.port,
               memoryMib: o.memoryMib,
               init: disk === "empty",
               bun: o.bun,
            });
            try {
               const memoryAtReadyMib = server.memoryNow();
               const loadedAtReady = (await server.loaded()).size;
               const compilesAtReady = await server.compiles();
               const began = server.readyAt - server.readyMs;
               let wrong = 0;
               let refused = 0;
               // Each version's first query: of a latest one, which 0.30.0 holds in memory at ready, and of the rest.
               const latest = new Set(versions.latest);
               const first = { latest: [] as number[], older: [] as number[] };
               // A few at a time: all at once would measure the queue, and a refusal is asked again.
               await each(versions.all, 2 * n, async (v) => {
                  for (;;) {
                     const r = await askTag(server, v);
                     if (r.wrong) wrong++;
                     if (r.status === 200)
                        first[latest.has(v) ? "latest" : "older"].push(r.ms);
                     if (r.status !== 503) break;
                     refused++;
                     await sleep(500);
                  }
               });
               // The forms of the stored tables, too: 0.30.0 makes them with a version's first load.
               if (stored)
                  await each(versions.all, 2 * n, async (v) => {
                     const r = await askStored(server, v);
                     if (r.wrong || r.status !== 200) wrong++;
                  });
               const answered = Date.now();
               const cpuS = server.cpu();
               const memoryAnsweredMib = server.memoryNow();
               await sleep(1500);
               const rows = samples(file);
               return {
                  machine: at,
                  disk,
                  cores: n,
                  versions: versions.all.length,
                  packages: versions.o.packages,
                  loadedAtReady,
                  compilesAtReady,
                  compiles: await server.compiles(),
                  memoryAtReadyMib,
                  memoryAnsweredMib,
                  firstQueryMs: {
                     latest: spread(first.latest),
                     older: spread(first.older),
                  },
                  readyS: round(server.readyMs / 1000, 2),
                  everyAnswerS: round((answered - began) / 1000, 2),
                  cpuAtReadyS: round(server.cpuAtReady, 2),
                  cpuS: round(cpuS, 2),
                  wrong,
                  refused,
                  killed: server.killed(),
                  untilReady: window(rows, began, server.readyAt),
                  untilAnswered: window(rows, began, answered),
                  afterReady: window(rows, server.readyAt, answered),
               };
            } finally {
               await server.stop();
            }
         });
      }
   }
}
process.exit(0);
