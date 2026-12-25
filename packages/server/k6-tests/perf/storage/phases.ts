// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What each event in a server's life costs, against the steady state beside it.
//
//   bun phases.ts --home DIR --out DIR --size medium --packages 12 --versions 5 --rate 40 --run 1 --cpus 4-7
//
// Every phase starts a server from the same kept root, serves --lead-s of steady traffic on each
// package's latest version, does its event, and is one result file: a stopped run goes on at the
// phase it was in. --phases names a subset; "calibrate" finds the rate that keeps --cores-busy busy.
// "upgrade" needs --from, the release that made the root.
import path from "path";
import {
   arg,
   askStored,
   askTag,
   bind,
   common,
   connection,
   cores,
   each,
   ENV,
   kindOf,
   labelOf,
   machine,
   num,
   prepared,
   publish,
   restore,
   Results,
   round,
   samples,
   Server,
   sizesOf,
   sleep,
   spread,
   traffic,
   Traffic,
   window,
   type Reply,
   type Version,
} from "./common.ts";

const o = common();
const size = arg("size", "medium");
const packages = num("packages", 12);
const per = num("versions", 5);
const workers = num("workers", 4);
const lead = num("lead-s", 120);
const steadyS = num("steady-s", 600);
const tail = num("tail-s", 60);
const rate = num("rate", 40);
const from = arg("from", "");
const many = num("many", 20);
const chosen = arg(
   "phases",
   "steady,restart,publish1,publish5,bind-same,bind-new,read20,credentials,new20",
).split(",");
const out = new Results(
   path.join(
      o.out,
      labelOf(o.kind),
      `cost-${size}-${packages}x${per}-${workers}w${o.memoryMib ? `-${o.memoryMib}m` : ""}`,
   ),
);

const make = (kind: typeof o.kind) =>
   prepared({
      ...o,
      kind,
      name: `cost-${size}-${packages}x${per}`,
      cpus: cores(o.cpus, workers),
      workers,
      sets: [
         {
            prefix: "p",
            sizes: sizesOf(size),
            packages,
            versions: per,
            share: arg("share", "none") as "none",
            boundEvery: num("bound-every", 2),
            firstTag: 1,
         },
      ],
   });

const right = (r: Reply): Reply => {
   if (r.wrong) throw new Error(`a wrong answer: ${r.wrong}`);
   return r;
};
/** Ask until it is answered: a refusal says to ask again. */
async function insist(
   ask: () => Promise<Reply>,
): Promise<{ ms: number; refused: number }> {
   const began = performance.now();
   for (let refused = 0; ; refused++) {
      const r = right(await ask());
      if (r.status === 200)
         return { ms: round(performance.now() - began, 1), refused };
      await sleep(500);
   }
}

async function phase(name: string): Promise<unknown> {
   const { dir, sets } = await make(name === "upgrade" ? kindOf(from) : o.kind);
   const set = sets[0]!;
   const hot = set.latest;
   // New versions follow the last, one a package in turn, written before the clock starts.
   const fresh: Version[] = Array.from(
      {
         length:
            name === "publish1"
               ? 1
               : name === "publish5"
                 ? 5
                 : name === "new20"
                   ? many
                   : 0,
      },
      (_, i) =>
         set.version(
            i % packages,
            per + 1 + Math.floor(i / packages),
            10_001 + i,
         ),
   );
   for (const v of fresh) await set.write(v);
   restore(dir);
   const as = (n: number): string => path.join(out.dir, `${name}-${run}-${n}`);
   const start = (n: number): Promise<Server> =>
      Server.start({
         kind: o.kind,
         root: path.join(dir, "run"),
         config: path.join(dir, "config.json"),
         work: dir,
         log: `${as(n)}.log`,
         samples: `${as(n)}.samples.jsonl`,
         cpus: cores(o.cpus, workers),
         workers,
         port: o.port,
         memoryMib: o.memoryMib,
         bun: o.bun,
      });
   const at = machine();
   if (name === "upgrade") {
      const server = await start(1);
      try {
         await each(set.all, workers, (v) => insist(() => askTag(server, v)));
         const answered = Date.now();
         await sleep(1500);
         return {
            machine: at,
            from,
            readyS: round(server.readyMs / 1000, 2),
            everyAnswerS: round(
               (answered - server.readyAt + server.readyMs) / 1000,
               2,
            ),
            event: window(
               samples(`${as(1)}.samples.jsonl`),
               server.readyAt - server.readyMs,
               answered,
            ),
         };
      } finally {
         await server.stop();
      }
   }
   let server = await start(1);
   const load = new Traffic(
      () => server,
      () => hot,
      name === "calibrate" ? 0 : rate,
   );
   try {
      for (const v of hot) {
         right(await askTag(server, v));
         if (v.bound) right(await askStored(server, v));
      }
      await sleep(5000);
      const s0 = Date.now();
      await sleep((name === "steady" ? steadyS : lead) * 1000);
      const s1 = Date.now();
      const done: Record<string, unknown> = {};
      const bound = hot.filter((v) => v.bound).slice(0, 5);
      let rows1: ReturnType<typeof samples> = [];
      switch (name) {
         case "steady":
            break;
         case "restart": {
            await sleep(1200);
            rows1 = samples(`${as(1)}.samples.jsonl`);
            await server.stop();
            server = await start(2);
            done.memoryAtReadyMib = server.memoryNow();
            done.readyS = round(server.readyMs / 1000, 2);
            const sinceStart = (): number =>
               round((Date.now() - server.readyAt + server.readyMs) / 1000, 2);
            done.first = await Promise.all(
               hot.map((v) => insist(() => askTag(server, v))),
            );
            done.hotAnswerS = sinceStart();
            // The fair figure: at ready, 0.30.0 has still to compile most versions, and 0.31.0 to read each from its save.
            const older: number[] = [];
            await each(set.older, workers, async (v) =>
               older.push((await insist(() => askTag(server, v))).ms),
            );
            done.everyAnswerS = sinceStart();
            done.memoryAnsweredMib = server.memoryNow();
            done.firstQueryMs = spread(older);
            done.compiles = await server.compiles();
            break;
         }
         case "publish1":
         case "publish5":
         case "new20":
            // Together, as a deploy sends them; then each answers.
            done.versions = await Promise.all(
               fresh.map(async (v) => {
                  const t = performance.now();
                  await publish(server, set, v);
                  const publishMs = round(performance.now() - t, 1);
                  return {
                     publishMs,
                     ...(await insist(() => askTag(server, v))),
                  };
               }),
            );
            break;
         case "bind-same":
         case "bind-new":
            // One after another: the first query afterwards compiles whatever form the bind left.
            done.versions = [];
            for (const v of bound) {
               v.set = name === "bind-new" ? "either" : "a";
               const bindMs = round(
                  await bind(server, dir, v, name === "bind-new" ? "b" : "a"),
                  1,
               );
               if (name === "bind-new") v.set = "b";
               // A query that began before the bind may still answer from the old tables.
               const check = { ...v };
               v.set = name === "bind-new" ? "either" : "a";
               (done.versions as unknown[]).push({
                  bindMs,
                  firstStored: await insist(() => askStored(server, check)),
                  secondStored: await insist(() => askStored(server, check)),
               });
            }
            break;
         case "read20": {
            // Nobody has asked this process for them; on 0.30.0 the server confirms that they are not in memory.
            const cold = set.older.slice(0, many);
            done.confirmedCold = await server.cold(cold);
            done.cold = cold.length;
            done.versions = [];
            for (const v of cold)
               (done.versions as unknown[]).push({
                  ...(await insist(() => askTag(server, v))),
                  ...(v.bound
                     ? { firstStored: await insist(() => askStored(server, v)) }
                     : {}),
               });
            break;
         }
         case "credentials": {
            const { name: conn, ...rest } = connection("edited");
            const t = performance.now();
            await server.must(
               `/environments/${ENV}/connections/${conn}`,
               "PATCH",
               { name: conn, ...rest },
            );
            done.editMs = round(performance.now() - t, 1);
            done.first = await Promise.all(
               hot.map((v) => insist(() => askTag(server, v))),
            );
            done.firstStored = await Promise.all(
               hot
                  .filter((v) => v.bound)
                  .map((v) => insist(() => askStored(server, v))),
            );
            break;
         }
         default:
            throw new Error(`no phase ${name}`);
      }
      const e1 = Date.now();
      if (name !== "steady") await sleep(tail * 1000);
      const end = name === "steady" ? s1 : Date.now();
      await load.stop();
      await sleep(1200);
      const rows = [
         ...rows1,
         ...samples(`${as(server.readyAt > s1 ? 2 : 1)}.samples.jsonl`),
      ];
      const steady = window(rows, s0, s1)!;
      const event = name === "steady" ? undefined : window(rows, s1, end);
      // A start is not what a server is provisioned by: only what follows ready.
      const after =
         name === "restart" ? window(rows, server.readyAt, end) : event;
      const t = {
         steady: traffic(load.seen, s0, s1),
         event:
            name === "steady"
               ? undefined
               : traffic(load.seen, s1, Math.max(e1, s1 + 10_000)),
      };
      return {
         machine: at,
         rate,
         workers,
         packages,
         perPackage: per,
         eventS: round((e1 - s1) / 1000, 1),
         generatorLateMs: round(load.lateMs, 0),
         steady: { ...steady, queries: t.steady },
         ...(event
            ? {
                 event: { ...event, queries: t.event },
                 ...(name === "restart" ? { afterReady: after } : {}),
                 ownCpuS: round(
                    event.cpuS - steady.averageCores * event.seconds,
                    2,
                 ),
                 peakOverSteady:
                    event.peakCores10s &&
                    round(event.peakCores10s / steady.averageCores, 2),
              }
            : {}),
         provision: {
            cores10s: Math.max(
               steady.peakCores10s ?? 0,
               after?.peakCores10s ?? 0,
            ),
            memoryMib: Math.round(
               1.2 * Math.max(steady.peakMib, event?.peakMib ?? 0),
            ),
         },
         killed: server.killed(),
         detail: done,
      };
   } finally {
      await load.stop();
      await server.stop();
   }
}

/** The rate at which this release keeps --cores-busy cores busy, from two rates and the line through them. */
async function calibrate(): Promise<unknown> {
   const { dir, sets } = await make(o.kind);
   restore(dir);
   const file = path.join(out.dir, "calibrate.samples.jsonl");
   const server = await Server.start({
      kind: o.kind,
      root: path.join(dir, "run"),
      config: path.join(dir, "config.json"),
      work: dir,
      log: path.join(out.dir, "calibrate.log"),
      samples: file,
      cpus: cores(o.cpus, workers),
      workers,
      port: o.port,
      memoryMib: o.memoryMib,
      bun: o.bun,
   });
   try {
      const points: {
         rate: number;
         cores: number;
         p95?: number;
         lateMs: number;
      }[] = [];
      for (const r of arg("rates", "10,30").split(",").map(Number)) {
         const load = new Traffic(
            () => server,
            () => sets[0]!.latest,
            r,
         );
         await sleep(20_000);
         const t0 = Date.now();
         await sleep(num("calibrate-s", 60) * 1000);
         const t1 = Date.now();
         await load.stop();
         const seen = traffic(load.seen, t0, t1);
         if (seen.wrongCount)
            throw new Error(`wrong answers: ${JSON.stringify(seen.wrong)}`);
         points.push({
            rate: r,
            cores: window(samples(file), t0, t1)!.averageCores,
            p95: seen.p95,
            lateMs: round(load.lateMs, 0),
         });
      }
      const [a, b] = [points[0]!, points.at(-1)!];
      const slope = (b.cores - a.cores) / (b.rate - a.rate);
      return {
         points,
         idleCores: round(a.cores - slope * a.rate),
         rate: Math.round(a.rate + (num("cores-busy", 0.5) - a.cores) / slope),
      };
   } finally {
      await server.stop();
   }
}

const run = num("run", 1);
for (const name of chosen) {
   if (name === "upgrade" && !from) throw new Error("the upgrade needs --from");
   if (name === "calibrate") await out.once("calibrate", calibrate);
   else await out.once(`${name}-${run}`, () => phase(name));
}
process.exit(0);
