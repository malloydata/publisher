// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The first query on a version that is not in memory, while other versions serve steady traffic.
//
//   bun cold.ts --home DIR --out DIR --size small --count 200 --rate 40 --cpus 4-7
//
// Each batch is a server started afresh and its own result file: a stopped run goes on at the
// batch it was in. --batch versions are cold after a start, so more than that are asked again
// after the next one. Also: --fresh N first queries of a new process, and --at-once N cold
// versions asked together. --stored gives every cold version stored tables, and times its
// first and second query on them apart. --unbound asks the same files with nothing bound: the
// difference between the two first queries is what the served forms cost.
import path from "path";
import {
   arg,
   askStored,
   askTag,
   common,
   cores,
   labelOf,
   machine,
   num,
   prepared,
   quantile,
   restore,
   Results,
   round,
   samples,
   Server,
   settle,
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
const size = arg("size");
const count = num("count", 200);
const batch = num("batch", 50);
const rate = num("rate", 40);
const workers = num("workers", 4);
const stored = process.argv.includes("--stored");
const per = num("per-package", 5);
const unbound = process.argv.includes("--unbound");
const gapMs = num("gap-ms", 1500);
const steadyS = num("steady-s", 30);
const name = `cold-${size}${stored ? "-stored" : unbound ? "-unbound" : ""}`;
const out = new Results(path.join(o.out, labelOf(o.kind), name));

const { dir, sets } = await prepared({
   ...o,
   name: `${name}-${batch}x${per}`,
   cpus: cores(o.cpus, workers),
   workers,
   sets: [
      {
         prefix: "cold",
         sizes: sizesOf(size),
         packages: Math.ceil(batch / per),
         versions: per + 1,
         share: "none",
         boundEvery: stored || unbound ? 1 : 0,
         leaveUnbound: unbound,
         firstTag: 1,
         tinyLatest: true,
      },
      {
         prefix: "warm",
         sizes: sizesOf(size),
         packages: num("warm", 4),
         versions: 1,
         share: "none",
         boundEvery: 0,
         firstTag: 1001,
      },
   ],
});
const [cold, warm] = sets as [(typeof sets)[0], (typeof sets)[0]];
restore(dir);
const start = (as: string): Promise<Server> =>
   Server.start({
      kind: o.kind,
      root: path.join(dir, "run"),
      config: path.join(dir, "config.json"),
      work: dir,
      log: path.join(out.dir, `${as}.log`),
      samples: path.join(out.dir, `${as}.samples.jsonl`),
      cpus: cores(o.cpus, workers),
      workers,
      port: o.port,
      memoryMib: o.memoryMib,
      bun: o.bun,
   });
const right = (r: Reply): Reply => {
   if (r.wrong) throw new Error(`a wrong answer: ${r.wrong}`);
   return r;
};
const mustBeCold = async (
   server: Server,
   versions: Version[],
): Promise<void> => {
   await server.cold(versions);
};

for (let b = 0; b * batch < count; b++) {
   await out.once(`batch-${b + 1}`, async () => {
      const at = machine();
      const as = `batch-${b + 1}`;
      const server = await start(as);
      const load = new Traffic(
         () => server,
         () => warm.all,
         rate,
      );
      try {
         await mustBeCold(server, cold.older);
         await settle(15);
         const from = Date.now();
         await settle(steadyS);
         const to = Date.now();
         const compiles0 = await server.compiles();
         const queries: Record<string, unknown>[] = [];
         for (const v of cold.older.slice(
            0,
            Math.min(batch, count - b * batch),
         )) {
            const t0 = Date.now();
            const cpu0 = server.cpu();
            const first = await askTag(server, v);
            // The load's own end: what follows the answer (a store write, a collection) is its cost too.
            await sleep(500);
            const t1 = Date.now();
            const cpuS = server.cpu() - cpu0;
            const again =
               first.status === 200
                  ? right(await askTag(server, v))
                  : undefined;
            const form =
               stored && first.status === 200
                  ? {
                       first: right(await askStored(server, v)).ms,
                       second: right(await askStored(server, v)).ms,
                    }
                  : undefined;
            queries.push({
               id: v.id,
               status: first.status,
               wrong: first.wrong,
               ms: round(first.ms, 1),
               againMs: again && round(again.ms, 1),
               storedFirstMs: form && round(form.first, 1),
               storedSecondMs: form && round(form.second, 1),
               cpuS,
               t0,
               t1,
               end: t0 + first.ms,
            });
            await sleep(gapMs);
         }
         const compiles = (await server.compiles()) - compiles0;
         const ended = Date.now();
         await load.stop();
         const rows = samples(path.join(out.dir, `${as}.samples.jsonl`));
         const steady = window(rows, from, to);
         const each = queries.map((q) => {
            const { t0, t1, end, ...rest } = q as {
               t0: number;
               t1: number;
               end: number;
               cpuS: number;
            };
            const beside = traffic(load.seen, t0, end);
            return {
               ...rest,
               cpuS: round(rest.cpuS, 3),
               ownCpuS: round(
                  rest.cpuS - ((steady?.averageCores ?? 0) * (t1 - t0)) / 1000,
                  3,
               ),
               others: { n: beside.n, p95: beside.p95, worst: beside.worst },
               longestStallMs: Math.max(
                  0,
                  ...rows
                     .filter((r) => r.t > t0 && r.t - r.s * 1000 < end)
                     .map((r) => r.stall),
               ),
            };
         });
         return {
            machine: at,
            readyMs: server.readyMs,
            compiles,
            during: window(rows, to, ended),
            rate,
            workers,
            generatorLateMs: round(load.lateMs, 0),
            steady: { ...steady, others: traffic(load.seen, from, to) },
            all: { others: traffic(load.seen, from, Date.now()) },
            killed: server.killed(),
            queries: each,
         };
      } finally {
         await load.stop();
         await server.stop();
      }
   });
}

for (let i = 1; i <= num("fresh", 0); i++) {
   await out.once(`fresh-${i}`, async () => {
      const server = await start(`fresh-${i}`);
      try {
         const v = cold.older[i % cold.older.length]!;
         await mustBeCold(server, [v]);
         const cpu0 = server.cpu();
         const first = right(await askTag(server, v));
         const cpuS = server.cpu() - cpu0;
         return {
            readyMs: server.readyMs,
            cpuAtReady: round(server.cpuAtReady, 2),
            ms: round(first.ms, 1),
            cpuS: round(cpuS),
            status: first.status,
            secondVersionMs: round(
               right(
                  await askTag(
                     server,
                     cold.older[(i + 1) % cold.older.length]!,
                  ),
               ).ms,
               1,
            ),
            againMs: round(right(await askTag(server, v)).ms, 1),
         };
      } finally {
         await server.stop();
      }
   });
}

const together = num("at-once", 0);
// Ten versions together, then ten queries together on one version, which should load it once.
for (const [i, same] of Array.from(
   { length: together ? 2 * num("at-once-runs", 3) : 0 },
   (_, k) => [(k >> 1) + 1, k % 2 === 1] as const,
)) {
   const as = `${same ? "same-version" : "at-once"}-${i}`;
   await out.once(as, async () => {
      const server = await start(as);
      const load = new Traffic(
         () => server,
         () => warm.all,
         rate,
      );
      try {
         const versions = same
            ? Array.from({ length: together }, () => cold.older[0]!)
            : cold.older.slice(0, together);
         await mustBeCold(server, versions);
         const loads0 = await server.loads();
         await settle(15);
         const from = Date.now();
         await settle(steadyS);
         const t0 = Date.now();
         const cpu0 = server.cpu();
         const replies = await Promise.all(
            versions.map((v) => askTag(server, v)),
         );
         const end = Date.now();
         await sleep(2000);
         const cpuS = server.cpu() - cpu0;
         await load.stop();
         const rows = samples(path.join(out.dir, `${as}.samples.jsonl`));
         const steady = window(rows, from, t0);
         return {
            workers,
            rate,
            wallMs: end - t0,
            loads: (await server.loads()) - loads0,
            ms: spread(
               replies.filter((r) => r.status === 200).map((r) => r.ms),
            ),
            refused: replies.filter((r) => r.status === 503).length,
            wrong: replies.filter((r) => r.wrong).map((r) => r.wrong),
            ownCpuS: round(
               cpuS - ((steady?.averageCores ?? 0) * (end + 2000 - t0)) / 1000,
            ),
            steady: { ...steady, others: traffic(load.seen, from, t0) },
            during: {
               ...window(rows, t0, end),
               others: traffic(load.seen, t0, end),
            },
         };
      } finally {
         await load.stop();
         await server.stop();
      }
   });
}

// The summary is made from the files, so that it covers every batch, whenever it ran.
const { readdirSync, readFileSync } = await import("fs");
const results = (prefix: string) =>
   readdirSync(out.dir)
      .filter((f) => f.startsWith(prefix) && f.endsWith(".json"))
      .map((f) => JSON.parse(readFileSync(path.join(out.dir, f), "utf8")));
type Q = {
   ms: number;
   againMs: number;
   storedFirstMs?: number;
   storedSecondMs?: number;
   ownCpuS: number;
   longestStallMs: number;
   status: number;
   others: { p95?: number; worst?: number };
};
const q = results("batch-").flatMap((b) => b.queries as Q[]);
const ok = q.filter((x) => x.status === 200);
const fresh = results("fresh-") as {
   ms: number;
   secondVersionMs: number;
   cpuS: number;
}[];
out.save("summary", {
   size,
   stored,
   asked: q.length,
   refused: q.length - ok.length,
   coldMs: spread(ok.map((x) => x.ms)),
   warmMs: spread(ok.map((x) => x.againMs)),
   ownCpuS: {
      median: round(
         [...ok.map((x) => x.ownCpuS)].sort((a, b) => a - b)[ok.length >> 1] ??
            NaN,
      ),
   },
   ...(stored
      ? {
           firstStoredMs: spread(ok.map((x) => x.storedFirstMs!)),
           secondStoredMs: spread(ok.map((x) => x.storedSecondMs!)),
        }
      : {}),
   othersSteadyP95: results("batch-").map((b) => b.steady.others.p95),
   othersP95DuringMedian: quantile(
      ok.flatMap((x) => (x.others.p95 === undefined ? [] : [x.others.p95])),
      0.5,
   ),
   othersWorst: Math.max(0, ...ok.map((x) => x.others.worst ?? 0)),
   longestStallMs: Math.max(0, ...ok.map((x) => x.longestStallMs)),
   wrong: results("batch-").reduce((n, b) => n + b.all.others.wrongCount, 0),
   ...(fresh.length
      ? {
           freshMs: spread(fresh.map((x) => x.ms)),
           freshSecondMs: spread(fresh.map((x) => x.secondVersionMs)),
        }
      : {}),
});
console.log(readFileSync(path.join(out.dir, "summary.json"), "utf8"));
process.exit(0);
