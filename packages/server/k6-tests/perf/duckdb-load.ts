// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `duckdb` scenario: Publisher's DuckDB under load, every answer checked
// (docs/load-test.md, D1 to D10). Run it with perf/fleet.ts, which starts the
// servers; this decides what they are asked.

import { SQL } from "bun";
import {
   existsSync,
   mkdirSync,
   readdirSync,
   rmSync,
   statSync,
   writeFileSync,
} from "fs";
import path from "path";
import {
   checkListing,
   dimSource,
   distinct,
   FACT_SQL,
   ENDLESS_QUERY,
   ENDLESS_SOURCE,
   factSource,
   listing,
   listingBytes,
   questions,
   rolled,
   stored,
   storedSource,
   total,
   writeData,
   type Answer,
} from "./lib/answers.ts";
import {
   askTag,
   Checks,
   Client,
   freshGauge,
   held,
   latenciesOf,
   LIMITED,
   load,
   memoryFigures,
   MIB,
   mibOf,
   percentile,
   sampleMemory,
   settle,
   sleep,
   Watch,
   type Check,
   type Job,
   type LoadResult,
   type Memory,
} from "./lib/drive.ts";
import {
   asked,
   JUDGES_MEMORY,
   underCeiling,
   wants,
   type CheckId,
   type LoadContext,
} from "./lib/load-context.ts";
import { slope } from "./lib/m0.ts";
import { promSum } from "./lib/sampler.ts";
import { serverEntry, type ServerKind } from "./lib/server.ts";

const ENV = "duck";
/** An unloaded version's sandbox closes after a 30 s drain. */
const DRAIN_MS = 60_000;
const SPILL_POLL_MS = 50;
/** Shorter windows hold too few builds and answers to judge a p95 by. */
const JUDGED_LOAD_S = 30;

/**
 * The numbers in a package's model and in its files, one for each package and
 * version, so an answer names the version it came from (lib/answers.ts). The
 * small packages are 1 and up; version k of the replaced one is REPLACED + k.
 */
const STORED = 501;
const COPIED = 502;
const REPLACED = 1000;

/** Write a package folder: its data, one index.malloy, and its version. */
async function writePackage(
   dir: string,
   name: string,
   version: string,
   rows: Parameters<typeof writeData>[1],
   malloy: string,
   data = 0,
): Promise<string> {
   mkdirSync(dir, { recursive: true });
   writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name, version, description: "duckdb load test" }),
   );
   writeFileSync(path.join(dir, "index.malloy"), malloy);
   await writeData(dir, rows, { data });
   return dir;
}

/** A small package whose model and files both carry `number`, so no other can pass for it. */
const taggedPackage = (
   dir: string,
   name: string,
   version: string,
   number: number,
   rows: number,
): Promise<string> =>
   writePackage(
      dir,
      name,
      version,
      { parquet: rows },
      dimSource() + factSource("fact", "fact.parquet", { model: number }),
      number,
   );

const jobs = (
   client: Client,
   pkg: string,
   prefix: string,
   as: Answer[],
): Job[] =>
   as.map((a) => ({
      name: `${prefix} ${a.name}`,
      run: () => client.ask(pkg, a),
      mayRunOut: a.name === "distinct",
   }));

/** The same jobs, none of them let off when DuckDB runs out of memory. */
const withRoom = (all: Job[]): Job[] =>
   all.map((j) => ({ ...j, mayRunOut: false }));

const roundRobin =
   (all: Job[]) =>
   (n: number): Job =>
      all[n % all.length]!;

// ── The managed database an extract is kept in (D7) ───────────────────────

interface Lake {
   connections: object[];
   destinations: object[];
   close(): Promise<void>;
}

/**
 * Run statements in the DuckDB the server under test ships. A catalog made by
 * a newer one has a format an older release refuses. In a process of its own,
 * since one process should not load two builds of the library.
 */
async function runWithDuckdbOf(
   server: ServerKind,
   statements: string[],
): Promise<void> {
   const script = `
      const { createRequire } = require("module");
      const { DuckDBInstance } = createRequire(process.env.SERVER_ENTRY)("@duckdb/node-api");
      const c = await (await DuckDBInstance.create(":memory:")).connect();
      for (const sql of JSON.parse(process.env.STATEMENTS)) await c.run(sql);
      c.closeSync();`;
   const proc = Bun.spawn(["bun", "-e", script], {
      env: {
         ...process.env,
         SERVER_ENTRY: serverEntry(server),
         STATEMENTS: JSON.stringify(statements),
      },
      stdout: "ignore",
      stderr: "pipe",
   });
   const said = await new Response(proc.stderr).text();
   if ((await proc.exited) !== 0) {
      throw new Error(`making the managed database: ${said.slice(-500)}`);
   }
}

async function openLake(
   url: string,
   dir: string,
   server: ServerKind,
): Promise<Lake> {
   const admin = new SQL(url);
   const db = `load_lake_${process.pid}`;
   await admin.unsafe(`CREATE DATABASE ${db}`);
   const close = async (): Promise<void> => {
      await admin.unsafe(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`);
      await admin.close();
   };
   try {
      const u = new URL(url);
      const pg = {
         host: u.hostname,
         port: Number(u.port || 5432),
         userName: decodeURIComponent(u.username),
         password: decodeURIComponent(u.password),
      };
      const bucketUrl = `${path.join(dir, "lake")}/`;
      mkdirSync(bucketUrl, { recursive: true });
      await runWithDuckdbOf(server, [
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres",
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${db} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${bucketUrl}')`,
         "CREATE SCHEMA lake.materialized",
      ]);
      const ducklakeConnection = {
         catalog: { postgresConnection: { ...pg, databaseName: db } },
         storage: { bucketUrl },
      };
      return {
         connections: [
            {
               name: "lake",
               type: "ducklake",
               managed: true,
               ducklakeConnection,
            },
         ],
         destinations: [
            {
               name: "lake",
               type: "ducklake",
               ducklakeConnection: {
                  ...ducklakeConnection,
                  destinationSchema: "materialized",
               },
            },
         ],
         close,
      };
   } catch (err) {
      await close();
      throw err;
   }
}

const EXTRACT_MODEL = `
#(extract) into="lake.copied" freshness.window="24h"
source: copied is fact -> { select: id, grp, amount } extend {
  measure: n is count(), total is amount.sum()
}
`;

const copied = (rows: number, data: number): Answer => ({
   name: "extract",
   malloy: "run: copied -> { aggregate: n, total }",
   rows: [{ n: rows, total: total(rows, data) }],
});

// ── Growth over a long run (D10) ──────────────────────────────────────────

/** How much a figure rose over the last half of a run, and as a share a minute. */
function growth(
   samples: Memory[],
   read: (m: Memory) => number | undefined,
): { rise: number; perMinute: number } | undefined {
   const half = samples.slice(Math.floor(samples.length / 2));
   const values = half
      .map(read)
      .filter((v): v is number => v !== undefined && Number.isFinite(v));
   const perSecond = slope(
      half.map((m) => m.s),
      half.map(read),
   );
   if (perSecond === undefined || values.length === 0) return undefined;
   const mean = values.reduce((a, b) => a + b, 0) / values.length;
   return {
      rise: perSecond * (half.at(-1)!.s - half[0]!.s),
      perMinute: (perSecond * 60) / mean,
   };
}

/** The spill package's facts, read through a connection of the environment. */
const ROOMY_SOURCE = `source: roomy is roomy_db.table('fact')
`;

const roomy = (rows: number) => ({
   name: "roomy_db",
   type: "duckdb",
   duckdbConnection: {
      // Made as it is read: a connection may open no file.
      setupSQL: `CREATE VIEW IF NOT EXISTS fact AS ${FACT_SQL(rows)};`,
   },
});

/** DuckDB's spill files under `dir`: how many, and their size. */
function spillFiles(dir: string): { files: number; bytes: number } {
   const out = { files: 0, bytes: 0 };
   if (!existsSync(dir)) return out;
   for (const e of readdirSync(dir, { withFileTypes: true, recursive: true })) {
      if (!e.isFile() || !e.name.startsWith("duckdb_temp")) continue;
      // DuckDB 2.0 keeps an empty marker for each open instance.
      if (e.name.endsWith("_owner")) continue;
      try {
         out.bytes += statSync(path.join(e.parentPath, e.name)).size;
         out.files++;
      } catch {
         // Removed as we looked.
      }
   }
   return out;
}

export async function runDuckdb(x: LoadContext): Promise<Check[]> {
   const checks = new Checks("duckdb");
   const z = x.size;
   const work = path.join(x.tmp, "duckdb");
   const pkgs = path.join(x.dataDir, "duckdb");
   const { parquet, csv, json, small } = z.rows;

   const big = await writePackage(
      path.join(pkgs, `big-${parquet}`),
      "big",
      "1.0.0",
      { parquet, csv, json },
      [
         dimSource(),
         factSource("fact", "fact.parquet"),
         factSource("fact_csv", "fact.csv"),
         factSource("fact_json", "fact.json"),
         ENDLESS_SOURCE,
      ].join("\n"),
   );
   const storedPkg = await writePackage(
      path.join(pkgs, `stored-${json}`),
      "stored",
      "1.0.0",
      { parquet: json },
      dimSource() +
         factSource("fact", "fact.parquet", { rollup: true }) +
         storedSource("fact"),
      STORED,
   );
   const smallDirs: string[] = [];
   for (let i = 1; i <= z.sandboxes; i++) {
      smallDirs.push(
         await taggedPackage(
            path.join(pkgs, `small-${small}-${i}`),
            `small_${i}`,
            "1.0.0",
            i,
            small,
         ),
      );
   }
   /** A version of the package D8 and D10b replace. */
   const versionDir = (k: number): Promise<string> =>
      taggedPackage(
         path.join(work, "versions", String(k)),
         "replaced",
         `1.0.${k}`,
         REPLACED + k,
         small,
      );

   mkdirSync(work, { recursive: true });
   const lake = x.extractPostgres
      ? await openLake(x.extractPostgres, work, x.server)
      : undefined;
   try {
      const root = path.join(work, "root");
      const configPath = path.join(work, "config.json");
      writeFileSync(
         configPath,
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "big", location: big }],
                  connections: lake?.connections ?? [],
                  storageDestinations: lake?.destinations ?? [],
               },
            ],
         }),
      );
      const env = {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         PUBLISHER_QUERY_MAX_ROWS: String(z.maxRows),
         PUBLISHER_QUERY_MAX_RESPONSE_BYTES: String(z.maxBytes),
      };
      const server = await x.start({
         root,
         configPath,
         init: true,
         log: "duckdb",
         env,
      });
      const client = new Client(server, ENV);
      const memory = async (): Promise<Memory> => {
         await x.probe("gc");
         return sampleMemory(server, await client.metrics());
      };
      const phase = async (id: CheckId, run: () => Promise<void>) => {
         if (wants(x, id)) await checks.phase(id, run);
      };

      // Published whatever phases run: later ones ask them.
      const beforeSandboxes = await memory();
      // What the allocator holds after a free is no sandbox's own.
      await x.probe("flush");
      const flushedBefore = await memory();
      for (const [i, dir] of smallDirs.entries()) {
         await client.publish(`small_${i + 1}`, dir);
      }
      await client.publish("stored", storedPkg);
      /** The newest version published, and the newest whose publish has begun. */
      let newest = 1;
      let begun = 1;
      await client.publish("replaced", await versionDir(1));

      const smallJobs: Job[] = smallDirs.map((_, i) => ({
         name: "small tagged",
         run: () =>
            askTag(
               client,
               `small_${i + 1}`,
               small,
               ({ model, data }) => model === i + 1 && data === i + 1,
            ),
      }));
      const parquetJobs = withRoom(
         jobs(client, "big", "parquet", questions("fact", parquet)),
      );
      const csvJobs = withRoom(
         jobs(client, "big", "csv", questions("fact_csv", csv)),
      );
      const jsonJobs = withRoom(
         jobs(client, "big", "json", questions("fact_json", json)),
      );
      const pageJob: Job = {
         name: "parquet page",
         run: async () => {
            const reply = await client.query("big", listing("fact", 1000));
            return {
               reply,
               wrong:
                  reply.status === 200
                     ? checkListing(reply.rows, 1000)
                     : `${reply.status} ${reply.text.slice(0, 200)}`,
            };
         },
      };
      const mix = [
         ...parquetJobs,
         ...csvJobs.slice(0, 3),
         ...jsonJobs.slice(0, 3),
         ...smallJobs.slice(0, 6),
         pageJob,
      ];

      await phase("D1", async () => {
         const first: (string | undefined)[] = [];
         for (const job of smallJobs) first.push((await job.run()).wrong);
         const after = await memory();
         await x.probe("flush");
         const flushedAfter = await memory();
         const together = await load(
            Math.min(32, smallJobs.length),
            roundRobin(smallJobs),
            sleep(z.loadS * 1000),
         );
         checks.answers(
            "D1",
            "every sandbox answers as itself, asked together",
            [together],
            {
               wrong: first.find((w) => w),
               figures: {
                  "D1 p95 ms": percentile(latenciesOf(together), 0.95),
               },
            },
         );
         const loaded = await client.loaded();
         await freshGauge();
         const boxes = await settle(
            async () =>
               (await sampleMemory(server, await client.metrics())).sandboxes,
            (n) => n === undefined || n >= smallJobs.length,
            15_000,
         );
         checks.add(
            "D1",
            "one sandbox for each loaded version",
            boxes.value === undefined
               ? "not measured"
               : boxes.settled && boxes.value <= loaded,
            `${boxes.value ?? "?"} sandboxes, ${loaded} versions loaded`,
         );
         const perSandbox = (from: Memory, to: Memory): number =>
            ((held(to) ?? NaN) - (held(from) ?? NaN)) / (z.sandboxes + 2);
         const each = perSandbox(beforeSandboxes, after);
         const own = perSandbox(flushedBefore, flushedAfter);
         checks.add(
            "D1",
            "memory for one more small package, queried once",
            JUDGES_MEMORY ? "reported" : "not judged",
            `${(each / MIB).toFixed(1)} MiB, ${(own / MIB).toFixed(1)} with the allocator flushed, its compiled model included`,
            JUDGES_MEMORY
               ? {
                    "D1 private MiB per sandbox": each / MIB,
                    "D1 private MiB per sandbox, flushed": own / MIB,
                    "D1 main heap MiB per sandbox":
                       ((flushedAfter.mainHeapBytes ?? NaN) -
                          (flushedBefore.mainHeapBytes ?? NaN)) /
                       MIB /
                       (z.sandboxes + 2),
                 }
               : {},
         );
      });

      await phase("D2", async () => {
         for (const [format, all] of [
            ["parquet", parquetJobs],
            ["csv", csvJobs],
            ["json", jsonJobs],
         ] as const) {
            const r = await load(1, roundRobin(all), sleep(z.loadS * 1000));
            checks.answers("D2", `${format} answers are right`, [r], {
               figures: {
                  [`D2 p95 ms ${format}`]: percentile(latenciesOf(r), 0.95),
               },
            });
         }
      });

      await phase("D3", async () => {
         const before = await memory();
         const count = z.maxRows;
         const bare = listingBytes(count);
         const width = (share: number): number =>
            Math.max(1, Math.floor((z.maxBytes * share - bare) / count));
         for (const [what, rows, wide, status] of [
            ["at the row limit", count, 0, 200],
            ["one row past it", count + 1, 0, 413],
            ["near the byte limit", count, width(0.9), 200],
            ["past the byte limit", count, width(1.1), 413],
         ] as const) {
            const reply = await client.query(
               "big",
               listing("fact", rows, wide),
            );
            const wrong =
               reply.status !== status
                  ? `${reply.status}, not ${status}: ${reply.text.slice(0, 200)}`
                  : status === 200
                    ? checkListing(reply.rows, rows, wide)
                    : undefined;
            checks.add(
               "D3",
               `a result ${what} answers ${status}`,
               !wrong,
               wrong ??
                  `${(reply.text.length / 1e6).toFixed(1)} MB in ${reply.ms.toFixed(0)} ms`,
               { [`D3 ms ${what}`]: reply.ms },
            );
         }
         for (let i = 0; i < 10; i++) {
            await client.query("big", listing("fact", count, width(1.1)));
         }
         const next = await client.ask("big", questions("fact", parquet)[0]!);
         const after = await memory();
         checks.add(
            "D3",
            "right after ten refusals",
            !next.wrong,
            next.wrong ??
               `memory ${mibOf(held(before))} to ${mibOf(held(after))} MiB`,
         );
      });

      /** What a flush left before D4's burst, and what the burst held. */
      let beforeLoad: Memory | undefined;
      let afterLoad: Memory | undefined;
      const flushedNow = async (): Promise<Memory> => {
         await x.probe("gc");
         await x.probe("flush");
         await sleep(1000);
         return sampleMemory(server, await client.metrics());
      };
      await phase("D4", async () => {
         const alone = await load(1, roundRobin(mix), sleep(z.loadS * 1000));
         beforeLoad = await flushedNow();
         const watch = new Watch(server, client, 1000);
         const r = await load(
            z.clients,
            roundRobin(mix),
            sleep(z.loadS * 1000),
         );
         const samples = await watch.stop();
         afterLoad = samples.at(-1);
         const p95 = percentile(latenciesOf(r), 0.95);
         checks.answers(
            "D4",
            `one client, then ${z.clients}, get right answers`,
            [alone, r],
            {
               more: `p95 ${percentile(latenciesOf(alone), 0.95).toFixed(0)}, then ${p95.toFixed(0)} ms`,
               figures: {
                  "D4 p95 ms": p95,
                  "D4 answers a second": r.answered / z.loadS,
               },
            },
         );
      });

      await phase("D6", async () => {
         if (!beforeLoad) {
            checks.add(
               "D6",
               "memory freed after a load goes back",
               "not judged",
               "needs D4, whose load it follows",
            );
            return;
         }
         await sleep(15_000);
         const idle = await sampleMemory(server, await client.metrics());
         const collected = await memory();
         const flushed = await flushedNow();
         const over = (now: Memory, then: Memory): number =>
            (held(now) ?? NaN) / (held(then) ?? NaN);
         checks.add(
            "D6",
            "idle after load, it holds at most 1.15 × what a flush leaves",
            JUDGES_MEMORY ? over(idle, flushed) <= 1.15 : "not judged",
            `under load ${mibOf(afterLoad && held(afterLoad))}, idle ${mibOf(held(idle))}, collected ${mibOf(held(collected))}, flushed ${mibOf(held(flushed))} MiB; DuckDB counts ${mibOf(flushed.duckdbBytes)}`,
            {
               ...memoryFigures("D6 idle", idle),
               ...memoryFigures("D6 flushed", flushed),
            },
         );
         // What a flush cannot free is held for good, or leaked.
         checks.add(
            "D6",
            "a flush after the load leaves at most 1.3 × what one before it left",
            JUDGES_MEMORY ? over(flushed, beforeLoad) <= 1.3 : "not judged",
            `${mibOf(held(beforeLoad))}, then ${mibOf(held(flushed))} MiB`,
         );
      });

      if (wants(x, "D7") && lake) {
         await client.publish(
            "copied",
            await writePackage(
               path.join(work, "copied"),
               "copied",
               "1.0.0",
               { parquet: json },
               dimSource() + factSource("fact", "fact.parquet") + EXTRACT_MODEL,
               COPIED,
            ),
         );
      }
      /** Build a package's tables; what went wrong, if anything. */
      const built = async (pkg: string): Promise<string | undefined> => {
         const b = await client.build(pkg);
         const failed = Object.keys(b.manifest?.failures ?? {}).length;
         return b.status === "MANIFEST_FILE_READY" && failed === 0
            ? undefined
            : `${pkg}: ${b.status}, ${failed} failed: ${b.error ?? JSON.stringify(b.manifest?.failures ?? {}).slice(0, 200)}`;
      };
      await phase("D7", async () => {
         const answers = [stored(json, STORED), rolled("fact", json, STORED)];
         const reads = [
            ...jobs(client, "stored", "stored", answers),
            ...jobs(
               client,
               "stored",
               "base",
               questions("fact", json, STORED).slice(0, 3),
            ),
         ];
         // Asked before any build: an extract is never answered live, so it is
         // left out until its first build.
         const quiet = await load(
            z.clients,
            roundRobin(reads),
            sleep(z.loadS * 1000),
         );
         const problems: (string | undefined)[] = [];
         if (lake) {
            problems.push(await built("copied"));
            reads.push(
               ...jobs(client, "copied", "copied", [copied(json, COPIED)]),
            );
         }
         const building = (async () => {
            for (let i = 0; i < z.rounds; i++) {
               problems.push(await built("stored"));
               if (lake) problems.push(await built("copied"));
            }
         })();
         const busy = await load(z.clients, roundRobin(reads), building);
         const failed = problems.filter((p) => p !== undefined);
         checks.answers("D7", "answers stay right before and during builds", [
            quiet,
            busy,
         ]);
         checks.add(
            "D7",
            `${problems.length} builds succeed under load`,
            failed.length === 0,
            failed[0] ?? "all did",
         );
         const p95 = [quiet, busy].map((r) =>
            percentile(latenciesOf(r, "base scan"), 0.95),
         ) as [number, number];
         checks.add(
            "D7",
            "queries take at most twice as long while tables build",
            z.loadS < JUDGED_LOAD_S
               ? "not judged"
               : p95[1] <= Math.max(2 * p95[0], p95[0] + 5),
            `p95 ${p95[0].toFixed(0)} to ${p95[1].toFixed(0)} ms`,
            { "D7 p95 ms during builds": p95[1] },
         );
         for (const [pkg, a, from] of [
            ["stored", answers[0]!, "database"],
            ["stored", answers[1]!, "database"],
            ...(lake
               ? [["copied", copied(json, COPIED), "extract"] as const]
               : []),
         ] as const) {
            const { reply, wrong } = await client.ask(pkg, a);
            checks.add(
               "D7",
               `the ${a.name} answers from what was built`,
               !wrong && reply.servedFrom === from,
               wrong ?? `right, servedFrom ${reply.servedFrom}`,
            );
         }
         if (!lake) {
            checks.add(
               "D7",
               "an extract is built and read under load",
               "not judged",
               "needs --extract-postgres",
            );
         }
      });

      /** Publish the next version, then delete the one before the last, `times` over or until `until`. */
      const replace = async (
         c: Client,
         more: (done: number) => boolean,
         paceMs: number,
      ): Promise<void> => {
         for (let done = 0; more(done); done++) {
            const k = newest + 1;
            const dir = await versionDir(k);
            begun = k;
            await c.publish("replaced", dir);
            newest = k;
            if (k > 2) await c.deleteVersion("replaced", `1.0.${k - 2}`);
            rmSync(dir, { recursive: true, force: true });
            await sleep(paceMs);
         }
      };
      /** `latest` must be a version that was latest at some moment of the request. */
      const latestJob = (c: Client): Job => ({
         name: "latest",
         run: () => {
            const oldest = newest;
            return askTag(
               c,
               "replaced",
               small,
               ({ model, data }) =>
                  model === data &&
                  model >= REPLACED + oldest &&
                  model <= REPLACED + begun,
            );
         },
      });
      const namedJob = (c: Client): Job => ({
         name: "named",
         run: async () => {
            const v = newest;
            const r = await askTag(
               c,
               "replaced",
               small,
               ({ model, data }) =>
                  model === REPLACED + v && data === REPLACED + v,
               `1.0.${v}`,
            );
            // Deleted once two newer ones are out: refusing it then is right.
            const gone = begun >= v + 2 && [404, 410].includes(r.reply.status);
            return gone ? { reply: r.reply, gone } : r;
         },
      });

      await phase("D8", async () => {
         await freshGauge();
         const before = await sampleMemory(server, await client.metrics());
         const r = await load(
            z.clients,
            (n) =>
               [latestJob(client), namedJob(client), mix[n % mix.length]!][
                  n % 3
               ]!,
            replace(client, (done) => done < z.rounds * 2, 500),
         );
         checks.answers(
            "D8",
            `every answer is its version's while ${z.rounds * 2} versions are replaced`,
            [r],
            {
               figures: {
                  "D8 p95 ms latest": percentile(
                     latenciesOf(r, "latest"),
                     0.95,
                  ),
               },
            },
         );
         const want = (await client.versionIds("replaced")).length;
         const base = (before.sandboxes ?? NaN) + want - 1;
         // An older reading would be from before the last replacements.
         await freshGauge();
         const end = await settle(
            async () =>
               (await sampleMemory(server, await client.metrics())).sandboxes,
            (n) => n === undefined || n <= base,
            DRAIN_MS,
         );
         checks.add(
            "D8",
            "a replaced version's sandbox closes",
            end.value === undefined || Number.isNaN(base)
               ? "not measured"
               : end.settled,
            `${end.value ?? "?"} open, ${before.sandboxes ?? "?"} before, ${want} versions kept, after ${(end.ms / 1000).toFixed(0)} s`,
         );
      });

      await phase("D9", async () => {
         const slots = async (): Promise<number> =>
            promSum(await client.metrics(), "publisher_query_active_slots") ??
            0;
         const cpu = async (): Promise<number> => {
            const a = (await sampleMemory(server, "")).cpuS ?? NaN;
            await sleep(2000);
            return (((await sampleMemory(server, "")).cpuS ?? NaN) - a) / 2;
         };
         const gone = new AbortController();
         const asked = Array.from({ length: 4 }, () =>
            client
               .query("big", ENDLESS_QUERY, { signal: gone.signal })
               .catch(() => undefined),
         );
         const ran = await settle(slots, (n) => n >= 4, 10_000);
         gone.abort();
         await Promise.all(asked);
         const freed = await settle(slots, (n) => n === 0, 30_000);
         const quiet = await settle(cpu, (cores) => cores < 0.5, 30_000);
         checks.add(
            "D9",
            "a query whose client hung up stops",
            !ran.settled ? "not judged" : freed.settled && quiet.settled,
            `${ran.value} running; slots free after ${freed.ms} ms (${freed.value} left), CPU at ${quiet.value.toFixed(1)} cores after ${quiet.ms} ms`,
            { "D9 ms to stop": freed.ms },
         );
         const timed = await Promise.all(
            Array.from({ length: 4 }, () =>
               client.query("big", ENDLESS_QUERY, { timeoutMs: 1000 }),
            ),
         );
         const slowest = Math.max(...timed.map((r) => r.ms));
         checks.add(
            "D9",
            "a query past its timeoutMs answers 504 within 2 s of it",
            timed.every((r) => r.status === 504) && slowest <= 3000,
            `${timed.map((r) => r.status).join(", ")}, the slowest in ${slowest.toFixed(0)} ms for a 1000 ms limit`,
         );
         const after = await client.ask("big", questions("fact", parquet)[0]!);
         checks.add(
            "D9",
            "the next answer is right",
            !after.wrong,
            after.wrong ?? `in ${after.reply.ms.toFixed(0)} ms`,
         );
      });

      await phase("D10", async () => {
         const watch = new Watch(
            server,
            client,
            Math.min(5000, (z.steadyS * 1000) / 20),
         );
         const all = [
            ...mix,
            ...jobs(client, "stored", "stored", [
               stored(json, STORED),
               rolled("fact", json, STORED),
            ]),
         ];
         const problems: (string | undefined)[] = [];
         const end = Date.now() + z.steadyS * 1000;
         const rebuilds = (async () => {
            while (Date.now() < end) {
               problems.push(await built("stored"));
               await sleep(Math.min(20_000, Math.max(0, end - Date.now())));
            }
         })();
         const r: LoadResult = await load(z.clients, roundRobin(all), rebuilds);
         const samples = await watch.stop();
         checks.answers("D10", "answers stay right", [r]);
         checks.add(
            "D10",
            "every rebuild succeeds",
            problems.length > 0 && problems.every((p) => !p),
            problems.find((p) => p) ?? `${problems.length} did`,
         );
         const memoryRise = growth(samples, held);
         const long = z.steadyS >= 300;
         checks.add(
            "D10",
            "memory grows by at most 1% a minute over the last half",
            !JUDGES_MEMORY || !long
               ? "not judged"
               : memoryRise
                 ? memoryRise.perMinute <= 0.01
                 : "not measured",
            memoryRise
               ? `${(memoryRise.perMinute * 100).toFixed(2)}% a minute, ${mibOf(memoryRise.rise)} MiB over it`
               : "no samples",
            {
               "D10 % a minute": memoryRise && memoryRise.perMinute * 100,
               ...(samples.length
                  ? memoryFigures("D10 end", samples.at(-1)!)
                  : {}),
            },
         );
         for (const [what, read] of [
            ["open files", (m: Memory) => m.openFiles],
            ["threads", (m: Memory) => m.threads],
         ] as const) {
            const g = growth(samples, read);
            const last = samples.map(read).findLast((v) => v !== undefined);
            checks.add(
               "D10",
               `${what} stay flat over the last half`,
               g && long
                  ? g.rise <= Math.max(10, 0.05 * (last ?? 0))
                  : "not judged",
               g
                  ? `${g.rise.toFixed(1)} more, ${last} at the end`
                  : "not read on this system",
            );
         }
      });

      const alive = server.proc.exitCode === null;
      checks.add(
         "all",
         "the server ran to the end",
         alive,
         alive
            ? "it did"
            : `exit code ${server.proc.exitCode}, signal ${server.proc.signalCode}`,
      );
      const heldAtEnd = alive
         ? held(await sampleMemory(server, await client.metrics()))
         : undefined;
      await x.stop();

      await phase("D5", async () => {
         const temp = path.join(work, "spill-temp");
         const spillPkg = await writePackage(
            path.join(pkgs, `spill-${z.spill.rows}`),
            "spill",
            "1.0.0",
            { parquet: z.spill.rows },
            dimSource() + factSource("fact", "fact.parquet") + ROOMY_SOURCE,
         );
         const spillRoot = path.join(work, "spill-root");
         const config = path.join(work, "spill.json");
         writeFileSync(
            config,
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: "spill", location: spillPkg }],
                     connections: [roomy(z.spill.rows)],
                  },
               ],
            }),
         );
         const low = await x.start({
            root: spillRoot,
            configPath: config,
            init: true,
            log: "duckdb-spill",
            env: {
               ...env,
               PUBLISHER_DUCKDB_MEMORY_LIMIT: z.spill.memoryLimit,
               PUBLISHER_DUCKDB_TEMP_DIRECTORY: temp,
            },
         });
         try {
            const c = new Client(low, ENV);
            let peak = 0;
            let done = false;
            const look = (async () => {
               while (!done) {
                  peak = Math.max(
                     peak,
                     spillFiles(temp).bytes,
                     spillFiles(spillRoot).bytes,
                  );
                  await sleep(SPILL_POLL_MS);
               }
            })();
            const small = questions("fact", z.spill.rows)[1]!;
            // A package's sandbox may not spill (docs/configuration.md), so it
            // refuses; a connection may, and must then be right.
            const refused = await c.ask(
               "spill",
               distinct("fact", z.spill.rows),
            );
            const next = await c.ask("spill", small);
            const said = refused.reply.text.includes(
               "QUERY_RESOURCES_EXHAUSTED",
            );
            checks.add(
               "D5",
               `past ${z.spill.memoryLimit} a package's sandbox is right or says it ran out, and answers the next query`,
               !next.wrong &&
                  (!refused.wrong || (refused.reply.status === 503 && said)),
               next.wrong ??
                  (refused.wrong
                     ? `${refused.reply.status}${said ? " QUERY_RESOURCES_EXHAUSTED" : ""}, then right`
                     : "right"),
            );
            const big = distinct("roomy", z.spill.rows);
            const one = await c.ask("spill", big);
            const three = await Promise.all(
               [1, 2, 3].map(() => c.ask("spill", big)),
            );
            done = true;
            await look;
            const wrong = [one, ...three].map((r) => r.wrong).find((w) => w);
            checks.add(
               "D5",
               `through a connection, an aggregate over ${z.spill.rows} groups is right at ${z.spill.memoryLimit}, alone and three at once`,
               !wrong,
               wrong ?? `alone in ${one.reply.ms.toFixed(0)} ms`,
               { "D5 ms alone": one.reply.ms },
            );
            checks.add(
               "D5",
               "it spilled",
               peak > 0 ? true : "not judged",
               `at most ${mibOf(peak)} MiB on disk`,
            );
            const left = await settle(
               async () => spillFiles(temp).files + spillFiles(spillRoot).files,
               (n) => n === 0,
               10_000,
            );
            checks.add(
               "D5",
               "no spill file is left behind",
               left.settled,
               `${left.value} left, of ${spillFiles(temp).bytes + spillFiles(spillRoot).bytes} bytes`,
            );
         } finally {
            await x.stop();
         }
      });

      await phase("D6b", async () => {
         if (!heldAtEnd)
            throw new Error("the first server gave no memory figure");
         // The high-water mark is 80% of this, so the same load crosses it.
         const max = Math.round(heldAtEnd);
         const s = await x.start({
            root,
            configPath,
            init: false,
            log: "duckdb-governor",
            env: {
               ...env,
               PUBLISHER_MEMORY_MAX_BYTES: String(max),
               PUBLISHER_MEMORY_CHECK_INTERVAL_MS: "1000",
            },
         });
         try {
            const c = new Client(s, ENV);
            const again = jobs(c, "big", "parquet", questions("fact", parquet));
            const watch = new Watch(s, c, 1000);
            const r = await load(
               z.clients,
               roundRobin(again),
               sleep(z.loadS * 1000),
            );
            const most = Math.max(
               ...(await watch.stop()).map((m) => m.rssBytes ?? 0),
            );
            const under = await sampleMemory(s, await c.metrics());
            // The server's own flush while queries run is counted there too.
            const governors = (await c.metrics())
               .split("\n")
               .filter((line) => !line.includes('action="periodic_flush"'))
               .join("\n");
            const count =
               promSum(governors, "publisher_memory_releases_total") ?? 0;
            await sleep(30_000);
            const after = await sampleMemory(s, await c.metrics());
            checks.add(
               "D6b",
               "the memory governor releases memory under pressure",
               count === 0 ? "not judged" : "reported",
               count === 0
                  ? `never under pressure: at most ${mibOf(most)} of ${mibOf(max)} MiB`
                  : `${count} releases; resident at most ${mibOf(most)} of ${mibOf(max)} MiB; private ${mibOf(held(under))} MiB as the load ended, ${mibOf(held(after))} MiB 30 s later`,
               memoryFigures("D6b idle", after),
            );
            checks.answers("D6b", "answers stay right under pressure", [r], {
               floor: LIMITED,
               short: "not judged",
               unproved: count === 0 ? "never under pressure" : undefined,
            });
         } finally {
            await x.stop();
         }
      });

      await phase("D10b", () =>
         underCeiling(
            x,
            checks,
            "D10b",
            { root, configPath, env },
            async (s, onSample) => {
               const c = new Client(s, ENV);
               const watch = new Watch(s, c, 1000, onSample);
               const end = Date.now() + z.ceilingS * 1000;
               const again = [
                  ...jobs(c, "big", "parquet", questions("fact", parquet)),
                  ...jobs(
                     c,
                     "big",
                     "csv",
                     questions("fact_csv", csv).slice(0, 3),
                  ),
                  latestJob(c),
                  namedJob(c),
               ];
               const refusals: string[] = [];
               const newestBefore = newest;
               const r = await load(
                  z.clients,
                  roundRobin(again),
                  (async () => {
                     while (Date.now() < end) {
                        await replace(c, (done) => done < 1, 1000).catch(
                           (err: unknown) => {
                              refusals.push(String(err));
                           },
                        );
                     }
                  })(),
               );
               const last = (await watch.stop()).at(-1);
               // A 503 is the governor doing its work; anything else is not.
               const bad = refusals.filter((e) => !/ 503 /.test(e));
               const replaced = newest - newestBefore;
               return {
                  load: r,
                  wrong: bad[0] ?? (replaced ? undefined : "nothing replaced"),
                  more: `${replaced} versions replaced, ${refusals.length} publishes refused; at the end private ${mibOf(last && held(last))}, main heap ${mibOf(last?.mainHeapBytes)}, worker heap ${mibOf(last?.workerHeapBytes)}, DuckDB's count ${mibOf(last?.duckdbBytes)} MiB`,
               };
            },
         ),
      );
   } finally {
      await x.stop();
      await lake?.close();
   }
   checks.proved(asked(x, "duckdb"), x.mustMeasure);
   return checks.list;
}
