// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `storage` scenario: package versions in memory and on disk, every answer
// checked (docs/load-test.md, S1 to S13). Run it with perf/fleet.ts.

import { SQL } from "bun";
import {
   cpSync,
   existsSync,
   mkdirSync,
   readdirSync,
   readFileSync,
   rmSync,
   statSync,
   writeFileSync,
} from "fs";
import path from "path";
import {
   compilesBetween,
   compilesIn,
   type Compiles,
} from "../../tests/harness/compile_goal.ts";
import { generatePackage } from "./gen-package.ts";
import {
   dimSource,
   factSource,
   rowsSource,
   stored,
   storedSource,
   writeData,
} from "./lib/answers.ts";
import {
   askTag,
   Checks,
   Client,
   FEW,
   freshGauge,
   growth,
   held,
   load,
   memoryFigures,
   MIB,
   mibOf,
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
import { procSample } from "./lib/proc.ts";
import { promSum } from "./lib/sampler.ts";
import { serverLabel, type Server } from "./lib/server.ts";

const ENV = "store";
const ROWS = 1000;
const FOLDER = "check";
const DRAIN_MS = 60_000;
const PLANS_AT_ONCE = 8;
const QUIET_MS = 10_000;
/** How often the steady run (S13) restarts its server. */
const RESTART_EVERY_S = 1800;
/** A run this long keeps its second half in one server, since a restart hides a slow leak. */
const LONG_RUN_S = 7200;
/** Between two rounds of its publish, delete and builds. */
const ROUND_EVERY_MS = 15_000;
/** Shorter than this, a server still fills up: its growth says nothing. */
const JUDGED_STRETCH_S = 300;

/**
 * What a new version changes beside its number and its rows: no model file; the
 * one that names the version; or that one and the file every other model
 * imports.
 */
const PACKAGES = ["same", "onefile", "basefile"] as const;
type Pkg = (typeof PACKAGES)[number];
/** Each package numbers its versions from here, so no two share a number. */
const FROM: Record<Pkg, number> = {
   same: 10_000,
   onefile: 20_000,
   basefile: 30_000,
};

const idOf = (k: number): string => `1.0.${k}`;

/** Writes version folders, all from one generated package. */
class Versions {
   /** Versions published and not deleted, by number. */
   readonly live = new Map<Pkg, Set<number>>(
      PACKAGES.map((p) => [p, new Set<number>()]),
   );

   private constructor(
      private readonly base: string,
      private readonly dir: string,
      /** The connection that keeps stored tables, one for each version; undefined: the package's own. */
      private readonly tablesIn: string | undefined,
   ) {}

   static async open(
      x: LoadContext,
      dir: string,
      tablesIn?: string,
   ): Promise<Versions> {
      const base = path.join(x.dataDir, `storage-${x.size.preset}`);
      const marker = path.join(base, ".generated");
      if (!existsSync(marker)) {
         rmSync(base, { recursive: true, force: true });
         await generatePackage({
            dir: base,
            preset: x.size.preset,
            rows: ROWS,
         });
         await writeData(base, { parquet: ROWS }, { folder: FOLDER });
         const index = path.join(base, "index.malloy");
         writeFileSync(
            index,
            readFileSync(index, "utf8").replace(
               /^export \{ /m,
               () =>
                  'import { fact, stored_by_k } from "check.malloy"\n\nexport { fact, stored_by_k, ',
            ),
         );
         writeFileSync(marker, "");
      }
      return new Versions(base, dir, tablesIn);
   }

   async write(pkg: Pkg, k: number): Promise<string> {
      const dir = path.join(this.dir, pkg, String(k));
      cpSync(this.base, dir, { recursive: true });
      await writeData(
         dir,
         { parquet: ROWS },
         { folder: FOLDER, data: FROM[pkg] + k },
      );
      writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: pkg,
            version: idOf(k),
            description: "storage load test",
            ...(this.tablesIn && { materialization: { scope: "version" } }),
         }),
      );
      writeFileSync(
         path.join(dir, "check.malloy"),
         dimSource(FOLDER) +
            factSource("fact", "fact.parquet", {
               folder: FOLDER,
               model: this.model(pkg, k),
            }) +
            (this.tablesIn
               ? rowsSource("keyed", this.tablesIn, ROWS, this.model(pkg, k)) +
                 storedSource("keyed")
               : storedSource("fact")),
      );
      if (pkg === "basefile") {
         const base = path.join(dir, "base.malloy");
         writeFileSync(
            base,
            readFileSync(base, "utf8").replace(
               "measure: customer_count is count()",
               () =>
                  `measure: customer_count is count()\n  measure: changed_${k} is count() + ${k}`,
            ),
         );
      }
      return dir;
   }

   /** The number in version `k`'s model; its files' is always FROM + k. */
   private model(pkg: Pkg, k: number): number {
      return FROM[pkg] + (pkg === "same" ? 0 : k);
   }

   latest(pkg: Pkg): number {
      return Math.max(...this.live.get(pkg)!);
   }

   async publish(client: Client, pkg: Pkg, k: number): Promise<void> {
      const dir = await this.write(pkg, k);
      try {
         await client.publish(pkg, dir);
         this.live.get(pkg)!.add(k);
      } finally {
         rmSync(dir, { recursive: true, force: true });
      }
   }

   /** Ask version `k` by its id; one deleted meanwhile may be refused. */
   job(client: Client, pkg: Pkg, k: number): Job {
      return {
         name: pkg,
         run: async () => {
            const r = await askTag(
               client,
               pkg,
               ROWS,
               ({ model, data }) =>
                  model === this.model(pkg, k) && data === FROM[pkg] + k,
               idOf(k),
            );
            const gone =
               !this.live.get(pkg)!.has(k) &&
               [404, 410].includes(r.reply.status);
            if (gone) return { reply: r.reply, gone };
            const state = this.live.get(pkg)!.has(k) ? "published" : "deleted";
            return r.wrong
               ? { ...r, wrong: `${idOf(k)}, ${state}: ${r.wrong}` }
               : r;
         },
      };
   }

   /** Ask the stored table of version `k`, which `built` says a build has made. */
   storedJob(client: Client, pkg: Pkg, k: number, built: boolean): Job {
      return {
         name: `${pkg}, stored`,
         run: async () => {
            const r = await client.ask(pkg, stored(ROWS, this.model(pkg, k)), {
               versionId: idOf(k),
            });
            if (
               !this.live.get(pkg)!.has(k) &&
               [404, 410].includes(r.reply.status)
            )
               return { reply: r.reply, gone: true };
            const from = r.reply.servedFrom ?? "live";
            const wrong =
               r.wrong ??
               (built && from !== "database"
                  ? `built, and served ${from}`
                  : undefined);
            return { reply: r.reply, wrong: wrong && `${idOf(k)}: ${wrong}` };
         },
      };
   }

   /** Every live version, asked in turn. */
   all(client: Client): Job[] {
      return PACKAGES.flatMap((p) =>
         [...this.live.get(p)!].map((k) => this.job(client, p, k)),
      );
   }

   /** Publish the next version of `pkg`, then delete its oldest. */
   async replaceOne(client: Client, pkg: Pkg): Promise<void> {
      const live = this.live.get(pkg)!;
      await this.publish(client, pkg, this.latest(pkg) + 1);
      const oldest = Math.min(...live);
      live.delete(oldest);
      try {
         await client.deleteVersion(pkg, idOf(oldest));
      } catch (err) {
         live.add(oldest);
         throw err;
      }
   }
}

/** Run jobs one after another: the first thing wrong, if any, and how many were right. */
async function inTurn(
   all: Job[],
): Promise<{ wrong?: string; answered: number }> {
   if (all.length === 0) return { wrong: "nothing was asked", answered: 0 };
   let first: string | undefined;
   let answered = 0;
   for (const job of all) {
      const { wrong, gone } = await job.run();
      if (wrong || gone)
         first ??= `${job.name}: ${wrong ?? "refused as deleted"}`;
      else answered++;
   }
   return { wrong: first, answered };
}

function diskBytes(dir: string): number {
   if (!existsSync(dir)) return 0;
   let bytes = 0;
   for (const e of readdirSync(dir, { withFileTypes: true, recursive: true })) {
      if (e.isFile()) bytes += statSync(path.join(e.parentPath, e.name)).size;
   }
   return bytes;
}

/** Where a server keeps its compiled models, and in `versions` a file for each version. */
const savesOf = (root: string): string =>
   path.join(root, "publisher_data", ".compiled");

/** The files of the saves, and in `versions` one for each version, by name. */
function savesIn(root: string): string[] {
   const dir = savesOf(root);
   if (!existsSync(dir)) return [];
   return readdirSync(dir, { withFileTypes: true, recursive: true })
      .filter((e) => e.isFile())
      .map((e) => path.relative(dir, path.join(e.parentPath, e.name)))
      .sort();
}

/** Saves nothing lists go once every version is bound, soon after a start: wait until none has gone or come for a while. */
async function settledSaves(
   root: string,
): Promise<{ files: number; bytes: number }> {
   let last = "";
   await settle(
      async () => {
         const was = last;
         last = savesIn(root).join();
         await sleep(QUIET_MS);
         return was === last && last !== "";
      },
      (quiet) => quiet,
      DRAIN_MS,
   );
   return { files: savesIn(root).length, bytes: diskBytes(savesOf(root)) };
}

/** Models compiled since the server of `metrics` started, by reason; undefined from one that does not count them. */
function compiledIn(metrics: string): Compiles | undefined {
   const all = compilesIn(metrics);
   return all && compilesBetween({}, all);
}

const compiles = async (client: Client): Promise<Compiles | undefined> =>
   compiledIn(await client.metrics());

const listed = (c: Compiles): string =>
   Object.entries(c)
      .map(([reason, n]) => `${n} ${reason}`)
      .join(", ") || "none";

const cpuOf = (s: Server): number => procSample(s.proc.pid).cpuS ?? NaN;

/** Publish `count` versions of every package through a server that has the first of each. */
async function publishAll(
   client: Client,
   versions: Versions,
   count: number,
): Promise<void> {
   for (const pkg of PACKAGES) {
      for (let k = 2; k <= count; k++) await versions.publish(client, pkg, k);
   }
}

async function writeConfig(
   file: string,
   versions: Versions,
   connections: object[] = [],
): Promise<void> {
   const packages: { name: Pkg; location: string }[] = [];
   for (const p of PACKAGES) {
      packages.push({ name: p, location: await versions.write(p, 1) });
   }
   writeFileSync(
      file,
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages,
               connections,
            },
         ],
      }),
   );
   for (const p of PACKAGES) versions.live.get(p)!.add(1);
}

/** The connection the steady run's stored tables are kept in. */
const TABLES = "tables";
interface Tables {
   connection: object;
   close(): Promise<void>;
}

/** A database of its own in the Postgres at `url`, so that stored tables outlive a restart. */
async function openTables(url?: string): Promise<Tables | undefined> {
   if (!url) return undefined;
   const admin = new SQL(url);
   const databaseName = `load_tables_${process.pid}`;
   await admin.unsafe(`CREATE DATABASE ${databaseName}`);
   const u = new URL(url);
   return {
      connection: {
         name: TABLES,
         type: "postgres",
         postgresConnection: {
            host: u.hostname,
            port: Number(u.port || 5432),
            userName: decodeURIComponent(u.username),
            password: decodeURIComponent(u.password),
            databaseName,
         },
      },
      close: async () => {
         await admin.unsafe(
            `DROP DATABASE IF EXISTS ${databaseName} WITH (FORCE)`,
         );
         await admin.close();
      },
   };
}

/**
 * S13. Reads over more versions than the limit on compiled models holds, while
 * versions are published, built and deleted, with a restart every half hour.
 */
async function steady(
   x: LoadContext,
   checks: Checks,
   dir: string,
): Promise<void> {
   mkdirSync(dir, { recursive: true });
   const database = await openTables(x.extractPostgres);
   try {
      await steadyOver(x, checks, dir, database);
   } finally {
      await x.stop();
      await database?.close();
   }
}

async function steadyOver(
   x: LoadContext,
   checks: Checks,
   dir: string,
   database: Tables | undefined,
): Promise<void> {
   const z = x.size;
   const versions = await Versions.open(
      x,
      path.join(dir, "versions"),
      database ? TABLES : "duckdb",
   );
   const root = path.join(dir, "root");
   const configPath = path.join(dir, "config.json");
   await writeConfig(configPath, versions, database && [database.connection]);
   const first = await x.start({
      root,
      configPath,
      init: true,
      log: "storage-steady-publish",
   });
   const c = new Client(first, ENV);
   await publishAll(c, versions, z.versions);
   const { wrong: before } = await inTurn(versions.all(c));
   if (before) throw new Error(before);
   const metrics = await c.metrics();
   const whole = promSum(metrics, "publisher_model_cache_bytes");
   await x.stop();
   if (whole === undefined)
      return checks.add(
         "S13",
         "the steady run",
         "not judged",
         "this release keeps no compiled models on disk",
      );
   const maxBytes = Math.floor(whole / 3);
   const firstLimit = promSum(metrics, "publisher_model_cache_max_bytes");

   /** Versions whose stored table a build made. */
   const built = new Map<Pkg, Set<number>>(
      PACKAGES.map((p) => [p, new Set<number>()]),
   );
   const problems = {
      restart: new Set<string>(),
      deleted: new Set<string>(),
      budget: new Set<string>(),
      serving: new Set<string>(),
      bind: new Set<string>(),
      unread: new Set<string>(),
      rounds: new Set<string>(),
   };
   /** The most models one publish compiled, and one version's first build and bind, by package. */
   const cost = {
      publish: new Map<Pkg, number>(),
      build: new Map<Pkg, number>(),
   };
   const add = (to: Map<Pkg, number>, pkg: Pkg, c: Compiles): void => {
      const n = Object.values(c).reduce((a, b) => a + b, 0);
      to.set(pkg, Math.max(n, to.get(pkg) ?? 0));
   };
   const loads: LoadResult[] = [];
   const stretches: Memory[][] = [];
   const ends: Memory[] = [];
   const ready: number[] = [];
   const kept: { files: number; bytes: number }[] = [];
   const mostCached: number[] = [];
   let rounds = 0;
   let fromDisk = 0;
   let inTurnAnswered = 0;

   /** The last second build: what it was of, and what had been compiled before it. */
   let second: { of: string; before: Compiles } | undefined;
   /** Looks at it only now, so that what came after the run settled counts too. */
   const judgeSecond = async (client: Client): Promise<void> => {
      if (!second) return;
      const more = compilesBetween(second.before, (await compiles(client))!);
      if (more.bind) problems.bind.add(`${second.of}: ${listed(more)}`);
      second = undefined;
   };

   /** Publish, delete the oldest, build twice: the second bind has nothing new to compile. */
   const round = async (client: Client): Promise<void> => {
      const pkg = PACKAGES[rounds++ % PACKAGES.length]!;
      const start = (await compiles(client))!;
      await versions.replaceOne(client, pkg);
      const k = versions.latest(pkg);
      let before = (await compiles(client))!;
      add(cost.publish, pkg, compilesBetween(start, before));
      for (const again of [false, true]) {
         const b = await client.build(pkg);
         const failures = Object.keys(b.manifest?.failures ?? {}).length;
         if (b.status !== "MANIFEST_FILE_READY" || failures > 0)
            throw new Error(
               `the build of ${pkg} ${idOf(k)}: ${b.status}, ${failures} failed: ${b.error ?? ""}`,
            );
         built.get(pkg)!.add(k);
         if (again) {
            second = { of: `${pkg} ${idOf(k)}`, before };
            continue;
         }
         const now = (await compiles(client))!;
         add(cost.build, pkg, compilesBetween(before, now));
         before = now;
      }
   };

   const isLong = z.steadyS >= LONG_RUN_S;
   const restartedS = isLong ? z.steadyS / 2 : z.steadyS;
   const count = Math.max(2, Math.round(restartedS / RESTART_EVERY_S));
   const lengths = [
      ...Array.from({ length: count }, () => restartedS / count),
      ...(isLong ? [z.steadyS / 2] : []),
   ];
   for (const [at, stretchS] of lengths.entries()) {
      const i = at + 1;
      const server = await x.start({
         root,
         configPath,
         init: false,
         log: `storage-steady-${i}`,
         env: {
            PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES: String(maxBytes),
         },
      });
      ready.push(server.bootMs);
      // A package's own database is in memory: its tables went with the server.
      if (!database) for (const made of built.values()) made.clear();
      const client = new Client(server, ENV);
      const storedJobs = (): Job[] =>
         PACKAGES.flatMap((p) =>
            [...built.get(p)!]
               .filter((k) => versions.live.get(p)!.has(k))
               .map((k) => versions.storedJob(client, p, k, true)),
         );

      const all = [...versions.all(client), ...storedJobs()];
      const right = await inTurn(all);
      const started = listed((await compiles(client))!);
      if (right.wrong) problems.restart.add(`start ${i}: ${right.wrong}`);
      if (started !== "none")
         problems.restart.add(`start ${i} compiled ${started}`);
      inTurnAnswered += right.answered;

      for (const p of PACKAGES) {
         const live = versions.live.get(p)!;
         const there = (await client.versionIds(p)).sort().join();
         const want = [...live].map(idOf).sort().join();
         if (there !== want)
            problems.deleted.add(`start ${i}: ${p} has ${there}, not ${want}`);
         const deleted = Math.min(...live) - 1;
         if (deleted < 1) continue;
         const { reply } = await versions.job(client, p, deleted).run();
         if (![404, 410].includes(reply.status))
            problems.deleted.add(
               `start ${i}: deleted ${p} ${idOf(deleted)} answers ${reply.status}`,
            );
      }
      kept.push(await settledSaves(root));

      const liveBefore = PACKAGES.map((p) => [...versions.live.get(p)!]);
      const builtBefore = PACKAGES.map((p) => [...built.get(p)!]);
      const answered = new Set<string>();
      const noted = (job: Job, key: string): Job => ({
         ...job,
         run: async () => {
            const r = await job.run();
            if (!r.wrong && !r.gone) answered.add(key);
            return r;
         },
      });
      const reads = (): Job[] =>
         PACKAGES.flatMap((p) =>
            [...versions.live.get(p)!].map((k) =>
               noted(versions.job(client, p, k), `${p} ${k}`),
            ),
         );
      const storedReads = (): Job[] =>
         PACKAGES.flatMap((p) =>
            [...built.get(p)!]
               .filter((k) => versions.live.get(p)!.has(k))
               .map((k) =>
                  noted(
                     versions.storedJob(client, p, k, true),
                     `${p} ${k} stored`,
                  ),
               ),
         );
      const watch = new Watch(
         server,
         client,
         Math.min(5000, (stretchS * 1000) / 20),
      );
      const end = Date.now() + stretchS * 1000;
      loads.push(
         await load(
            z.clients,
            (n) => {
               // Every fourth asks a stored table. Each kind counts on its own, and its
               // stride has no factor in common with their number, so all are read.
               const turn = Math.floor(n / 4);
               const tables = n % 4 === 3 ? storedReads() : [];
               const from = tables.length ? tables : reads();
               return from[
                  ((tables.length ? turn : n - turn) * 7919) % from.length
               ]!;
            },
            (async () => {
               while (Date.now() < end) {
                  await judgeSecond(client);
                  await round(client).catch((err: unknown) =>
                     problems.rounds.add(String(err)),
                  );
                  await sleep(
                     Math.min(ROUND_EVERY_MS, Math.max(0, end - Date.now())),
                  );
               }
            })(),
         ),
      );
      await judgeSecond(client);
      const samples = await watch.stop();
      stretches.push(samples);
      mostCached.push(Math.max(...samples.map((m) => m.modelCacheBytes ?? 0)));
      for (const [j, p] of PACKAGES.entries()) {
         const through = (k: number): boolean => versions.live.get(p)!.has(k);
         for (const key of [
            ...liveBefore[j]!.filter(through).map((k) => `${p} ${k}`),
            ...builtBefore[j]!.filter(through).map((k) => `${p} ${k} stored`),
         ])
            if (!answered.has(key)) problems.unread.add(`stretch ${i}: ${key}`);
      }
      const after = await settle(
         async () =>
            promSum(await client.metrics(), "publisher_model_cache_bytes") ??
            NaN,
         (n) => n <= maxBytes,
         DRAIN_MS,
      );
      if (!after.settled)
         problems.budget.add(
            `start ${i}: ${mibOf(after.value)} MiB of ${mibOf(maxBytes)}`,
         );
      const text = await client.metrics();
      fromDisk +=
         promSum(
            text
               .split("\n")
               .filter((l) => l.includes('from="disk"'))
               .join("\n"),
            "publisher_model_cache_reads_total",
         ) ?? 0;
      const reasons = Object.keys(compiledIn(text)!).filter(
         (r) => !["publish", "bind", "build_plan"].includes(r),
      );
      if (reasons.length)
         problems.serving.add(`start ${i}: ${listed(compiledIn(text)!)}`);
      ends.push(await sampleMemory(server, text));
      await x.stop();
   }

   // The names of the saves come from what is in them. So a start that has to make
   // them all again shows which ones belong there, and what the others left behind.
   const names: Set<string>[] = [];
   for (const log of ["last", "made-again"]) {
      await x.start({
         root,
         configPath,
         init: false,
         log: `storage-steady-${log}`,
      });
      await settledSaves(root);
      names.push(new Set(savesIn(root)));
      await x.stop();
      rmSync(savesOf(root), { recursive: true, force: true });
   }
   const [there, belong] = names as [Set<string>, Set<string>];
   const left = [...there].filter((n) => !belong.has(n));
   const lacking = [...belong].filter((n) => !there.has(n));

   const judge = (
      claim: string,
      found: Set<string>,
      detail: string,
      figures: Record<string, number | undefined> = {},
   ): void =>
      checks.add(
         "S13",
         claim,
         found.size === 0,
         [...[...found].slice(0, 3), detail].join("; "),
         figures,
      );
   checks.answers("S13", "answers stay right", loads, {
      wrong: [...problems.unread][0],
      more: `every version and stored table read in each stretch: ${problems.unread.size ? `no, ${problems.unread.size} never` : "yes"}`,
   });
   judge(
      "every publish, delete and build succeeds",
      problems.rounds,
      `${rounds} rounds of a publish, a delete and two builds`,
   );
   judge(
      "each restart compiles nothing, and every version and stored table answers right",
      problems.restart,
      `${lengths.length} starts${database ? "" : ", stored tables only in memory, as there is no --extract-postgres"}, ${inTurnAnswered} answers in turn; ready in ${ready.map((ms) => ms.toFixed(0)).join(", ")} ms`,
      { "S13 last ready ms": ready.at(-1) },
   );
   judge(
      "a deleted version stays deleted over a restart",
      problems.deleted,
      "the versions listed are the live ones, and a deleted one answers 404 or 410",
   );
   checks.add(
      "S13",
      "the saves are those of the live versions and no other",
      belong.size > 0 && left.length === 0 && lacking.length === 0,
      `${there.size} saves, ${left.length} left behind, ${lacking.length} lacking${left.length + lacking.length ? `: ${[...left, ...lacking].slice(0, 3).join(", ")}` : ""}; at each start ${kept.map((k) => `${k.files} of ${mibOf(k.bytes)} MiB`).join(", ")}`,
      { "S13 last saves": there.size },
   );
   judge(
      "while it serves, only a publish, a build and its bind compile",
      problems.serving,
      `at most, by package: ${PACKAGES.map((p) => `${p} ${cost.publish.get(p) ?? "?"} for a publish and ${cost.build.get(p) ?? "?"} for its first build and bind`).join(", ")}`,
      Object.fromEntries(
         PACKAGES.map((p) => [
            `S13 compiles of a publish, ${p}`,
            cost.publish.get(p),
         ]),
      ),
   );
   judge(
      "a bind with new tables and no new text compiles nothing for it",
      problems.bind,
      `${rounds} did`,
   );
   checks.add(
      "S13",
      "compiled models stay inside their limit",
      problems.budget.size > 0 ? false : fromDisk > 0 ? true : "not judged",
      [
         ...problems.budget,
         `limit ${mibOf(maxBytes)} MiB, a third of what ${whole >= 0.9 * (firstLimit ?? Infinity) ? "the first server's own limit let it keep" : "every version takes"}; at most ${mostCached.map(mibOf).join(", ")} MiB with those in use; ${fromDisk} read from disk again`,
      ].join("; "),
   );

   const long = restartedS / count >= JUDGED_STRETCH_S;
   const rises = stretches.map((s) => growth(s, held)?.perMinute ?? NaN);
   const percent = (n: number): string => (n * 100).toFixed(2);
   checks.add(
      "S13",
      "memory grows by at most 1% a minute over the last half of each stretch",
      !JUDGES_MEMORY || !long
         ? "not judged"
         : rises.some(Number.isNaN)
           ? "not measured"
           : rises.every((r) => r <= 0.01),
      `${rises.map(percent).join(", ")}% a minute`,
      { "S13 most % a minute": Math.max(...rises) * 100 },
   );
   const heldAt = ends.map((m) => held(m) ?? NaN);
   checks.add(
      "S13",
      "the last of the equal stretches ends with at most 1.15 × the memory of the first",
      !JUDGES_MEMORY || !long
         ? "not judged"
         : heldAt[count - 1]! <= 1.15 * heldAt[0]!,
      `${heldAt.map(mibOf).join(", ")} MiB`,
      memoryFigures("S13 end", ends.at(-1)!),
   );
   if (isLong) {
      const share = rises.at(-1)! * (z.steadyS / 4 / 60);
      checks.add(
         "S13",
         "with no restart, memory rises by at most 10% over the last half of the last stretch",
         !JUDGES_MEMORY
            ? "not judged"
            : Number.isNaN(share)
              ? "not measured"
              : share <= 0.1,
         `${percent(share)}% over ${(z.steadyS / 4 / 60).toFixed(0)} minutes`,
         { "S13 % over the last stretch": share * 100 },
      );
   }
   const open = stretches.map((s) => growth(s, (m) => m.openFiles));
   const last = ends.map((m) => m.openFiles);
   const unread = open.some((g) => !g);
   checks.add(
      "S13",
      "open files stay flat over the last half of each stretch",
      unread
         ? JUDGES_MEMORY
            ? "not measured"
            : "not judged"
         : !long
           ? "not judged"
           : open.every((g, i) => g!.rise <= Math.max(10, 0.05 * last[i]!)),
      unread
         ? "not read on this system"
         : `${open.map((g) => g!.rise.toFixed(1)).join(", ")} more; ${last.join(", ")} at the end`,
   );
}

export async function runStorage(x: LoadContext): Promise<Check[]> {
   const checks = new Checks("storage");
   const z = x.size;
   const work = path.join(x.tmp, "storage");
   mkdirSync(work, { recursive: true });
   const versions = await Versions.open(x, path.join(work, "versions"));
   const root = path.join(work, "root");
   const configPath = path.join(work, "config.json");
   await writeConfig(configPath, versions);
   const phase = async (
      id: CheckId,
      run: () => Promise<void>,
   ): Promise<void> => {
      if (!wants(x, id)) return;
      await checks.phase(id, run);
      // A phase that threw may have left its server up.
      await x.stop();
   };
   const start = (log: string): Promise<Server> =>
      x.start({ root, configPath, init: false, log: `storage-${log}` });

   const first = await x.start({
      root,
      configPath,
      init: true,
      log: "storage-publish",
   });
   await publishAll(new Client(first, ENV), versions, z.versions);
   await x.stop();
   const total = z.versions * PACKAGES.length;

   await phase("S1", async () => {
      const server = await start("restart");
      const cpuReady = cpuOf(server);
      const client = new Client(server, ENV);
      const t0 = Date.now();
      const latest = await inTurn(
         PACKAGES.map((p) => versions.job(client, p, versions.latest(p))),
      );
      const latestMs = Date.now() - t0;
      const cpuLatest = cpuOf(server);
      const all = await inTurn(versions.all(client));
      const allMs = Date.now() - t0;
      const cpuAll = cpuOf(server);
      checks.add(
         "S1",
         `after a restart all ${total} versions answer as published`,
         !latest.wrong && !all.wrong && all.answered === total,
         latest.wrong ??
            all.wrong ??
            `${all.answered} answered right; ready in ${server.bootMs} ms, each latest ${latestMs} ms later, every version ${allMs} ms later; CPU ${cpuReady.toFixed(1)}, ${cpuLatest.toFixed(1)}, ${cpuAll.toFixed(1)} s`,
         {
            "S1 ready ms": server.bootMs,
            "S1 ms to every latest": server.bootMs + latestMs,
            "S1 ms to every version": server.bootMs + allMs,
            "S1 CPU s to ready": cpuReady,
            "S1 CPU s to every latest": cpuLatest,
            "S1 CPU s to every version": cpuAll,
         },
         { answered: all.answered },
      );
      const compiled = await compiles(client);
      checks.add(
         "S1",
         "a restart, and the first answer of every version, compile nothing",
         compiled ? listed(compiled) === "none" : "not measured",
         compiled
            ? `compiled: ${listed(compiled)}`
            : "this release does not count its compiles",
      );
   });
   await phase("S2", async () => {
      rmSync(savesOf(root), { recursive: true, force: true });
      const server = await start("saves-deleted");
      const cpuReady = cpuOf(server);
      const client = new Client(server, ENV);
      const all = await inTurn(versions.all(client));
      const compiled = await compiles(client);
      const again = compiled && Object.keys(compiled);
      checks.add(
         "S2",
         "with every save deleted a restart makes them again before it is ready",
         all.wrong || all.answered !== total
            ? false
            : again
              ? again.join() === "startup"
              : "not measured",
         `${all.wrong ?? `${all.answered} answered right`}; ready in ${server.bootMs} ms with ${cpuReady.toFixed(1)} s of CPU; compiled: ${compiled ? listed(compiled) : "not counted"}`,
         { "S2 ready ms": server.bootMs, "S2 CPU s to ready": cpuReady },
         { answered: all.answered },
      );
   });

   await phase("S5", async () => {
      const server = await start("sharing");
      const client = new Client(server, ENV);
      const read = async () => {
         await x.probe("gc");
         // Freed memory the allocator still holds is not a version's.
         await x.probe("flush");
         await freshGauge();
         return sampleMemory(server, await client.metrics());
      };
      // The first load pays for the worker and the runtime: not one version's cost.
      const warm = await inTurn(
         PACKAGES.map((p) => versions.job(client, p, versions.latest(p))),
      );
      const wrong = [warm.wrong];
      const figures: Record<string, number> = {};
      const start0 = await read();
      // Read once each below; the newest of each package is in memory already.
      let readNow = 0;
      for (const pkg of PACKAGES) {
         const before = await read();
         wrong.push(
            (
               await inTurn(
                  [...versions.live.get(pkg)!].map((k) =>
                     versions.job(client, pkg, k),
                  ),
               )
            ).wrong,
         );
         const after = await read();
         const more = versions.live.get(pkg)!.size - 1;
         readNow += more;
         if (more > 0) {
            figures[`S5 main heap MiB a version, ${pkg}`] =
               ((after.mainHeapBytes ?? NaN) - (before.mainHeapBytes ?? NaN)) /
               MIB /
               more;
         }
         figures[`S5 disk KiB a version, ${pkg}`] =
            diskBytes(path.join(root, "publisher_data", ENV, pkg)) /
            1024 /
            versions.live.get(pkg)!.size;
      }
      // Private memory moves in steps of tens of MiB, so only a figure over
      // every version means anything, and the more versions the better.
      const end = await read();
      if (JUDGES_MEMORY && readNow > 0) {
         figures["S5 private MiB a version, all"] =
            ((held(end) ?? NaN) - (held(start0) ?? NaN)) / MIB / readNow;
      }
      if (existsSync(savesOf(root))) {
         figures["S5 saves on disk KiB a version, all"] =
            diskBytes(savesOf(root)) / 1024 / total;
      }
      // At its limit the cache has dropped models, and the figures are too low.
      const limit = promSum(
         await client.metrics(),
         "publisher_model_cache_max_bytes",
      );
      const models = `models in memory ${mibOf(start0.modelCacheBytes)} MiB before, ${mibOf(end.modelCacheBytes)} MiB after, limit ${mibOf(limit)} MiB`;
      const bad = wrong.find((w) => w);
      checks.add(
         "S5",
         "memory and disk for one more version, by what it changes",
         bad ? false : "reported",
         bad ??
            Object.entries(figures)
               .map(([k, v]) => `${k.slice(3)} ${v.toFixed(1)}`)
               .concat(models)
               .join("; "),
         figures,
      );
   });

   await phase("S6", async () => {
      const server = await start("plans");
      const client = new Client(server, ENV);
      const id = idOf(versions.latest("onefile"));
      const cost = async <T>(run: () => Promise<T>): Promise<[T, number]> => {
         const before = cpuOf(server);
         const out = await run();
         return [out, cpuOf(server) - before];
      };
      const [one, cpu1] = await cost(() => client.buildPlan("onefile", id));
      const [two, cpu2] = await cost(() => client.buildPlan("onefile", id));
      const [many, cpuMany] = await cost(() =>
         Promise.all(
            Array.from({ length: PLANS_AT_ONCE }, () =>
               client.buildPlan("onefile", id),
            ),
         ),
      );
      const all = [one, two, ...many];
      const failed = all.find((r) => r.status !== 200);
      const planned = Object.keys(
         (failed ? {} : (JSON.parse(one.text) as { sources?: object }))
            .sources ?? {},
      ).length;
      checks.add(
         "S6",
         "a build plan reads the same first, again and by eight at once",
         !failed && planned > 0 && all.every((r) => r.text === one.text),
         failed
            ? `${failed.status} ${failed.text.slice(0, 200)}`
            : `${planned} sources; ${one.ms.toFixed(0)} ms first after a restart, ${two.ms.toFixed(0)} ms again; CPU ${cpu1.toFixed(2)}, ${cpu2.toFixed(2)}, ${cpuMany.toFixed(2)} s`,
         {
            "S6 ms first": one.ms,
            "S6 ms again": two.ms,
            "S6 CPU s first": cpu1,
            "S6 CPU s eight at once": cpuMany,
         },
      );
   });

   await phase("S3", async () => {
      const server = await start("crash");
      const client = new Client(server, ENV);
      const all = versions.all(client);
      let crashed = false;
      // The publish the crash cuts off: all there, or not there at all.
      let begun = 0;
      const publishing = (async () => {
         while (!crashed) {
            begun = versions.latest("onefile") + 1;
            await versions
               .publish(client, "onefile", begun)
               .catch((err: unknown) => {
                  if (!crashed) throw err;
               });
         }
      })();
      // A publish that fails before the crash fails the phase, below.
      publishing.catch(() => undefined);
      const before = load(
         z.clients,
         (n) => all[n % all.length]!,
         sleep(z.loadS * 1000),
      );
      const r = await before;
      crashed = true;
      server.proc.kill("SIGKILL");
      await publishing;
      await x.stop();
      const again = await start("after-crash");
      const c = new Client(again, ENV);
      const known = new Set(await c.versionIds("onefile"));
      const lost = [...versions.live.get("onefile")!].filter(
         (k) => !known.has(idOf(k)),
      );
      const cutOff =
         known.has(idOf(begun)) && !versions.live.get("onefile")!.has(begun);
      if (cutOff) versions.live.get("onefile")!.add(begun);
      const { wrong, answered } = await inTurn(versions.all(c));
      checks.answers(
         "S3",
         "killed under load, a server comes back with every published version, each right",
         [r],
         {
            floor: FEW,
            wrong:
               wrong ??
               (lost.length ? `lost ${lost.map(idOf).join(", ")}` : undefined),
            more: `after it, ${answered} versions answered right; the publish it cut off is ${cutOff ? "there" : "not there"}; ready again in ${again.bootMs} ms`,
            figures: { "S3 ready ms": again.bootMs },
         },
      );
   });

   await phase("S7", () =>
      underCeiling(x, checks, "S7", { root, configPath }, async (server) => {
         const client = new Client(server, ENV);
         const watch = new Watch(server, client, 1000);
         const end = Date.now() + z.ceilingS * 1000;
         const refused: string[] = [];
         let replaced = 0;
         const r = await load(
            z.clients,
            (n) => {
               const all = versions.all(client);
               // A stride with no factor in common spreads the reads over every version.
               return all[(n * 7919) % all.length]!;
            },
            (async () => {
               while (Date.now() < end) {
                  await versions
                     .replaceOne(client, replaced % 2 ? "basefile" : "onefile")
                     .then(
                        () => replaced++,
                        (err: unknown) => refused.push(String(err)),
                     );
                  await sleep(1000);
               }
            })(),
         );
         const loaded = await client.loaded().catch(() => NaN);
         const last = (await watch.stop()).at(-1);
         const bad = refused.filter((e) => !/ 503 /.test(e));
         return {
            load: r,
            wrong: bad[0] ?? (replaced ? undefined : "nothing replaced"),
            more: `${replaced} replaced, ${refused.length} replacements refused; ${loaded} loaded at the end; private ${mibOf(last && held(last))}, main heap ${mibOf(last?.mainHeapBytes)}, worker heap ${mibOf(last?.workerHeapBytes)}, DuckDB's count ${mibOf(last?.duckdbBytes)} MiB`,
         };
      }),
   );

   await phase("S4", async () => {
      const server = await start("replace");
      const client = new Client(server, ENV);
      const jobsNow = (n: number): Job => {
         const all = versions.all(client);
         return all[n % all.length]!;
      };
      const r = await load(
         z.clients,
         jobsNow,
         (async () => {
            for (let i = 0; i < z.rounds * 2; i++) {
               await versions.replaceOne(
                  client,
                  i % 2 ? "basefile" : "onefile",
               );
            }
         })(),
      );
      checks.answers(
         "S4",
         `answers stay right while ${z.rounds * 2} versions are replaced`,
         [r],
      );
      const read = async () => {
         await x.probe("gc");
         return sampleMemory(server, await client.metrics());
      };
      const full = await read();
      const loadedBefore = await client.loaded();
      for (const p of PACKAGES) {
         const live = versions.live.get(p)!;
         for (const k of [...live].filter((v) => v !== versions.latest(p))) {
            live.delete(k);
            await client.deleteVersion(p, idOf(k));
         }
      }
      const loaded = await settle(
         () => client.loaded(),
         (n) => n <= PACKAGES.length,
         DRAIN_MS,
      );
      await freshGauge();
      const boxes = await settle(
         async () =>
            (await sampleMemory(server, await client.metrics())).sandboxes,
         (n) => n === undefined || n <= PACKAGES.length,
         DRAIN_MS,
      );
      const after = await read();
      const { wrong, answered } = await inTurn(versions.all(client));
      checks.add(
         "S4",
         "deleting all but one version of each package unloads them",
         wrong || !loaded.settled || !boxes.settled
            ? false
            : boxes.value === undefined || loadedBefore <= PACKAGES.length
              ? "not measured"
              : true,
         wrong ??
            `${loadedBefore} loaded, then ${loaded.value}; ${boxes.value ?? "?"} sandboxes after ${(boxes.ms / 1000).toFixed(0)} s; main heap ${mibOf(full.mainHeapBytes)} to ${mibOf(after.mainHeapBytes)}, held ${mibOf(held(full))} to ${mibOf(held(after))} MiB`,
         {
            ...memoryFigures("S4 full", full),
            ...memoryFigures("S4 unloaded", after),
         },
         { answered },
      );
   });

   await phase("S13", () => steady(x, checks, path.join(work, "steady")));

   const from = x.upgradeFrom;
   if (from && x.server.kind === "local") {
      await phase("S10", async () => {
         const dir = path.join(work, "upgrade");
         const old = await Versions.open(x, path.join(dir, "versions"));
         mkdirSync(dir, { recursive: true });
         const config = path.join(dir, "config.json");
         await writeConfig(config, old);
         const at = { root: path.join(dir, "root"), configPath: config };
         const before = await x.start({
            ...at,
            init: true,
            log: "storage-upgrade-from",
            kind: from,
         });
         const oldClient = new Client(before, ENV);
         await publishAll(oldClient, old, z.versions);
         const wrongBefore = await inTurn(old.all(oldClient));
         await x.stop();
         const server = await x.start({
            ...at,
            init: false,
            log: "storage-upgraded",
         });
         const cpuReady = cpuOf(server);
         const client = new Client(server, ENV);
         const now = await inTurn(old.all(client));
         checks.add(
            "S10",
            `a folder ${serverLabel(from)} made serves all ${total} versions here`,
            !wrongBefore.wrong && !now.wrong && now.answered === total,
            wrongBefore.wrong ??
               now.wrong ??
               `${now.answered} answered right; ready in ${server.bootMs} ms with ${cpuReady.toFixed(1)} s of CPU; ${cpuOf(server).toFixed(1)} s once every version answered`,
            { "S10 ready ms": server.bootMs, "S10 CPU s to ready": cpuReady },
            { answered: now.answered },
         );
      });
   }
   checks.proved(asked(x, "storage"), x.mustMeasure);
   return checks.list;
}
