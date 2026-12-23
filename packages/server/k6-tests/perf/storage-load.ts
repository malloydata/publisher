// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `storage` scenario: package versions in memory and on disk, every answer
// checked (docs/load-test.md, S1 to S10). Rows that wait for work not yet
// landed are listed as pending, with what they wait for. Run it with
// perf/fleet.ts.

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
import { generatePackage } from "./gen-package.ts";
import {
   dimSource,
   factSource,
   storedSource,
   writeData,
} from "./lib/answers.ts";
import {
   askTag,
   Checks,
   clean,
   Client,
   held,
   load,
   memoryFigures,
   MIB,
   mibOf,
   sampleMemory,
   settle,
   sleep,
   summary,
   Watch,
   type Check,
   type Job,
} from "./lib/drive.ts";
import {
   JUDGES_MEMORY,
   underCeiling,
   wants,
   type LoadContext,
} from "./lib/load-context.ts";
import { procSample } from "./lib/proc.ts";
import { serverLabel, type Server } from "./lib/server.ts";

const ENV = "store";
const ROWS = 1000;
const FOLDER = "check";
const DRAIN_MS = 60_000;
const PLANS_AT_ONCE = 8;

/**
 * What a new version changes: nothing but its number; one model file; or the
 * file every other model imports (and the one that names the version, so that
 * its answers can be told apart).
 */
const PACKAGES = ["same", "onefile", "basefile"] as const;
type Pkg = (typeof PACKAGES)[number];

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
   ) {}

   static async open(x: LoadContext, dir: string): Promise<Versions> {
      const base = path.join(x.dataDir, `storage-${x.size.preset}`);
      const marker = path.join(base, ".generated");
      if (!existsSync(marker)) {
         rmSync(base, { recursive: true, force: true });
         await generatePackage({
            dir: base,
            preset: x.size.preset,
            rows: ROWS,
         });
         await writeData(base, { parquet: ROWS }, FOLDER);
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
      return new Versions(base, dir);
   }

   write(pkg: Pkg, k: number): string {
      const dir = path.join(this.dir, pkg, String(k));
      cpSync(this.base, dir, { recursive: true });
      writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: pkg,
            version: idOf(k),
            description: "storage load test",
         }),
      );
      writeFileSync(
         path.join(dir, "check.malloy"),
         dimSource(FOLDER) +
            factSource("fact", "fact.parquet", {
               folder: FOLDER,
               version: this.tag(pkg, k),
            }) +
            storedSource("fact"),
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

   /** What version `k`'s answer names. */
   tag(pkg: Pkg, k: number): number {
      return pkg === "same" ? 0 : k;
   }

   latest(pkg: Pkg): number {
      return Math.max(...this.live.get(pkg)!);
   }

   async publish(client: Client, pkg: Pkg, k: number): Promise<void> {
      const dir = this.write(pkg, k);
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
               (t) => t === this.tag(pkg, k),
               idOf(k),
            );
            const gone =
               !this.live.get(pkg)!.has(k) &&
               [404, 410].includes(r.reply.status);
            if (gone) return { reply: r.reply };
            const state = this.live.get(pkg)!.has(k) ? "published" : "deleted";
            return r.wrong
               ? { ...r, wrong: `${idOf(k)}, ${state}: ${r.wrong}` }
               : r;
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

/** Run jobs one after another; the first thing wrong, if anything. */
async function inTurn(all: Job[]): Promise<string | undefined> {
   let first: string | undefined;
   for (const job of all) {
      const { wrong } = await job.run();
      if (wrong) first ??= `${job.name}: ${wrong}`;
   }
   return first;
}

function diskBytes(dir: string): number {
   if (!existsSync(dir)) return 0;
   let bytes = 0;
   for (const e of readdirSync(dir, { withFileTypes: true, recursive: true })) {
      if (e.isFile()) bytes += statSync(path.join(e.parentPath, e.name)).size;
   }
   return bytes;
}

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

function writeConfig(file: string, versions: Versions): void {
   writeFileSync(
      file,
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: PACKAGES.map((p) => ({
                  name: p,
                  location: versions.write(p, 1),
               })),
               connections: [],
            },
         ],
      }),
   );
   for (const p of PACKAGES) versions.live.get(p)!.add(1);
}

export async function runStorage(x: LoadContext): Promise<Check[]> {
   const checks = new Checks("storage");
   const z = x.size;
   const work = path.join(x.tmp, "storage");
   mkdirSync(work, { recursive: true });
   const versions = await Versions.open(x, path.join(work, "versions"));
   const root = path.join(work, "root");
   const configPath = path.join(work, "config.json");
   writeConfig(configPath, versions);
   const phase = async (
      id: string,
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
         !latest && !all,
         latest ??
            all ??
            `ready in ${server.bootMs} ms, each latest ${latestMs} ms later, every version ${allMs} ms later; CPU ${cpuReady.toFixed(1)}, ${cpuLatest.toFixed(1)}, ${cpuAll.toFixed(1)} s`,
         {
            "S1 ready ms": server.bootMs,
            "S1 ms to every latest": server.bootMs + latestMs,
            "S1 ms to every version": server.bootMs + allMs,
            "S1 CPU s to ready": cpuReady,
            "S1 CPU s to every latest": cpuLatest,
            "S1 CPU s to every version": cpuAll,
         },
      );
      checks.pending(
         "S1",
         "a restart compiles nothing, and spends at most a quarter of the CPU",
         "saved compiled models (C2a, C2b)",
      );
   });
   if (wants(x, "S2")) {
      checks.pending(
         "S2",
         "a restart with the saves deleted is right, and ready in at most 1.25 × the time",
         "saved compiled models (C2a)",
      );
   }

   await phase("S5", async () => {
      const server = await start("sharing");
      const client = new Client(server, ENV);
      const read = async () => {
         await x.probe("gc");
         return sampleMemory(server, await client.metrics());
      };
      // The first load pays for the worker and the runtime: not one version's cost.
      const warm = await inTurn(
         PACKAGES.map((p) => versions.job(client, p, versions.latest(p))),
      );
      const wrong = [warm];
      const figures: Record<string, number> = {};
      const start0 = await read();
      const loaded0 = await client.loaded();
      for (const pkg of PACKAGES) {
         const before = await read();
         const had = await client.loaded(pkg);
         wrong.push(
            await inTurn(
               [...versions.live.get(pkg)!].map((k) =>
                  versions.job(client, pkg, k),
               ),
            ),
         );
         const after = await read();
         const more = (await client.loaded(pkg)) - had;
         if (more > 0) {
            figures[`S5 main heap MiB a version, ${pkg}`] =
               ((after.mainHeapBytes ?? NaN) - (before.mainHeapBytes ?? NaN)) /
               MIB /
               more;
            if (JUDGES_MEMORY) {
               figures[`S5 private MiB a version, ${pkg}`] =
                  ((held(after) ?? NaN) - (held(before) ?? NaN)) / MIB / more;
            }
         }
         figures[`S5 disk KiB a version, ${pkg}`] =
            diskBytes(path.join(root, "publisher_data", ENV, pkg)) /
            1024 /
            versions.live.get(pkg)!.size;
      }
      // Private memory moves in steps far larger than one version, so a
      // package's own figure says less than all of them together.
      const end = await read();
      if (JUDGES_MEMORY) {
         figures["S5 private MiB a version, all"] =
            ((held(end) ?? NaN) - (held(start0) ?? NaN)) /
            MIB /
            ((await client.loaded()) - loaded0);
      }
      const bad = wrong.find((w) => w);
      checks.add(
         "S5",
         "memory and disk for one more version, by what it changes",
         bad ? false : "reported",
         bad ??
            Object.entries(figures)
               .map(([k, v]) => `${k.slice(3)} ${v.toFixed(1)}`)
               .join("; "),
         figures,
      );
      checks.pending(
         "S5",
         "a version with one file changed costs at most a quarter of a full one",
         "sharing compiled models between versions (the storage design)",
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
      checks.pending(
         "S6",
         "a plan is computed when asked for, once, and never at a restart",
         "plans on demand (the storage design)",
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
      const wrong = await inTurn(versions.all(c));
      checks.add(
         "S3",
         "killed under load, a server comes back with every published version, each right",
         clean(r) && lost.length === 0 && !wrong,
         wrong ??
            (lost.length
               ? `lost ${lost.map(idOf).join(", ")}`
               : `before it: ${summary(r)}; the publish it cut off is ${cutOff ? "there, and right" : "not there"}; ready again in ${again.bootMs} ms`),
         { "S3 ready ms": again.bootMs },
      );
   });

   await phase("S7", () =>
      underCeiling(
         x,
         checks,
         "S7",
         { root, configPath },
         async (server, onSample) => {
            const client = new Client(server, ENV);
            const watch = new Watch(server, client, 1000, onSample);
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
                        .replaceOne(
                           client,
                           replaced % 2 ? "basefile" : "onefile",
                        )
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
               ok: clean(r) && bad.length === 0 && r.requests > r.refused,
               detail: `${summary(r)}; ${replaced} replaced, ${refused.length} refused${bad[0] ? `, one with ${bad[0]}` : ""}; ${loaded} loaded at the end; private ${mibOf(last && held(last))}, main heap ${mibOf(last?.mainHeapBytes)}, worker heap ${mibOf(last?.workerHeapBytes)}, DuckDB's count ${mibOf(last?.duckdbBytes)} MiB`,
            };
         },
      ),
   );
   if (wants(x, "S7b")) {
      checks.pending(
         "S7b",
         "loaded versions stay inside their byte budget, and a reload compiles nothing",
         "the budget on loaded versions (M4)",
      );
   }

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
      checks.add(
         "S4",
         `answers stay right while ${z.rounds * 2} versions are replaced`,
         clean(r),
         summary(r),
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
      const boxes = await settle(
         async () =>
            (await sampleMemory(server, await client.metrics())).sandboxes,
         (n) => n === undefined || n <= PACKAGES.length,
         DRAIN_MS,
      );
      const after = await read();
      const wrong = await inTurn(versions.all(client));
      checks.add(
         "S4",
         "deleting all but one version of each package unloads them",
         loaded.settled && boxes.settled && !wrong,
         wrong ??
            `${loadedBefore} loaded, then ${loaded.value}; ${boxes.value ?? "?"} sandboxes after ${(boxes.ms / 1000).toFixed(0)} s; main heap ${mibOf(full.mainHeapBytes)} to ${mibOf(after.mainHeapBytes)}, held ${mibOf(held(full))} to ${mibOf(held(after))} MiB`,
         {
            ...memoryFigures("S4 full", full),
            ...memoryFigures("S4 unloaded", after),
         },
      );
   });

   if (wants(x, "S8")) {
      checks.pending(
         "S8",
         "a manifest bind under load recompiles nothing, and answers stay right",
         "binding without a recompile (C5, #2745)",
      );
   }
   if (wants(x, "S9")) {
      checks.pending(
         "S9",
         "damaged saves and a full disk cost a compile, never an error",
         "saved compiled models (C2a, C2d)",
      );
   }

   const from = x.upgradeFrom;
   if (from && x.server.kind === "local") {
      await phase("S10", async () => {
         const dir = path.join(work, "upgrade");
         const old = await Versions.open(x, path.join(dir, "versions"));
         mkdirSync(dir, { recursive: true });
         const config = path.join(dir, "config.json");
         writeConfig(config, old);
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
         const wrong = await inTurn(old.all(client));
         checks.add(
            "S10",
            `a folder ${serverLabel(from)} made serves all ${total} versions here`,
            !wrongBefore && !wrong,
            wrongBefore ??
               wrong ??
               `ready in ${server.bootMs} ms with ${cpuReady.toFixed(1)} s of CPU; ${cpuOf(server).toFixed(1)} s once every version answered`,
            { "S10 ready ms": server.bootMs, "S10 CPU s to ready": cpuReady },
         );
      });
   }
   return checks.list;
}
