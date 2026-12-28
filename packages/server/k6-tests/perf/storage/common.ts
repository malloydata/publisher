// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the storage load test's scripts share: a server on chosen cores, package versions
// with answers that can be checked, traffic at a set rate, and the reading of the sampler's rows.
import { spawn, spawnSync, type Subprocess } from "bun";
import {
   appendFileSync,
   cpSync,
   existsSync,
   mkdirSync,
   readdirSync,
   readFileSync,
   renameSync,
   rmSync,
   writeFileSync,
} from "fs";
import path from "path";
import { generatePackage } from "../gen-package.ts";
import {
   dimSource,
   difference,
   factSource,
   questions,
   readTag,
   writeData,
   type Answer,
   type Row,
} from "../lib/answers.ts";
import { releaseEntry } from "../lib/server.ts";
import { m0Manifest, type RollupTable } from "../lib/m0.ts";

export const sleep = (ms: number): Promise<void> =>
   new Promise((r) => setTimeout(r, Math.max(0, ms)));
export const ENV = "perf";
const ROWS = 1000;
const FOLDER = "check";

// ── Arguments ─────────────────────────────────────────────────────────────

export const arg = (name: string, fallback?: string): string => {
   const i = process.argv.indexOf(`--${name}`);
   const v = i < 0 ? fallback : process.argv[i + 1];
   if (v === undefined) throw new Error(`--${name} is needed`);
   return v;
};
export const num = (name: string, fallback?: number): number => {
   const n = Number(
      arg(name, fallback === undefined ? undefined : String(fallback)),
   );
   if (!Number.isFinite(n)) throw new Error(`--${name} is not a number`);
   return n;
};

// ── Results: one file for each finished run, so that a stopped job goes on where it was ────

export class Results {
   constructor(readonly dir: string) {
      mkdirSync(dir, { recursive: true });
   }
   done(name: string): boolean {
      return existsSync(path.join(this.dir, `${name}.json`));
   }
   /** Written in one step: a file that is there is complete. */
   save(name: string, value: unknown): void {
      const file = path.join(this.dir, `${name}.json`);
      writeFileSync(`${file}.part`, JSON.stringify(value, null, 1));
      renameSync(`${file}.part`, file);
      console.log(`SAVED ${name} ${new Date().toISOString().slice(11, 19)}`);
   }
   /** Run `work` unless an earlier job finished it. */
   async once(name: string, work: () => Promise<unknown>): Promise<void> {
      if (this.done(name)) return console.log(`HAVE ${name}`);
      console.log(`RUN ${name} ${new Date().toISOString().slice(11, 19)}`);
      this.save(name, await work());
   }
}

// ── The server ────────────────────────────────────────────────────────────

/** "image:0.30.0" (the published image, as the test runs it), "npm:0.30.0" (the same build under this machine's Bun). */
export interface Kind {
   how: "image" | "npm" | "dir";
   version: string;
}
export function kindOf(raw: string): Kind {
   const m = /^(image|npm|dir):(.+)$/.exec(raw);
   if (!m)
      throw new Error(
         `--server is image:<version>, npm:<version> or dir:<packages/server of a built checkout>, not ${raw}`,
      );
   return { how: m[1] as Kind["how"], version: m[2]! };
}
export const labelOf = (k: Kind): string =>
   arg("label", "") || `${k.how}-${k.version.replace(/[^\w.]/g, "_")}`;

export interface StartOptions {
   kind: Kind;
   root: string;
   config: string;
   /** Everything the server reads or writes is under it. */
   work: string;
   log: string;
   /** Cores for the server, as taskset and Docker name them; "" leaves it unpinned. */
   cpus: string;
   workers: number;
   memoryMib?: number;
   port: number;
   init?: boolean;
   samples?: string;
   env?: Record<string, string>;
   /** npm only: a folder beside the release's dist to run instead of it (the profiled copy), and Bun flags. */
   dist?: string;
   bun?: string;
   bunArgs?: string[];
}

const LABEL = "publisher-load=storage";
const docker = (...a: string[]): string => {
   const r = spawnSync(["docker", ...a], { stdout: "pipe", stderr: "pipe" });
   if (r.exitCode !== 0)
      throw new Error(`docker ${a[0]}: ${r.stderr.toString().slice(0, 400)}`);
   return r.stdout.toString().trim();
};
const running = new Set<Server>();
const quit = (code: number) => () => {
   for (const s of running) s.kill();
   process.exit(code);
};
process.on("SIGINT", quit(130));
process.on("SIGTERM", quit(143));
process.on("exit", () => running.forEach((s) => s.kill()));

export class Server {
   url: string;
   pid = 0;
   /** From the start of its process to PUBLISHER_READY. */
   readyMs = 0;
   /** Unix milliseconds. */
   readyAt = 0;
   cpuAtReady = 0;
   private name?: string;
   private proc?: Subprocess;
   private sampler?: Subprocess;
   private cgroup?: string;

   private constructor(private readonly o: StartOptions) {
      this.url = `http://127.0.0.1:${o.port}`;
   }

   static async start(o: StartOptions): Promise<Server> {
      const s = new Server(o);
      running.add(s);
      try {
         await s.up();
         return s;
      } catch (err) {
         await s.stop();
         throw err;
      }
   }

   private async up(): Promise<void> {
      const o = this.o;
      mkdirSync(o.root, { recursive: true });
      const flags = [
         "--root",
         o.root,
         "--config",
         o.config,
         "--port",
         String(o.port),
         "--mcp-port",
         String(o.port + 40),
         "--host",
         "127.0.0.1",
         "--mcp-host",
         "127.0.0.1",
         "--no-mcp-config-file-enabled",
         ...(o.init ? ["--init"] : []),
      ];
      const env: Record<string, string> = {
         NODE_ENV: "production",
         PUBLISHER_PACKAGE_LOAD_WORKERS: String(o.workers),
         PUBLISHER_LOGGING_LEVEL: "warn",
         PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED: "false",
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         UV_THREADPOOL_SIZE: "16",
         ...o.env,
         // A setting that only one release has, such as its limit on loaded versions: --env A=1,B=2
         ...Object.fromEntries(
            arg("env", "")
               .split(",")
               .filter(Boolean)
               .map((e) => e.split(/=(.*)/s).slice(0, 2) as [string, string]),
         ),
      };
      writeFileSync(o.log, "");
      let started: number;
      let follow: Subprocess<"ignore", "pipe", "pipe">;
      if (o.kind.how === "image") {
         this.name = `storage-load-${process.pid}-${o.port}`;
         const image = o.kind.version.includes(":")
            ? o.kind.version
            : `ms2data/malloy-publisher:${o.kind.version}`;
         docker(
            "run",
            "-d",
            "--name",
            this.name,
            "--label",
            LABEL,
            "--no-healthcheck",
            "--network",
            "host",
            "--user",
            `${process.getuid!()}:${process.getgid!()}`,
            ...(o.cpus ? ["--cpuset-cpus", o.cpus] : []),
            ...(o.memoryMib
               ? [
                    "--memory",
                    `${o.memoryMib}m`,
                    "--memory-swap",
                    `${o.memoryMib}m`,
                 ]
               : []),
            "--volume",
            `${o.work}:${o.work}`,
            ...Object.entries(env).flatMap(([k, v]) => ["--env", `${k}=${v}`]),
            image,
            "bun",
            "run",
            "./packages/server/dist/server.mjs",
            ...flags,
         );
         this.pid = Number(
            docker("inspect", "-f", "{{.State.Pid}}", this.name),
         );
         started = Date.parse(
            docker("inspect", "-f", "{{.State.StartedAt}}", this.name),
         );
         follow = spawn(["docker", "logs", "-f", "--timestamps", this.name], {
            stdin: "ignore",
            stdout: "pipe",
            stderr: "pipe",
         });
         if (process.platform === "linux")
            this.cgroup =
               "/sys/fs/cgroup" +
               readFileSync(`/proc/${this.pid}/cgroup`, "utf8")
                  .trim()
                  .split("::")[1];
      } else {
         const entry =
            o.kind.how === "dir"
               ? path.join(o.kind.version, "dist", "server.mjs")
               : releaseEntry(o.kind.version);
         const run = [
            o.bun ?? "bun",
            ...(o.bunArgs ?? []),
            "run",
            o.dist
               ? path.join(
                    path.dirname(path.dirname(entry)),
                    o.dist,
                    "server.mjs",
                 )
               : entry,
            ...flags,
         ];
         started = Date.now();
         follow = spawn(
            [
               ...(o.cpus && process.platform === "linux"
                  ? ["taskset", "-c", o.cpus]
                  : []),
               ...run,
            ],
            {
               cwd: o.root,
               env: { ...process.env, ...env },
               stdin: "ignore",
               stdout: "pipe",
               stderr: "pipe",
            },
         );
         this.proc = follow;
         this.pid = follow.pid;
      }
      if (o.samples) {
         this.sampler = spawn(
            [
               "bun",
               path.join(import.meta.dir, "sampler.ts"),
               "--pid",
               String(this.pid),
               "--url",
               this.url,
               "--out",
               o.samples,
               ...(this.cgroup ? ["--cgroup", "1"] : []),
            ],
            { stdin: "ignore", stdout: "ignore", stderr: "inherit" },
         );
      }
      let failed = "";
      const watch = async (
         stream: ReadableStream<Uint8Array>,
      ): Promise<void> => {
         let rest = "";
         const text = new TextDecoder();
         for await (const chunk of stream) {
            const piece = text.decode(chunk, { stream: true });
            appendFileSync(o.log, piece);
            const lines = (rest + piece).split("\n");
            rest = lines.pop()!;
            for (const line of lines) {
               if (!this.readyAt && line.includes("PUBLISHER_READY")) {
                  const stamp = Date.parse(line.slice(0, 30).split(" ")[0]!);
                  this.readyAt = this.name && stamp ? stamp : Date.now();
                  this.cpuAtReady = this.cpu();
                  if (!/load_errors=0/.test(line)) failed = line;
               }
               if (line.includes("PUBLISHER_INIT_FAILED")) failed = line;
            }
         }
         failed ||= "it ended";
      };
      void watch(follow.stdout);
      void watch(follow.stderr);
      const limit = Date.now() + 4 * 3_600_000;
      while (!this.readyAt) {
         if (failed || Date.now() > limit)
            throw new Error(
               `the server did not start: ${failed || "four hours"}; see ${o.log}`,
            );
         await sleep(20);
      }
      if (failed)
         throw new Error(`the start had load errors: ${failed}; see ${o.log}`);
      this.readyMs = this.readyAt - started;
   }

   /** CPU seconds since it began, threads that ended included. */
   cpu(): number {
      if (this.cgroup)
         return (
            Number(
               /usage_usec (\d+)/.exec(
                  readFileSync(`${this.cgroup}/cpu.stat`, "utf8"),
               )![1],
            ) / 1e6
         );
      if (process.platform === "linux") {
         const stat = readFileSync(`/proc/${this.pid}/stat`, "utf8");
         const f = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
         return (Number(f[11]) + Number(f[12])) / 100;
      }
      return spawnSync(["ps", "-o", "time=", "-p", String(this.pid)])
         .stdout.toString()
         .trim()
         .split(":")
         .reduce((t, p) => t * 60 + Number(p), 0);
   }

   /** What it holds now, page cache left out, in MiB. */
   memoryNow(): number {
      const read = (f: string, k: string): number =>
         Number(
            new RegExp(`^${k}:?\\s+(\\d+)`, "m").exec(
               readFileSync(f, "utf8"),
            )?.[1],
         );
      if (this.cgroup) {
         const f = `${this.cgroup}/memory.stat`;
         return round(
            (read(f, "anon") +
               read(f, "kernel") +
               read(f, "shmem") -
               read(f, "slab_reclaimable")) /
               2 ** 20,
            0,
         );
      }
      if (process.platform === "linux")
         return round(read(`/proc/${this.pid}/status`, "RssAnon") / 1024, 0);
      const rss = spawnSync(["ps", "-o", "rss=", "-p", String(this.pid)]);
      return round(Number(rss.stdout.toString()) / 1024, 0);
   }

   killed(): boolean {
      return this.name
         ? docker("inspect", "-f", "{{.State.OOMKilled}}", this.name) === "true"
         : false;
   }

   kill(): void {
      this.sampler?.kill();
      if (this.name)
         spawnSync(["docker", "rm", "-f", "-v", this.name], {
            stdout: "ignore",
            stderr: "ignore",
         });
      this.proc?.kill(9);
      running.delete(this);
   }

   async stop(): Promise<void> {
      this.sampler?.kill();
      if (this.name)
         spawnSync(["docker", "stop", "-t", "30", this.name], {
            stdout: "ignore",
            stderr: "ignore",
         });
      else if (this.proc) {
         this.proc.kill("SIGTERM");
         await Promise.race([this.proc.exited, sleep(30_000)]);
      }
      this.kill();
   }

   // ── Requests ──

   async send(
      rest: string,
      method = "GET",
      body?: unknown,
   ): Promise<{ status: number; ms: number; text: string }> {
      const t0 = performance.now();
      const res = await fetch(`${this.url}/api/v0${rest}`, {
         method,
         ...(body === undefined
            ? {}
            : {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }),
         timeout: false, // Bun's own five minutes would end a long load's wait.
      } as RequestInit);
      const text = await res.text();
      return { status: res.status, ms: performance.now() - t0, text };
   }
   async must<T>(rest: string, method = "GET", body?: unknown): Promise<T> {
      const r = await this.send(rest, method, body);
      if (r.status > 299)
         throw new Error(
            `${method} ${rest}: ${r.status} ${r.text.slice(0, 400)}`,
         );
      return (r.text ? JSON.parse(r.text) : undefined) as T;
   }
   /** What a counter stands at, over all its labels; undefined when this release has none of that name. */
   async counter(name: string): Promise<number | undefined> {
      const text = await (await fetch(`${this.url}/metrics`)).text();
      const lines = text
         .split("\n")
         .filter((l) => l.startsWith(`${name}{`) || l.startsWith(`${name} `));
      if (!lines.length) return undefined;
      return lines.reduce(
         (n, l) =>
            n +
            Number(
               l
                  .slice(l.lastIndexOf("}") + 1 || name.length)
                  .trim()
                  .split(" ")[0],
            ),
         0,
      );
   }
   // Every release these scripts start has both metrics, and exports each from its first load on: none yet is zero.
   /** Package loads, since the start. */
   loads = async (): Promise<number> =>
      (await this.counter("malloy_package_load_duration_count")) ?? 0;
   /** Package loads that compiled, since the start. */
   compiles = async (): Promise<number> =>
      (await this.counter("malloy_package_load_compile_duration_count")) ?? 0;
   /**
    * True when none of `versions` is in memory, false when all are, and undefined when the server
    * calls every version loaded: from 0.31.0 on, that says only that it will answer. There a version
    * is cold because this process has not been asked for it.
    */
   async cold(versions: Version[]): Promise<boolean | undefined> {
      const loaded = await this.loaded();
      const n = versions.filter((v) => loaded.has(`${v.pkg}@${v.id}`)).length;
      if (n === 0) return true;
      if (n < versions.length)
         throw new Error(
            `${n} of ${versions.length} versions are loaded before they are asked for`,
         );
      const [major = 0, minor = 0] = this.o.kind.version
         .split(":")
         .at(-1)!
         .split(".")
         .map(Number);
      if (major === 0 && minor < 31)
         throw new Error(
            "the versions were in memory before they were asked for",
         );
      return undefined;
   }
   /** Versions the server calls loaded, as "pkg@1.0.3": in memory, on 0.30.0. */
   async loaded(): Promise<Set<string>> {
      const s = await this.must<{
         environments?: {
            name: string;
            packages?: { name: string; versionId?: string; loaded?: boolean }[];
         }[];
      }>("/status");
      return new Set(
         (s.environments ?? [])
            .filter((e) => e.name === ENV)
            .flatMap((e) =>
               (e.packages ?? [])
                  .filter((p) => p.loaded)
                  .map((p) => `${p.name}@${p.versionId}`),
            ),
      );
   }
}

// ── Versions ──────────────────────────────────────────────────────────────

export type Share = "none" | "half" | "most";
export interface Version {
   pkg: string;
   id: string;
   size: string;
   /** In its data and in its model, so that an answer names the version that gave it. */
   tag: number;
   /** Its stored tables are bound. */
   bound: boolean;
   /** The stored tables it is bound to; "either" while a bind moves it. */
   set: "a" | "b" | "either";
}
export interface SetOptions {
   /** Sizes of the packages, in turn: small,medium,large. */
   sizes: string[];
   packages: number;
   versions: number;
   share: Share;
   /** Every how many-th version has stored tables; 0 for none. */
   boundEvery: number;
   prefix: string;
   firstTag: number;
   /** The latest version of each package is tiny, so that a start loads next to nothing. */
   tinyLatest?: boolean;
   /** The files of a version with stored tables, but nothing bound: what a bind adds is the difference. */
   leaveUnbound?: boolean;
}

const KEYS = ["status", "channel", "quantity", "store_id"];
/** Set b's tables hold counts of their own, so that an answer tells the sets apart. */
const tablesSql = (note: string): string =>
   [
      "ATTACH IF NOT EXISTS ':memory:' AS m0_db",
      "CREATE TABLE IF NOT EXISTS m0_db.main.fact AS SELECT ['new','paid','shipped','returned'][1 + i % 4] AS status, ['web','store','phone'][1 + i % 3] AS channel, (1 + i % 9)::INTEGER AS quantity, (i % 20)::INTEGER AS store_id FROM range(1000) t(i)",
      ...["a", "b"].flatMap((set, plus) =>
         KEYS.map(
            (k) =>
               `CREATE TABLE IF NOT EXISTS m0_db.main.${set}_by_${k} AS SELECT ${k}, count(*) + ${plus} AS order_count, sum(quantity) AS units FROM m0_db.main.fact GROUP BY ALL`,
         ),
      ),
   ].join(";\n") + `; -- ${note}`;
export const connection = (note = "as published") => ({
   name: "m0_wh",
   type: "duckdb",
   duckdbConnection: { setupSQL: tablesSql(note) },
});

/** The generated package, with a source whose answers are known and, for a bound one, four stored ones. */
async function base(
   work: string,
   size: string,
   bound: boolean,
): Promise<string> {
   const dir = path.join(work, "base", `${size}${bound ? "-bound" : ""}`);
   if (existsSync(path.join(dir, ".made"))) return dir;
   rmSync(dir, { recursive: true, force: true });
   await generatePackage({ dir, preset: size, rows: ROWS });
   const names = ["fact"];
   let imports = 'import { fact } from "check.malloy"\n';
   if (bound) {
      const stored = KEYS.map((k) => `rollup_by_${k}`);
      writeFileSync(
         path.join(dir, "mat.malloy"),
         KEYS.map(
            (k) =>
               `#(materialize) name="m0_by_${k}"\nsource: rollup_by_${k} is m0_wh.table('m0_db.main.fact') -> {\n  group_by: ${k}\n  aggregate:\n    order_count is count()\n    units is quantity.sum()\n}\n`,
         ).join("\n"),
      );
      imports += `import { ${stored.join(", ")} } from "mat.malloy"\n`;
      names.push(...stored);
   }
   const index = path.join(dir, "index.malloy");
   writeFileSync(
      index,
      readFileSync(index, "utf8").replace(
         /^export \{ /m,
         () => `${imports}\nexport { ${names.join(", ")}, `,
      ),
   );
   writeFileSync(path.join(dir, ".made"), "");
   return dir;
}

export class Versions {
   readonly all: Version[] = [];
   constructor(
      readonly work: string,
      readonly o: SetOptions,
   ) {
      let tag = o.firstTag;
      for (let k = 1; k <= o.versions; k++) {
         for (let p = 0; p < o.packages; p++)
            this.all.push(this.version(p, k, tag++));
      }
   }
   version(p: number, k: number, tag: number): Version {
      const o = this.o;
      const tiny = o.tinyLatest === true && k === o.versions;
      return {
         pkg: `${o.prefix}${p + 1}`,
         id: `1.0.${k}`,
         size: tiny ? "tiny" : o.sizes[p % o.sizes.length]!,
         tag,
         bound: !tiny && o.boundEvery > 0 && tag % o.boundEvery === 0,
         set: "a",
      };
   }
   /** Known to a start with no store: the first of each package. */
   get first(): Version[] {
      return this.all.slice(0, this.o.packages);
   }
   get latest(): Version[] {
      return this.all.slice(-this.o.packages);
   }
   /** What 0.30.0 does not load before it is ready. */
   get older(): Version[] {
      return this.all.slice(0, -this.o.packages);
   }
   dir(v: Version): string {
      return path.join(this.work, "src", v.pkg, v.id);
   }
   async write(v: Version): Promise<string> {
      const dir = this.dir(v);
      if (existsSync(path.join(dir, "publisher.json"))) return dir;
      rmSync(dir, { recursive: true, force: true });
      cpSync(await base(this.work, v.size, v.bound), dir, { recursive: true });
      rmSync(path.join(dir, ".made"), { force: true });
      await writeData(dir, { parquet: ROWS }, { folder: FOLDER, data: v.tag });
      writeFileSync(
         path.join(dir, "check.malloy"),
         dimSource(FOLDER) +
            factSource("fact", "fact.parquet", {
               folder: FOLDER,
               model: v.tag,
            }),
      );
      // A comment is enough to give a file another hash, and every file that imports it another key.
      const files = readdirSync(dir)
         .filter(
            (f) =>
               f.endsWith(".malloy") &&
               f !== "check.malloy" &&
               f !== "index.malloy",
         )
         .sort();
      const changed =
         this.o.share === "none"
            ? files
            : this.o.share === "half"
              ? files
                   .filter((f) => /^model_\d+/.test(f))
                   .filter((_, i) => i % 2 === 0)
              : [];
      for (const f of changed)
         writeFileSync(
            path.join(dir, f),
            readFileSync(path.join(dir, f), "utf8") + `\n// version ${v.tag}\n`,
         );
      writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            name: v.pkg,
            version: v.id,
            description: "storage load test",
         }),
      );
      return dir;
   }
}

export const urlOf = (v: Version): string =>
   `/environments/${ENV}/packages/${v.pkg}/versions/${v.id}`;

export async function writeConfig(
   file: string,
   sets: Versions[],
): Promise<void> {
   const packages: { name: string; location: string }[] = [];
   for (const s of sets)
      for (const v of s.first)
         packages.push({ name: v.pkg, location: await s.write(v) });
   writeFileSync(
      file,
      JSON.stringify({
         frozenConfig: false,
         environments: [{ name: ENV, packages, connections: [connection()] }],
      }),
   );
}

/** Bind `v` to the stored tables of one set, as a host does. */
export async function bind(
   server: Server,
   work: string,
   v: Version,
   set: "a" | "b",
): Promise<number> {
   const file = path.join(work, "manifests", `${v.pkg}-${v.id}-${set}.json`);
   if (!existsSync(file)) {
      mkdirSync(path.dirname(file), { recursive: true });
      const plan = await server.must<Parameters<typeof m0Manifest>[0]>(
         `/environments/${ENV}/packages/${v.pkg}/build-plan?versionId=${v.id}`,
      );
      const types: Record<string, string> = {
         quantity: "INTEGER",
         store_id: "INTEGER",
      };
      const tables: RollupTable[] = KEYS.map((k) => ({
         source: `rollup_by_${k}`,
         table: `m0_db.main.${set}_by_${k}`,
         columns: [
            { name: k, type: types[k] ?? "VARCHAR" },
            { name: "order_count", type: "BIGINT" },
            { name: "units", type: "HUGEINT" },
         ],
      }));
      const manifest = m0Manifest(plan, tables) as { entries: object };
      if (Object.keys(manifest.entries).length !== KEYS.length)
         throw new Error(
            `${v.pkg} ${v.id}: the plan names ${Object.keys(manifest.entries).length} of ${KEYS.length} stored sources`,
         );
      writeFileSync(file, JSON.stringify(manifest));
   }
   const t0 = performance.now();
   const r = JSON.stringify(
      await server.must<object>(`${urlOf(v)}/manifest`, "PUT", {
         manifestLocation: file,
      }),
   );
   const ms = performance.now() - t0;
   // A version that is not in memory reports no status: its first answer tells.
   if (
      !r.includes('"manifestBindingStatus":"bound"') &&
      (r.includes('"manifestBindingStatus"') ||
         (await askStored(server, v)).wrong)
   )
      throw new Error(`${v.pkg} ${v.id} is not bound: ${r.slice(0, 1500)}`);
   return ms;
}

/** Run `work` over `items`, `n` at a time. */
export async function each<T>(
   items: T[],
   n: number,
   work: (item: T) => Promise<unknown>,
): Promise<void> {
   const left = [...items];
   await Promise.all(
      Array.from({ length: n }, async () => {
         for (let i = left.shift(); i; i = left.shift()) await work(i);
      }),
   );
}

export const publish = (
   server: Server,
   set: Versions,
   v: Version,
): Promise<unknown> =>
   server.must(`/environments/${ENV}/packages`, "POST", {
      name: v.pkg,
      location: set.dir(v),
   });

/**
 * A server root that holds every version, published by this release and bound where a version
 * has stored tables. Made once for each release and shape, then copied for each run.
 */
export async function prepared(o: {
   kind: Kind;
   home: string;
   name: string;
   sets: SetOptions[];
   port: number;
   cpus: string;
   workers: number;
}): Promise<{ dir: string; sets: Versions[] }> {
   const dir = path.join(o.home, "prepared", `${labelOf(o.kind)}-${o.name}`);
   const sets = o.sets.map((s) => new Versions(dir, s));
   const shape = JSON.stringify(o.sets);
   const marker = path.join(dir, "ready.json");
   if (existsSync(marker)) {
      if (readFileSync(marker, "utf8") !== shape)
         throw new Error(`${dir} holds another shape: remove it`);
      return { dir, sets };
   }
   rmSync(dir, { recursive: true, force: true });
   mkdirSync(dir, { recursive: true });
   const began = Date.now();
   await writeConfig(path.join(dir, "config.json"), sets);
   for (const s of sets) for (const v of s.all) await s.write(v);
   const server = await Server.start({
      kind: o.kind,
      root: path.join(dir, "run"),
      config: path.join(dir, "config.json"),
      work: dir,
      log: path.join(dir, "prepare.log"),
      cpus: o.cpus,
      workers: o.workers,
      port: o.port,
      init: true,
   });
   try {
      for (const s of sets) {
         const known = new Set(s.first);
         await each(
            s.all.filter((v) => !known.has(v)),
            o.workers,
            (v) => publish(server, s, v),
         );
         await each(
            s.all.filter((v) => v.bound && !s.o.leaveUnbound),
            o.workers,
            (v) => bind(server, dir, v, "a"),
         );
      }
   } finally {
      await server.stop();
   }
   renameSync(path.join(dir, "run"), path.join(dir, "kept"));
   writeFileSync(marker, shape);
   console.log(
      `PREPARED ${o.name}: ${sets.reduce((n, s) => n + s.all.length, 0)} versions in ${Math.round((Date.now() - began) / 1000)} s`,
   );
   return { dir, sets };
}

/** The prepared root as it was made, at the path it was made at. */
export function restore(dir: string): string {
   const root = path.join(dir, "run");
   rmSync(root, { recursive: true, force: true });
   cpSync(path.join(dir, "kept"), root, { recursive: true });
   return root;
}

/** The first `n` of the cores in "4-7" or "4,5". */
export function cores(list: string, n: number): string {
   const all = list.split(",").flatMap((r) => {
      const [a, b] = r.split("-").map(Number);
      return Array.from({ length: (b ?? a!) - a! + 1 }, (_, i) => a! + i);
   });
   if (list && all.length < n)
      throw new Error(`--cpus names ${all.length} cores, and ${n} are needed`);
   return list ? all.slice(0, n).join(",") : "";
}

/** 50% small, 40% medium, 10% large, spread over the packages. */
export const sizesOf = (size: string): string[] =>
   size === "mix"
      ? "small,medium,small,medium,small,medium,small,medium,small,large".split(
           ",",
        )
      : size.split(",");

/** What every script takes. */
export const common = () => ({
   kind: kindOf(arg("server", "image:0.30.0")),
   home: path.resolve(arg("home")),
   out: path.resolve(arg("out")),
   cpus: arg("cpus", ""),
   port: num("port", 4700),
   memoryMib: num("memory-mib", 0) || undefined,
   bun: arg("bun", "") || undefined,
});

/** Wait for the server to come to rest. */
export async function settle(seconds: number): Promise<void> {
   await sleep(seconds * 1000);
}

// ── Queries whose answers are known ───────────────────────────────────────

export interface Reply {
   ms: number;
   status: number;
   /** What is wrong with it, if anything; a refusal (503) is counted apart. */
   wrong?: string;
   servedFrom?: string | null;
}
async function query(
   server: Server,
   v: Version,
   malloy: string,
): Promise<Reply & { rows: Row[] }> {
   const r = await server.send(
      `/environments/${ENV}/packages/${v.pkg}/models/index.malloy/query`,
      "POST",
      { query: malloy, versionId: v.id, compactJson: true },
   );
   if (r.status !== 200)
      return {
         ms: r.ms,
         status: r.status,
         rows: [],
         wrong:
            r.status === 503
               ? undefined
               : `${r.status} ${r.text.slice(0, 200)}`,
      };
   const body = JSON.parse(r.text) as {
      result: string;
      servedFrom?: string | null;
   };
   return {
      ms: r.ms,
      status: 200,
      rows: JSON.parse(body.result) as Row[],
      servedFrom: body.servedFrom,
   };
}
/** The version's own total: it names the model and the files that gave it. */
export async function askTag(server: Server, v: Version): Promise<Reply> {
   const { rows, ...r } = await query(
      server,
      v,
      "run: fact -> { aggregate: tagged }",
   );
   if (r.status !== 200) return r;
   const from = readTag(rows, ROWS);
   return from?.model === v.tag && from.data === v.tag
      ? r
      : { ...r, wrong: `${v.pkg} ${v.id} answered ${JSON.stringify(rows)}` };
}
/** A stored source: 1,000 orders live or from set a's tables, 4 more from set b's. */
export async function askStored(server: Server, v: Version): Promise<Reply> {
   const { rows, ...r } = await query(
      server,
      v,
      "run: rollup_by_status -> { aggregate: orders is order_count.sum() }",
   );
   if (r.status !== 200) return r;
   const orders = Number(rows[0]?.orders);
   const right =
      v.set === "either"
         ? orders === 1000 || orders === 1004
         : orders === (v.set === "a" ? 1000 : 1004);
   return right && r.servedFrom === "database"
      ? r
      : {
           ...r,
           wrong: `${v.pkg} ${v.id} stored: ${JSON.stringify(rows)} from ${r.servedFrom}, not set ${v.set} from the database`,
        };
}
export async function ask(
   server: Server,
   v: Version,
   a: Answer,
): Promise<Reply> {
   const { rows, ...r } = await query(server, v, a.malloy);
   return r.status === 200 ? { ...r, wrong: difference(rows, a.rows) } : r;
}

export interface Seen {
   /** Unix ms at which it was due, and at which its answer came. */
   due: number;
   end: number;
   /** From when it was due, so that a wait for a busy client counts. */
   ms: number;
   status: number;
   wrong?: string;
}

/** One list of queries over `versions`, asked at a set rate whatever the server does. */
export class Traffic {
   readonly seen: Seen[] = [];
   /** The most this process was late to ask: its own delay, not the server's. */
   lateMs = 0;
   private on = true;
   private readonly open = new Set<Promise<void>>();
   private readonly done: Promise<void>;
   constructor(
      server: () => Server,
      versions: () => Version[],
      readonly rate: number,
   ) {
      const known = new Map<number, Answer[]>();
      this.done = (async () => {
         const began = performance.now();
         const wall = Date.now();
         for (let n = 0; this.on && rate > 0; n++) {
            const due = (n * 1000) / rate;
            await sleep(due - (performance.now() - began));
            if (!this.on) break;
            this.lateMs = Math.max(
               this.lateMs,
               performance.now() - began - due,
            );
            const all = versions();
            const v = all[(n * 7919) % all.length]!;
            const list = known.get(v.tag) ?? questions("fact", ROWS, v.tag);
            known.set(v.tag, list);
            const i =
               Math.floor(n / all.length) % (list.length + (v.bound ? 2 : 1));
            const at = server();
            const one = (
               i < list.length
                  ? ask(at, v, list[i]!)
                  : i === list.length
                    ? askTag(at, v)
                    : askStored(at, v)
            )
               .catch(
                  (err: unknown) =>
                     ({ status: 0, wrong: String(err) }) as Reply,
               )
               .then((r) => {
                  const end = performance.now() - began;
                  this.seen.push({
                     due: wall + due,
                     end: wall + end,
                     ms: end - due,
                     status: r.status,
                     wrong: r.wrong,
                  });
               });
            this.open.add(one);
            void one.finally(() => this.open.delete(one));
         }
      })();
   }
   async stop(): Promise<void> {
      this.on = false;
      await this.done;
      await Promise.race([Promise.all(this.open), sleep(120_000)]);
   }
}

// ── Reading the results ───────────────────────────────────────────────────

export const round = (x: number, digits = 3): number =>
   Math.round(x * 10 ** digits) / 10 ** digits;
export function quantile(values: number[], q: number): number | undefined {
   if (!values.length) return undefined;
   const s = [...values].sort((a, b) => a - b);
   return round(
      s[
         Math.min(
            s.length - 1,
            Math.ceil(q * s.length) - 1 < 0 ? 0 : Math.ceil(q * s.length) - 1,
         )
      ]!,
      1,
   );
}
export const spread = (v: number[]) => ({
   n: v.length,
   median: quantile(v, 0.5),
   p95: quantile(v, 0.95),
   worst: quantile(v, 1),
});

/** What queries took that were being asked in [from, to]. */
export function traffic(seen: Seen[], from: number, to: number) {
   const s = seen.filter((q) => q.end >= from && q.due <= to);
   return {
      ...spread(s.filter((q) => q.status === 200).map((q) => q.ms)),
      refused: s.filter((q) => q.status === 503).length,
      unanswered: s.filter((q) => q.status === 0).length,
      wrong: s
         .filter((q) => q.wrong && q.status !== 0)
         .slice(0, 3)
         .map((q) => q.wrong),
      wrongCount: s.filter((q) => q.wrong && q.status !== 0).length,
   };
}

export interface Sample {
   t: number;
   s: number;
   cpu: number;
   by: Record<string, number>;
   rss: number;
   anon?: number;
   held?: number;
   stall: number;
   m?: Record<string, number>;
}
export const samples = (file: string): Sample[] =>
   readFileSync(file, "utf8")
      .split("\n")
      .filter((l) => l.endsWith("}"))
      .map((l) => JSON.parse(l) as Sample);

/** A thread's kind, from its name on Linux. The rest keep their names, so that a new one shows. */
export function groupOf(name: string): string {
   const n = name.split("#")[0]!;
   if (n === "main") return "main";
   if (/^(malloy-pack|Worker|worker)/.test(n)) return "load worker";
   if (/JIT|DFG|FTL|B3|Compiler/i.test(n)) return "jit";
   if (/Heap|GC|Mark|Collector|Sweep|Scaveng/i.test(n)) return "gc";
   return n;
}

/** CPU, memory and stalls of the seconds in [from, to]. */
export function window(all: Sample[], from: number, to: number) {
   const w = all.filter(
      (x) => x.t - x.s * 1000 >= from - 500 && x.t <= to + 500,
   );
   if (!w.length) return undefined;
   const seconds = w.reduce((n, x) => n + x.s, 0);
   const cpu = w.reduce((n, x) => n + x.cpu, 0);
   let peak = 0;
   let peakAt = 0;
   for (let i = 0; i < w.length; i++) {
      let s = 0;
      let c = 0;
      for (let j = i; j < w.length && s < 9.5; j++) {
         s += w[j]!.s;
         c += w[j]!.cpu;
      }
      if (s >= 9.5 && c / s > peak) [peak, peakAt] = [c / s, w[i]!.t];
   }
   const by: Record<string, number> = {};
   let inThreads = 0;
   for (const x of w)
      for (const [name, c] of Object.entries(x.by)) {
         by[groupOf(name)] = (by[groupOf(name)] ?? 0) + c;
         inThreads += c;
      }
   const m = w.flatMap((x) => (x.m ? [x.m] : []));
   const rise = (k: string): number | undefined =>
      m.length > 1 ? (m.at(-1)![k] ?? 0) - (m[0]![k] ?? 0) : undefined;
   return {
      seconds: round(seconds, 1),
      cpuS: round(cpu, 2),
      averageCores: round(cpu / seconds),
      /** The number a server is provisioned by: the busiest ten seconds. */
      peakCores10s: peak ? round(peak) : undefined,
      peakAt: peak ? new Date(peakAt).toISOString() : undefined,
      cpuByThread: Object.fromEntries(
         Object.entries(by)
            .sort((a, b) => b[1] - a[1])
            .map(([k, c]) => [k, round(c, 2)]),
      ),
      /** Threads that ended inside a second, and the kernel's work for the container. */
      cpuInNoThread: round(cpu - inThreads, 2),
      peakMib: round(Math.max(...w.map((x) => x.held ?? x.anon ?? x.rss)), 0),
      longestStallMs: round(Math.max(...w.map((x) => x.stall)), 0),
      loads: rise("loads"),
      refusing: m.some((x) => (x.refusing ?? 0) > 0),
   };
}

/** What the machine was doing: a figure taken beside another job says so. */
export function machine(): Record<string, unknown> {
   const sh = (c: string): string =>
      spawnSync(["bash", "-c", c]).stdout.toString().trim();
   return {
      at: new Date().toISOString(),
      bun: Bun.version,
      load: sh("uptime | sed 's/.*averages*: //'"),
      cpu: sh(
         "grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2 || true",
      ),
   };
}
