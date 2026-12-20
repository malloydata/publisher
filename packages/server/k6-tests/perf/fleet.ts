// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Fleet runner: the multitenant (`tenants`), environment-growth (`scale`) and
// catalog-churn (`churn`) scenarios. Each boots its own Publisher — this
// checkout's build, or a released version for a comparison — over a fleet
// generated from a few templates, drives it with k6, samples memory,
// event-loop delay and pool use throughout, and writes a results directory
// with a report.md.
//
//   bun perf/fleet.ts <tenants|scale|churn|all> [options]
//
// It builds nothing: run `bun run build` at the repo root first. See
// docs/performance.md#fleet-scenarios and perf/CLAIMS.md for what each
// scenario is meant to falsify.

import { spawn, spawnSync } from "bun";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import os from "os";
import path from "path";
import {
   buildTemplates,
   fleetConfig,
   scaleFleet,
   SIZES,
   tenantFleet,
   type Fleet,
   type Size,
   type TemplateSet,
} from "./lib/fleet.ts";
import { counterDeltas, Sampler, type Stat } from "./lib/sampler.ts";
import {
   checkPorts,
   parseServerKind,
   SERVER_ENTRY,
   serverLabel,
   startServer,
   serverRssBytes,
   type Server,
   type ServerKind,
} from "./lib/server.ts";
import { writeFleetReport } from "./fleet-report.ts";

const K6_DIR = path.resolve(import.meta.dir, "..");
const REPO_ROOT = path.resolve(K6_DIR, "..", "..", "..");
const TREND_STATS = "avg,min,med,max,p(90),p(95),p(99)";

export const FLEET_SCENARIOS = ["tenants", "scale", "churn"] as const;
export type FleetScenario = (typeof FLEET_SCENARIOS)[number];

// ── Sizes ─────────────────────────────────────────────────────────────────

interface SizePreset {
   envs: number;
   packagesPerEnv: number;
   rows: Record<Size, number>;
   durationS: number;
   rate: number;
   vus: number;
   steps: number[];
   versions: number;
   churnVus: number;
}

/**
 * `smoke` proves each scenario runs (seconds); `default` is the regular run;
 * `large` is the exhaustive one. None of them is a baseline by itself: a
 * baseline is a run on a fixed, idle machine (docs/performance.md).
 */
export const SIZE_PRESETS: Record<string, SizePreset> = {
   smoke: {
      envs: 3,
      packagesPerEnv: 4,
      rows: { tiny: 2_000, small: 20_000, medium: 50_000 },
      durationS: 10,
      rate: 5,
      vus: 2,
      steps: [5, 20],
      versions: 2,
      churnVus: 1,
   },
   default: {
      envs: 10,
      packagesPerEnv: 20,
      rows: { tiny: 5_000, small: 100_000, medium: 500_000 },
      durationS: 60,
      rate: 20,
      vus: 4,
      steps: [10, 100, 1000],
      versions: 2,
      churnVus: 2,
   },
   large: {
      envs: 50,
      packagesPerEnv: 40,
      rows: { tiny: 5_000, small: 200_000, medium: 1_000_000 },
      durationS: 300,
      rate: 50,
      vus: 8,
      steps: [10, 100, 1000, 3000],
      versions: 3,
      churnVus: 4,
   },
};

// ── CLI ───────────────────────────────────────────────────────────────────

export interface FleetOptions {
   scenarios: FleetScenario[];
   size: string;
   preset: SizePreset;
   server: ServerKind;
   dataDir: string;
   seed: number;
   skew: number;
   hotShare: number;
   sizeMix: Record<Size, number>;
   tenantMix?: string;
   port: number;
   mcpPort: number;
   out: string;
   keepTemp: boolean;
   serverEnv: Record<string, string>;
   maxErrorRate: string;
}

const USAGE = `usage: bun perf/fleet.ts <tenants|scale|churn|all> [options]

  --size smoke|default|large    fleet size, durations and rates (default default)
  --server local|<version>      this checkout's build, or a released version (default local)
  --release-runtime bun|npx     a release: installed once and run under Bun like the local build,
                                or through npx under Node as npx users run it (default bun)
  --data-dir DIR                where the templates are generated, reused when they match (default results/fleet-data)
  --envs N / --packages-per-env N   tenants/churn fleet shape (size's default)
  --size-mix tiny,small,medium  package size weights (default 70,25,5)
  --skew S                      Zipf exponent of tenant traffic (default 1.1)
  --hot-share F                 share of traffic the hot set carries (default 0.8)
  --tenant-mix a,b,…            tenants request mix, 10 weights (see tenants.ts)
  --steps 10,100,1000           scale: packages per step
  --versions V                  versions per package (scale) and template versions (churn)
  --duration S                  seconds per measured run; churn uses S per window
  --rate R                      tenants/churn arrival rate, req/s
  --vus N                       scale probe VUs
  --churn-vus N                 churn: VUs per churner
  --seed S                      fleet and data seed (default 42)
  --max-error-rate R            sanity threshold on http_req_failed (default 0.05)
  --port P / --mcp-port P       server ports (default 4200 / 4240)
  --server-env KEY=VALUE        extra server env, repeatable; registry names (PUBLISHER_…)
  --out DIR                     results directory (default results/fleet-<server>-<timestamp>)
  --keep-temp                   keep the temp server roots
`;

export function parseFleetArgs(argv: string[]): FleetOptions {
   const positional: string[] = [];
   const flags = new Map<string, string[]>();
   for (let i = 0; i < argv.length; i++) {
      const a = argv[i]!;
      if (a === "--help" || a === "-h") {
         console.log(USAGE);
         process.exit(0);
      }
      if (a === "--keep-temp") flags.set("keep-temp", ["true"]);
      else if (a.startsWith("--")) {
         const value = argv[++i];
         if (value === undefined) throw new Error(`${a} needs a value`);
         flags.set(a.slice(2), [...(flags.get(a.slice(2)) ?? []), value]);
      } else positional.push(a);
   }
   const known = new Set(
      USAGE.match(/--[a-z-]+/g)!
         .map((f) => f.slice(2))
         .concat(["help"]),
   );
   for (const k of flags.keys()) {
      if (!known.has(k)) throw new Error(`unknown option --${k}\n\n${USAGE}`);
   }
   const one = (k: string): string | undefined => flags.get(k)?.at(-1);
   const num = (k: string, fallback: number, min: number): number => {
      const raw = one(k);
      const n = raw === undefined ? fallback : Number(raw);
      if (!Number.isFinite(n) || n < min) {
         throw new Error(`--${k} must be a number >= ${min}, got ${raw}`);
      }
      return n;
   };
   const ints = (k: string, fallback: number[]): number[] => {
      const raw = one(k);
      if (raw === undefined) return fallback;
      return raw.split(",").map((s) => {
         const n = Number(s);
         if (!Number.isInteger(n) || n < 1) {
            throw new Error(`--${k}: "${s}" is not a positive integer`);
         }
         return n;
      });
   };

   const which = positional[0];
   if (!which) throw new Error(USAGE);
   const scenarios: FleetScenario[] =
      which === "all"
         ? [...FLEET_SCENARIOS]
         : which.split(",").map((s) => {
              if (!(FLEET_SCENARIOS as readonly string[]).includes(s)) {
                 throw new Error(`unknown scenario "${s}"\n\n${USAGE}`);
              }
              return s as FleetScenario;
           });
   const size = one("size") ?? "default";
   const base = SIZE_PRESETS[size];
   if (!base) throw new Error(`unknown --size ${size}`);
   const preset: SizePreset = {
      ...base,
      envs: num("envs", base.envs, 1),
      packagesPerEnv: num("packages-per-env", base.packagesPerEnv, 1),
      durationS: num("duration", base.durationS, 1),
      rate: num("rate", base.rate, 1),
      vus: num("vus", base.vus, 1),
      steps: ints("steps", base.steps).sort((a, b) => a - b),
      versions: num("versions", base.versions, 1),
      churnVus: num("churn-vus", base.churnVus, 1),
   };
   const mix = (one("size-mix") ?? "70,25,5").split(",").map(Number);
   if (mix.length !== 3 || mix.some((w) => !(w >= 0))) {
      throw new Error("--size-mix needs three non-negative weights");
   }
   const serverEnv: Record<string, string> = {};
   for (const kv of flags.get("server-env") ?? []) {
      const eq = kv.indexOf("=");
      if (eq < 1) throw new Error(`--server-env expects KEY=VALUE, got ${kv}`);
      serverEnv[kv.slice(0, eq)] = kv.slice(eq + 1);
   }
   const port = num("port", 4200, 1);
   const mcpPort = num("mcp-port", 4240, 1);
   checkPorts(port, mcpPort);
   const runtime = one("release-runtime") ?? "bun";
   if (runtime !== "bun" && runtime !== "npx") {
      throw new Error(`--release-runtime must be bun or npx, got ${runtime}`);
   }
   const server = parseServerKind(one("server") ?? "local", runtime);
   const stamp = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
   return {
      scenarios,
      size,
      preset,
      server,
      dataDir: path.resolve(
         one("data-dir") ?? path.join(K6_DIR, "results", "fleet-data"),
      ),
      seed: num("seed", 42, 0),
      skew: num("skew", 1.1, 0),
      hotShare: Math.min(1, num("hot-share", 0.8, 0)),
      sizeMix: { tiny: mix[0]!, small: mix[1]!, medium: mix[2]! },
      tenantMix: one("tenant-mix"),
      port,
      mcpPort,
      out: path.resolve(
         one("out") ??
            path.join(
               K6_DIR,
               "results",
               `fleet-${serverLabel(server)}-${stamp}`,
            ),
      ),
      keepTemp: flags.has("keep-temp"),
      serverEnv,
      maxErrorRate: one("max-error-rate") ?? "0.05",
   };
}

// ── Results ───────────────────────────────────────────────────────────────

export interface FirstTouch {
   pkgGetMs: number;
   queryMs: number;
   totalMs: number;
   status: number[];
}

export interface FleetEntry {
   scenario: FleetScenario;
   /** scale: packages in the environment at this step. */
   step?: number;
   label: string;
   packages: number;
   environments: number;
   /** Spawn to PUBLISHER_READY on a fresh root with --init (publishes the fleet). */
   bootMs: number;
   /** Tree RSS right after READY, before any request. */
   rssAfterBootBytes: number;
   loadErrorsAfterBoot: number;
   /** scale: publishing the extra versions of every package. */
   publishVersionsMs?: number;
   /** scale: spawn to READY on the same root without --init. */
   warmBootMs?: number;
   rssAfterWarmBootBytes?: number;
   /** scale: first requests to packages nothing has touched since the warm start. */
   firstTouch?: FirstTouch[];
   firstTouchMedianMs?: number;
   k6ExitCode: number;
   summary: string;
   k6Log: string;
   wallMs: number;
   samples: Record<string, Stat>;
   counters: Record<string, number>;
   loadErrorsAfter: number;
}

export interface FleetContext {
   startedAt: string;
   finishedAt?: string;
   command: string;
   server: string;
   publisherVersion: string;
   gitSha: string;
   gitDirty: boolean;
   machine: {
      cpu: string;
      cores: number;
      memGiB: number;
      os: string;
      loadAvgStart: number[];
      loadAvgEnd?: number[];
   };
   runtimes: Record<string, string>;
   size: string;
   preset: SizePreset;
   seed: number;
   /** Per scenario: the server environment its runs had. */
   serverEnv: Record<string, Record<string, string>>;
}

// ── Running ───────────────────────────────────────────────────────────────

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function cmdOut(cmd: string[], cwd = REPO_ROOT): string {
   try {
      const r = spawnSync(cmd, { cwd, stdout: "pipe", stderr: "pipe" });
      return r.exitCode === 0 ? r.stdout.toString().trim() : "";
   } catch {
      return "";
   }
}

/**
 * Server settings every fleet run uses, by their registry names (0.25.0 and
 * later read these; see CLAUDE.md on settings). Quiet logs, so log I/O is not
 * what is measured, and no .mcp.json written into the temp root.
 */
function baseServerEnv(scenario: FleetScenario): Record<string, string> {
   const env: Record<string, string> = {
      PUBLISHER_LOGGING_LEVEL: "warn",
      PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED: "false",
      PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
   };
   if (scenario === "churn") {
      // The scheduler sweeps and the memory governor sample on short timers,
      // so both run against the churn rather than once in a minute.
      env.PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED = "true";
      env.PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS = "1000";
      env.PUBLISHER_MEMORY_CHECK_INTERVAL_MS = "1000";
   }
   return env;
}

async function getJson<T>(url: string): Promise<T> {
   const res = await fetch(url);
   if (!res.ok) throw new Error(`GET ${url} -> ${res.status}`);
   return (await res.json()) as T;
}

async function loadErrors(server: Server): Promise<number> {
   const s = await getJson<{ loadErrors?: unknown[] }>(
      `${server.baseUrl}/api/v0/status`,
   );
   return s.loadErrors?.length ?? 0;
}

async function metricsText(server: Server): Promise<string> {
   try {
      return await (await fetch(`${server.baseUrl}/metrics`)).text();
   } catch {
      return "";
   }
}

class Runner {
   readonly entries: FleetEntry[] = [];
   private tmp: string;
   private live: Server | undefined;
   private k6Proc: { kill(signal?: number | NodeJS.Signals): void } | undefined;
   publisherVersion = "unknown";

   constructor(private readonly o: FleetOptions) {
      this.tmp = mkdtempSync(path.join(os.tmpdir(), "publisher-fleet-"));
   }

   /** Set by cleanup(): an interrupted run starts no further server. */
   private interrupted = false;

   async cleanup(): Promise<void> {
      this.interrupted = true;
      this.k6Proc?.kill("SIGTERM");
      if (this.live) {
         const s = this.live;
         this.live = undefined;
         await s.stop();
      }
      if (!this.o.keepTemp) rmSync(this.tmp, { recursive: true, force: true });
   }

   private async start(
      scenario: FleetScenario,
      root: string,
      configPath: string,
      init: boolean,
      logName: string,
   ): Promise<Server> {
      if (this.interrupted) throw new Error("interrupted");
      mkdirSync(root, { recursive: true });
      const server = await startServer({
         server: this.o.server,
         serverRoot: root,
         configPath,
         port: this.o.port,
         mcpPort: this.o.mcpPort,
         logFile: path.join(this.o.out, logName),
         init,
         env: { ...baseServerEnv(scenario), ...this.o.serverEnv },
         readyTimeoutMs: 1_800_000,
      });
      this.live = server;
      const s = await getJson<{ version?: string }>(
         `${server.baseUrl}/api/v0/status`,
      );
      this.publisherVersion = s.version ?? this.publisherVersion;
      return server;
   }

   private async stop(): Promise<void> {
      const s = this.live;
      this.live = undefined;
      await s?.stop();
   }

   private writeFleet(
      fleet: Fleet,
      set: TemplateSet,
      name: string,
   ): {
      configPath: string;
      fleetPath: string;
   } {
      const configPath = path.join(this.tmp, `${name}.config.json`);
      writeFileSync(configPath, fleetConfig(fleet));
      const fleetPath = path.join(this.tmp, `${name}.fleet.json`);
      const templates = Object.fromEntries(
         SIZES.map((s) => [
            s,
            set.templates[s].map((t) => ({
               version: t.version,
               dir: t.dir,
               source: t.sources[0]!,
               modelPath: "index.malloy",
            })),
         ]),
      );
      writeFileSync(fleetPath, JSON.stringify({ ...fleet, templates }));
      return { configPath, fleetPath };
   }

   /** One k6 run with the sampler around it. */
   private async k6(
      server: Server,
      script: string,
      base: string,
      env: Record<string, string>,
   ): Promise<
      Pick<
         FleetEntry,
         | "k6ExitCode"
         | "summary"
         | "k6Log"
         | "wallMs"
         | "samples"
         | "counters"
         | "loadErrorsAfter"
      >
   > {
      const summaryPath = path.join(this.o.out, `${base}.summary.json`);
      const logPath = path.join(this.o.out, `${base}.k6.log`);
      const args = [
         "k6",
         "run",
         "--quiet",
         "--no-color",
         "--summary-export",
         summaryPath,
         "--summary-trend-stats",
         TREND_STATS,
         path.join(import.meta.dir, script),
      ];
      const before = await metricsText(server);
      const sampler = new Sampler(server.baseUrl, server.proc.pid);
      sampler.start();
      const started = Date.now();
      const proc = spawn(args, {
         cwd: K6_DIR,
         env: {
            ...(process.env as Record<string, string>),
            K6_PUBLISHER_URL: server.baseUrl,
            PERF_MCP_URL: server.mcpUrl,
            PERF_MAX_ERROR_RATE: this.o.maxErrorRate,
            PERF_RUN_ID: Date.now().toString(36),
            K6_NO_USAGE_REPORT: "true",
            ...env,
         },
         stdout: "pipe",
         stderr: "pipe",
      });
      this.k6Proc = proc;
      const [stdout, stderr, exitCode] = await Promise.all([
         new Response(proc.stdout).text(),
         new Response(proc.stderr).text(),
         proc.exited,
      ]);
      this.k6Proc = undefined;
      const wallMs = Date.now() - started;
      const samples = await sampler.stop();
      const after = await metricsText(server);
      writeFileSync(logPath, `$ ${args.join(" ")}\n\n${stdout}\n${stderr}`);
      writeFileSync(
         path.join(this.o.out, `${base}.metrics-before.prom`),
         before,
      );
      writeFileSync(path.join(this.o.out, `${base}.metrics-after.prom`), after);
      const note =
         exitCode === 0
            ? "ok"
            : exitCode === 99
              ? "THRESHOLD CROSSED (error rate)"
              : `k6 exit ${exitCode}`;
      console.log(`[fleet]     ${note} in ${(wallMs / 1000).toFixed(1)}s`);
      return {
         k6ExitCode: exitCode,
         summary: path.basename(summaryPath),
         k6Log: path.basename(logPath),
         wallMs,
         samples,
         counters: counterDeltas(before, after),
         loadErrorsAfter: await loadErrors(server).catch(() => -1),
      };
   }

   async tenants(set: TemplateSet, churn = false): Promise<void> {
      const scenario: FleetScenario = churn ? "churn" : "tenants";
      const p = this.o.preset;
      const fleet = tenantFleet(set, {
         envs: p.envs,
         packagesPerEnv: p.packagesPerEnv,
         sizeMix: this.o.sizeMix,
         skew: this.o.skew,
         hotShare: this.o.hotShare,
         seed: this.o.seed,
      });
      const { configPath, fleetPath } = this.writeFleet(fleet, set, scenario);
      console.log(
         `[fleet] ${scenario}: ${fleet.envs.length} environments, ${fleet.packages.length} packages (${fleet.packages.filter((x) => x.hot).length} hot)`,
      );
      const server = await this.start(
         scenario,
         path.join(this.tmp, `${scenario}-root`),
         configPath,
         true,
         `${scenario}.server.log`,
      );
      const rssAfterBootBytes = serverRssBytes(server.proc.pid);
      const loadErrorsAfterBoot = await loadErrors(server);
      console.log(
         `[fleet]   READY in ${server.bootMs}ms, ${loadErrorsAfterBoot} load errors`,
      );
      const env: Record<string, string> = churn
         ? {
              PERF_FLEET_FILE: fleetPath,
              PERF_DURATION_S: String(p.durationS),
              PERF_RATE: String(p.rate),
              PERF_CHURN_VUS: String(p.churnVus),
           }
         : {
              PERF_FLEET_FILE: fleetPath,
              PERF_DURATION: `${p.durationS}s`,
              PERF_RATE: String(p.rate),
              ...(this.o.tenantMix
                 ? { PERF_TENANT_MIX: this.o.tenantMix }
                 : {}),
           };
      const run = await this.k6(
         server,
         churn ? "churn.ts" : "tenants.ts",
         scenario,
         env,
      );
      this.entries.push({
         scenario,
         label: churn ? `r${p.rate}-c${p.churnVus}` : `r${p.rate}`,
         packages: fleet.packages.length,
         environments: fleet.envs.length,
         bootMs: server.bootMs,
         rssAfterBootBytes,
         loadErrorsAfterBoot,
         ...run,
      });
      await this.stop();
   }

   async scale(set: TemplateSet): Promise<void> {
      const p = this.o.preset;
      for (const n of p.steps) {
         const fleet = scaleFleet(set, "scale", n);
         const { configPath, fleetPath } = this.writeFleet(
            fleet,
            set,
            `scale-${n}`,
         );
         const root = path.join(this.tmp, `scale-${n}-root`);
         console.log(`[fleet] scale: ${n} packages`);
         let server = await this.start(
            "scale",
            root,
            configPath,
            true,
            `scale-${n}.server.log`,
         );
         const rssAfterBootBytes = serverRssBytes(server.proc.pid);
         const loadErrorsAfterBoot = await loadErrors(server);
         console.log(
            `[fleet]   cold boot ${server.bootMs}ms, ${loadErrorsAfterBoot} load errors`,
         );
         const bootMs = server.bootMs;

         // Versions per package: publish each later template version of every
         // package, so the catalog holds n × versions version rows.
         let publishVersionsMs: number | undefined;
         if (set.versions > 1 && p.versions > 1) {
            const t0 = Date.now();
            let failed = 0;
            for (const t of set.templates.tiny.slice(1, p.versions)) {
               for (const pkg of fleet.packages) {
                  const res = await fetch(
                     `${server.baseUrl}/api/v0/environments/scale/packages`,
                     {
                        method: "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify({
                           name: pkg.name,
                           location: t.dir,
                        }),
                     },
                  );
                  if (!res.ok) failed++;
                  await res.arrayBuffer();
               }
            }
            publishVersionsMs = Date.now() - t0;
            console.log(
               `[fleet]   published ${p.versions - 1} more version(s) of each package in ${publishVersionsMs}ms${failed ? `, ${failed} failed` : ""}`,
            );
         }

         const run = await this.k6(server, "scale.ts", `scale-${n}`, {
            PERF_FLEET_FILE: fleetPath,
            PERF_VUS: String(p.vus),
            PERF_DURATION: `${p.durationS}s`,
         });
         await this.stop();

         // Warm start: the same root, no --init. Then touch a package nothing
         // has asked for since, the last one, so a lazy server loads only it.
         server = await this.start(
            "scale",
            root,
            configPath,
            false,
            `scale-${n}.warm.server.log`,
         );
         await sleep(250);
         const rssAfterWarmBootBytes = serverRssBytes(server.proc.pid);
         // Up to three packages nothing has touched since the warm start:
         // the last, the middle and the second. Each costs a GET (which loads
         // it on a lazy server) and a query; S5 judges the median total.
         // A throwaway touch of the first package first, so the process's
         // first-ever query cost (JIT, DuckDB start-up) lands on none of them.
         const warm = await fetch(
            `${server.baseUrl}/api/v0/environments/scale/packages/${fleet.packages[0]!.name}/models/index.malloy/query`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({
                  query: `run: ${fleet.packages[0]!.source} -> kpis`,
                  compactJson: true,
               }),
            },
         );
         await warm.arrayBuffer();
         const picks = [
            ...new Set([n - 1, Math.floor(n / 2), Math.min(1, n - 1)]),
         ].filter((i) => i > 0);
         const touches: FirstTouch[] = [];
         for (const i of picks) {
            const cold = fleet.packages[i]!;
            const pkgUrl = `${server.baseUrl}/api/v0/environments/scale/packages/${cold.name}`;
            const t1 = Date.now();
            const r1 = await fetch(pkgUrl);
            await r1.arrayBuffer();
            const t2 = Date.now();
            const r2 = await fetch(`${pkgUrl}/models/${cold.modelPath}/query`, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({
                  query: `run: ${cold.source} -> kpis`,
                  compactJson: true,
               }),
            });
            await r2.arrayBuffer();
            const t3 = Date.now();
            touches.push({
               pkgGetMs: t2 - t1,
               queryMs: t3 - t2,
               totalMs: t3 - t1,
               status: [r1.status, r2.status],
            });
         }
         const totals = touches.map((t) => t.totalMs).sort((x, y) => x - y);
         // The lower median: with two samples, the smaller.
         const firstTouchMedianMs = totals[Math.floor((totals.length - 1) / 2)];
         console.log(
            `[fleet]   warm start ${server.bootMs}ms; first touch (get + query) median ${firstTouchMedianMs}ms over ${touches.length} package(s), statuses ${touches.map((t) => t.status.join("/")).join(" ")}`,
         );
         this.entries.push({
            scenario: "scale",
            step: n,
            label: `n${n}`,
            packages: n,
            environments: 1,
            bootMs,
            rssAfterBootBytes,
            loadErrorsAfterBoot,
            publishVersionsMs,
            warmBootMs: server.bootMs,
            rssAfterWarmBootBytes,
            firstTouch: touches,
            firstTouchMedianMs,
            ...run,
         });
         await this.stop();
      }
   }
}

export async function runFleet(o: FleetOptions): Promise<string> {
   if (o.server.kind === "local" && !Bun.file(SERVER_ENTRY).size) {
      throw new Error(
         `${SERVER_ENTRY} not found — run \`bun run build\` at the repo root first`,
      );
   }
   mkdirSync(o.out, { recursive: true });
   const runner = new Runner(o);
   const onSignal = (): void => {
      console.error("\ninterrupted — stopping the server and cleaning up");
      void runner.cleanup().finally(() => process.exit(130));
   };
   process.on("SIGINT", onSignal);
   process.on("SIGTERM", onSignal);
   try {
      const versions = Math.max(
         o.preset.versions,
         o.scenarios.includes("churn") ? 2 : 1,
      );
      console.log(
         `[fleet] templates in ${o.dataDir} (versions ${versions}, seed ${o.seed})`,
      );
      const set = await buildTemplates(
         o.dataDir,
         o.preset.rows,
         versions,
         o.seed,
      );
      const context: FleetContext = {
         startedAt: new Date().toISOString(),
         command: `bun perf/fleet.ts ${process.argv.slice(2).join(" ")}`,
         server: serverLabel(o.server),
         publisherVersion: "unknown",
         gitSha: cmdOut(["git", "rev-parse", "HEAD"]),
         gitDirty: cmdOut(["git", "status", "--porcelain"]) !== "",
         machine: {
            cpu: os.cpus()[0]?.model ?? "unknown",
            cores: os.cpus().length,
            memGiB: Math.round((os.totalmem() / 2 ** 30) * 10) / 10,
            os: `${os.type()} ${os.release()} ${os.arch()}`,
            loadAvgStart: os.loadavg().map((n) => Math.round(n * 100) / 100),
         },
         runtimes: {
            bun: Bun.version,
            node: cmdOut(["node", "--version"]),
            k6: cmdOut(["k6", "version"]).replace(/^k6 /, ""),
         },
         size: o.size,
         preset: o.preset,
         seed: o.seed,
         serverEnv: Object.fromEntries(
            o.scenarios.map((s) => [
               s,
               { ...baseServerEnv(s), ...o.serverEnv },
            ]),
         ),
      };
      for (const s of o.scenarios) {
         if (s === "scale") await runner.scale(set);
         else await runner.tenants(set, s === "churn");
      }
      context.publisherVersion = runner.publisherVersion;
      context.finishedAt = new Date().toISOString();
      context.machine.loadAvgEnd = os
         .loadavg()
         .map((n) => Math.round(n * 100) / 100);
      writeFileSync(
         path.join(o.out, "context.json"),
         JSON.stringify(context, null, 2),
      );
      writeFileSync(
         path.join(o.out, "runs.json"),
         JSON.stringify(runner.entries, null, 2),
      );
      const report = writeFleetReport(o.out);
      if (runner.entries.some((e) => e.k6ExitCode !== 0)) process.exitCode = 1;
      return report;
   } finally {
      await runner.cleanup();
   }
}

if (import.meta.main) {
   try {
      const o = parseFleetArgs(process.argv.slice(2));
      const report = await runFleet(o);
      console.log(`\n${report}`);
      console.log(`[fleet] results in ${o.out}`);
   } catch (err) {
      console.error(`[fleet] ${err instanceof Error ? err.message : err}`);
      process.exit(1);
   }
}
