// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Fleet runner: the multitenant (`tenants`), environment-growth (`scale`) and
// catalog-churn (`churn`) scenarios, and the checked loads of DuckDB (`duckdb`)
// and of versions in memory and on disk (`storage`). Each boots its own Publisher — this
// checkout's build, or a released version for a comparison — over a fleet
// generated from a few templates, drives it with k6, samples memory,
// event-loop delay and pool use throughout, and writes a results directory
// with a report.md.
//
//   bun perf/fleet.ts <tenants|scale|churn|duckdb|storage|all> [options]
//
// It builds nothing: run `bun run build` at the repo root first. See
// docs/load-test.md for what each scenario is meant to falsify.

import { spawn, spawnSync } from "bun";
import {
   cpSync,
   existsSync,
   mkdirSync,
   mkdtempSync,
   readFileSync,
   rmSync,
   writeFileSync,
} from "fs";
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
import { counterDeltas, promSum, Sampler, type Stat } from "./lib/sampler.ts";
import {
   checkPorts,
   parseServerKind,
   SERVER_ENTRY,
   serverEntry,
   serverLabel,
   startServer,
   serverRssBytes,
   type Server,
   type ServerKind,
} from "./lib/server.ts";
import { writeFleetReport } from "./fleet-report.ts";
import { generatePackage, PRESETS } from "./gen-package.ts";
import {
   entitiesLogLines,
   FINGERPRINT_VARIANTS,
   INDEXED_DIMENSIONS,
   LOAD_PHASES,
   mean,
   phaseHistogram,
   type FingerprintResult,
   type FingerprintVariant,
} from "./lib/fingerprint.ts";
import {
   CatalogStore,
   costPerRequest,
   idleRate,
   type CatalogCost,
   type CatalogSnapshot,
} from "./lib/catalog.ts";
import {
   loadedVersions,
   m0Manifest,
   M0_ROWS,
   M0_SHAPES,
   m0Versions,
   slope,
   type M0Point,
   type M0Result,
   type M0Shape,
} from "./lib/m0.ts";
import type { HeapProbe } from "./lib/heap-probe.ts";
import { runDuckdb } from "./duckdb-load.ts";
import { runStorage } from "./storage-load.ts";
import { sleep, type Check } from "./lib/drive.ts";
import type { MemoryLimit } from "./lib/memory-limit.ts";
import {
   CHECK_IDS,
   LOAD_SIZES,
   type CheckId,
   type LoadContext,
   type LoadSize,
} from "./lib/load-context.ts";

const K6_DIR = path.resolve(import.meta.dir, "..");
const REPO_ROOT = path.resolve(K6_DIR, "..", "..", "..");
const TREND_STATS = "avg,min,med,max,p(90),p(95),p(99)";

export const FLEET_SCENARIOS = ["tenants", "scale", "churn"] as const;
export type FleetScenario = (typeof FLEET_SCENARIOS)[number];
/** Driven from Bun, with every answer checked. `all` leaves them out: name them. */
const LOAD_SCENARIOS = ["duckdb", "storage"] as const;
type LoadScenario = (typeof LOAD_SCENARIOS)[number];
type Scenario = FleetScenario | LoadScenario;
const SCENARIOS: readonly Scenario[] = [...FLEET_SCENARIOS, ...LOAD_SCENARIOS];
const isLoad = (s: Scenario): s is LoadScenario =>
   (LOAD_SCENARIOS as readonly string[]).includes(s);
/** What storage's S10 upgrades from, unless --upgrade-from names another. */
const UPGRADE_FROM = "0.29.1";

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
   /** scale, M0: versions of one package loaded at each step. */
   versionSteps: number[];
   /** scale, M0: the gen preset the versioned package is generated from. */
   m0Preset: string;
   /** Serial requests per op in the catalog-statement probe (--store-postgres). */
   probeRequests: number;
   /** scale, #1727: publishes (loads) per variant in the fingerprint probe; 0 skips it. */
   fingerprintLoads: number;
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
      durationS: 20,
      rate: 10,
      vus: 2,
      steps: [5, 20],
      versions: 2,
      churnVus: 1,
      versionSteps: [1, 4],
      m0Preset: "small",
      probeRequests: 10,
      fingerprintLoads: 3,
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
      versionSteps: [1, 10, 50, 100],
      m0Preset: "medium",
      probeRequests: 30,
      fingerprintLoads: 10,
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
      versionSteps: [1, 10, 50, 100],
      m0Preset: "large",
      probeRequests: 50,
      fingerprintLoads: 20,
   },
};

// ── CLI ───────────────────────────────────────────────────────────────────

export interface FleetOptions {
   scenarios: Scenario[];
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
   /** Admin URL of a Postgres to put the catalog on and count its statements. */
   storePostgres?: string;
   m0Shapes: M0Shape[];
   m0Load: "query" | "read";
   m0Roots?: string;
   /** Bytes; Infinity when no limit was given. */
   m0MaxRssBytes: number;
   load: LoadSize;
   /** duckdb, storage: phases to run; undefined runs them all. */
   loadChecks?: ReadonlySet<CheckId>;
   mustMeasure: boolean;
   extractPostgres?: string;
   upgradeFrom?: ServerKind;
}

const USAGE = `usage: bun perf/fleet.ts <tenants|scale|churn|duckdb|storage|all> [options]

all is tenants, scale and churn. Join several with commas.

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
  --steps 10,100,1000|none      scale: packages per step; none runs M0 and the fingerprint probe alone
  --versions V                  versions per package (scale) and template versions (churn)
  --version-steps 1,10,50,100   scale, M0: loaded versions of one package at each step
  --m0-preset small|medium|large   scale, M0: the package the versions are of (size's default)
  --m0-shapes identical,changed,unbound,bound|none   scale, M0: which version shapes (default all; lib/m0.ts)
  --m0-load query|read          scale, M0: load a version with a query, or with a package read that queries nothing (default query)
  --m0-roots DIR                scale, M0: keep each shape's published server root there, so an interrupted
                                publish resumes and a repeat skips it (default: publish afresh)
  --m0-max-rss-mib N            scale, M0: load no further version once the server's RSS passes N, and say so (default no limit)
  --fingerprint-loads N         scale, #1727: loads per variant in the entity fingerprint probe (0 skips)
  --store-postgres URL          put the catalog on Postgres (a fresh database per server root)
                                and count catalog statements per request (docs/load-test.md)
  --checks D1,S3,…              duckdb, storage: run only these phases (default all), and fail if one gives no verdict
  --must-measure                duckdb, storage: fail the run when a check could not take a reading it needs
  --extract-postgres URL        duckdb: a Postgres to make the extract's managed database in (D7 skips it without);
                                storage: to keep S13's stored tables in (in memory without)
  --upgrade-from V|none         storage: the release whose folder S10 upgrades (default 0.29.1)
  --duration S                  seconds per measured run; churn uses S per window, duckdb S for its steady run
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

function parseChecks(
   raw: string | undefined,
   scenarios: readonly Scenario[],
): ReadonlySet<CheckId> | undefined {
   if (raw === undefined) return undefined;
   const known: readonly CheckId[] = scenarios
      .filter(isLoad)
      .flatMap((s) => [...CHECK_IDS[s]]);
   return new Set(
      raw.split(",").map((id) => {
         const check = known.find((k) => k === id);
         if (!check) {
            throw new Error(
               `--checks: unknown check "${id}"; ${scenarios.join(",")} has ${known.join(", ") || "none"}`,
            );
         }
         return check;
      }),
   );
}

export function parseFleetArgs(argv: string[]): FleetOptions {
   const positional: string[] = [];
   const flags = new Map<string, string[]>();
   for (let i = 0; i < argv.length; i++) {
      const a = argv[i]!;
      if (a === "--help" || a === "-h") {
         console.log(USAGE);
         process.exit(0);
      }
      if (a === "--keep-temp" || a === "--must-measure")
         flags.set(a.slice(2), ["true"]);
      else if (a.startsWith("--")) {
         const value = argv[++i];
         if (value === undefined) throw new Error(`${a} needs a value`);
         flags.set(a.slice(2), [...(flags.get(a.slice(2)) ?? []), value]);
      } else positional.push(a);
   }
   const known = new Set(
      USAGE.match(/--[a-z][a-z0-9-]*/g)!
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
      if ((raw !== undefined && !Number.isFinite(n)) || n < min) {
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
   const scenarios: Scenario[] =
      which === "all"
         ? [...FLEET_SCENARIOS]
         : which.split(",").map((s) => {
              if (!(SCENARIOS as readonly string[]).includes(s)) {
                 throw new Error(`unknown scenario "${s}"\n\n${USAGE}`);
              }
              return s as Scenario;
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
      steps:
         one("steps") === "none"
            ? []
            : ints("steps", base.steps).sort((a, b) => a - b),
      versions: num("versions", base.versions, 1),
      churnVus: num("churn-vus", base.churnVus, 1),
      versionSteps: ints("version-steps", base.versionSteps).sort(
         (a, b) => a - b,
      ),
      m0Preset: one("m0-preset") ?? base.m0Preset,
      fingerprintLoads: num("fingerprint-loads", base.fingerprintLoads, 0),
   };
   const shapesRaw = one("m0-shapes") ?? M0_SHAPES.join(",");
   const m0Shapes: M0Shape[] =
      shapesRaw === "none"
         ? []
         : shapesRaw.split(",").map((s) => {
              if (!(M0_SHAPES as readonly string[]).includes(s)) {
                 throw new Error(`--m0-shapes: unknown shape "${s}"`);
              }
              return s as M0Shape;
           });
   const m0Load = one("m0-load") ?? "query";
   if (m0Load !== "query" && m0Load !== "read") {
      throw new Error(`--m0-load must be query or read, got ${m0Load}`);
   }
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
   const load = LOAD_SIZES[size]!;
   const upgradeFrom = one("upgrade-from") ?? UPGRADE_FROM;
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
      storePostgres: one("store-postgres"),
      m0Shapes,
      m0Load,
      m0Roots: one("m0-roots") && path.resolve(one("m0-roots")!),
      m0MaxRssBytes: num("m0-max-rss-mib", Infinity, 1) * 2 ** 20,
      load: { ...load, steadyS: num("duration", load.steadyS, 1) },
      loadChecks: parseChecks(one("checks"), scenarios),
      mustMeasure: flags.has("must-measure"),
      extractPostgres: one("extract-postgres"),
      upgradeFrom:
         upgradeFrom === "none" ? undefined : parseServerKind(upgradeFrom),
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
   /** --store-postgres only: catalog statements over the k6 run, and per op (scale). */
   catalog?: {
      /** Deltas over the k6 run (setup and warm-up included). */
      raw: CatalogSnapshot;
      /** What the server did per second while idle just before, sampler running. */
      idlePerS: CatalogSnapshot;
      wallMs: number;
      /** The store's open connections, most seen during the run. */
      backendsMax: number;
      /** scale: serial probe, per request of each op. */
      ops?: Record<string, CatalogCost>;
   };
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
function baseServerEnv(scenario: Scenario): Record<string, string> {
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
   readonly m0: M0Result[] = [];
   readonly fingerprints: FingerprintResult[] = [];
   readonly checks: Check[] = [];
   private tmp: string;
   /** --store-postgres: the store, and the database each server root uses. */
   catalog: CatalogStore | undefined;
   private rootDb = new Map<string, { name: string; url: string }>();
   /** The database of the server running now, when the catalog is on Postgres. */
   private liveDb: string | undefined;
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
      const catalog = this.catalog;
      this.catalog = undefined;
      await catalog?.close();
      if (!this.o.keepTemp) rmSync(this.tmp, { recursive: true, force: true });
   }

   private async start(
      scenario: Scenario,
      root: string,
      configPath: string,
      init: boolean,
      logName: string,
      extraEnv: Record<string, string> = {},
      {
         kind = this.o.server,
         limit,
      }: { kind?: ServerKind; limit?: MemoryLimit } = {},
   ): Promise<Server> {
      if (this.interrupted) throw new Error("interrupted");
      mkdirSync(root, { recursive: true });
      const storeEnv: Record<string, string> = {};
      this.liveDb = undefined;
      if (this.catalog) {
         let db = this.rootDb.get(root);
         if (!db) {
            db = await this.catalog.create();
            this.rootDb.set(root, db);
         }
         storeEnv.PUBLISHER_STORE_BACKEND = "postgres";
         storeEnv.PUBLISHER_STORE_POSTGRES_URL = db.url;
         this.liveDb = db.name;
      }
      const server = await startServer({
         server: kind,
         limit,
         serverRoot: root,
         configPath,
         port: this.o.port,
         mcpPort: this.o.mcpPort,
         logFile: path.join(this.o.out, logName),
         init,
         env: {
            ...baseServerEnv(scenario),
            ...storeEnv,
            ...extraEnv,
            ...this.o.serverEnv,
         },
         readyTimeoutMs: 1_800_000,
      });
      this.live = server;
      const s = await getJson<{ version?: string }>(
         `${server.baseUrl}/api/v0/status`,
      );
      if (kind === this.o.server) {
         this.publisherVersion = s.version ?? this.publisherVersion;
      }
      return server;
   }

   private async stop(): Promise<void> {
      const s = this.live;
      this.live = undefined;
      await s?.stop();
   }

   /** The duckdb or storage scenario: their checks, whatever they came to. */
   async runLoad(scenario: LoadScenario): Promise<void> {
      const probePort = this.o.mcpPort + 1;
      const probe = path.join(import.meta.dir, "lib", "memory-probe.mjs");
      const context: LoadContext = {
         size: this.o.load,
         tmp: this.tmp,
         dataDir: this.o.dataDir,
         server: this.o.server,
         only: this.o.loadChecks,
         mustMeasure: this.o.mustMeasure,
         extractPostgres: this.o.extractPostgres,
         upgradeFrom: this.o.upgradeFrom,
         start: (s) =>
            this.start(
               scenario,
               s.root,
               s.configPath,
               s.init,
               `${s.log}.server.log`,
               {
                  M0_PROBE_PORT: String(probePort),
                  // `bun run` reads a preload given as a separate word as its script.
                  BUN_OPTIONS: `--preload=${probe}`,
                  ...s.env,
               },
               { kind: s.kind, limit: s.limit },
            ),
         stop: () => this.stop(),
         probe: async (what) => {
            const res = await fetch(`http://127.0.0.1:${probePort}/${what}`);
            if (!res.ok) throw new Error(`probe ${what}: ${await res.text()}`);
         },
      };
      console.log(`[fleet] ${scenario}: size ${this.o.size}`);
      this.checks.push(
         ...(await (scenario === "duckdb"
            ? runDuckdb(context)
            : runStorage(context))),
      );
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
         | "catalog"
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
      const db = this.liveDb;
      const catalog = this.catalog;
      let backendsMax = 0;
      const sampler = new Sampler(
         server.baseUrl,
         server.proc.pid,
         1000,
         catalog && db
            ? async () => {
                 const s = await catalog.snapshot(db);
                 backendsMax = Math.max(backendsMax, s.backends);
              }
            : undefined,
      );
      sampler.start();
      // What the server does on its own (timers, the sampler's scrapes) is
      // measured with the sampler running, before and after the run, and the
      // lower rate is subtracted: the window before can still hold the tail
      // of the boot's own catalog work.
      const idleBefore =
         catalog && db ? await idleRate(catalog, db, 2000) : undefined;
      const catalogBefore =
         catalog && db ? await catalog.snapshot(db) : undefined;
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
      const catalogAfter =
         catalog && db ? await catalog.snapshot(db) : undefined;
      const idleAfter =
         catalog && db ? await idleRate(catalog, db, 2000) : undefined;
      const idle =
         idleBefore && idleAfter
            ? idleBefore.statements <= idleAfter.statements
               ? idleBefore
               : idleAfter
            : undefined;
      if (
         catalogBefore &&
         catalogAfter &&
         catalogAfter.dealloc !== catalogBefore.dealloc
      ) {
         console.log(
            "[fleet]     pg_stat_statements evicted entries during the run, so its catalog count is dropped; raise pg_stat_statements.max",
         );
      }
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
      if (sampler.skippedTicks > 0) {
         console.log(
            `[fleet]     sampler skipped ${sampler.skippedTicks} tick(s): a /metrics scrape outlasted its interval`,
         );
      }
      return {
         k6ExitCode: exitCode,
         summary: path.basename(summaryPath),
         k6Log: path.basename(logPath),
         wallMs,
         samples,
         counters: counterDeltas(before, after),
         loadErrorsAfter: await loadErrors(server).catch(() => -1),
         catalog:
            catalogBefore &&
            catalogAfter &&
            idle &&
            catalogAfter.dealloc === catalogBefore.dealloc
               ? {
                    raw: {
                       dealloc: catalogAfter.dealloc - catalogBefore.dealloc,
                       statements:
                          catalogAfter.statements - catalogBefore.statements,
                       rows: catalogAfter.rows - catalogBefore.rows,
                       blocks: catalogAfter.blocks - catalogBefore.blocks,
                       backends: catalogAfter.backends,
                    },
                    idlePerS: {
                       dealloc: idle.dealloc,
                       statements: idle.statements * 1000,
                       rows: idle.rows * 1000,
                       blocks: idle.blocks * 1000,
                       backends: idle.backends,
                    },
                    wallMs,
                    backendsMax,
                 }
               : undefined,
      };
   }

   /**
    * scale, #1727: what entity fingerprinting costs one package load. One
    * server publishes the same generated package `fingerprintLoads` times
    * under new names, first with no `#(index)` dimension, then with the four
    * indexable ones tagged; each publish is one load. Info logging is on for
    * this server only, for the "Package entities computed" lines.
    */
   private async fingerprintProbe(): Promise<FingerprintResult[]> {
      const o = this.o;
      const preset = o.preset.m0Preset;
      const k = o.preset.fingerprintLoads;
      const dirs = {} as Record<FingerprintVariant, string>;
      for (const variant of FINGERPRINT_VARIANTS) {
         const dir = path.join(
            o.dataDir,
            `fp-${preset}-r${M0_ROWS}-s${o.seed}-${variant}`,
         );
         const marker = path.join(dir, ".generated");
         if (!existsSync(marker)) {
            rmSync(dir, { recursive: true, force: true });
            const shape = PRESETS[preset];
            if (!shape) throw new Error(`unknown --m0-preset ${preset}`);
            await generatePackage({
               dir,
               preset,
               rows: M0_ROWS,
               seed: o.seed,
               name: `fp-${preset}-${variant}`,
               version: "1.0.0",
               shape: {
                  ...shape,
                  indexed: variant === "indexed" ? INDEXED_DIMENSIONS : 0,
               },
            });
            writeFileSync(marker, "");
         }
         dirs[variant] = dir;
      }
      const configPath = path.join(this.tmp, "fp.config.json");
      writeFileSync(
         configPath,
         JSON.stringify({
            frozenConfig: false,
            // One package seeds the environment (one with none is not
            // created); the measured loads are the publishes below.
            environments: [
               {
                  name: "fp",
                  packages: [{ name: "seed", location: dirs.plain }],
                  connections: [],
               },
            ],
         }),
      );
      const logName = "fingerprint.server.log";
      console.log(
         `[fleet] scale #1727: entity fingerprint cost, ${preset} package, ${k} loads per variant`,
      );
      const server = await this.start(
         "scale",
         path.join(this.tmp, "fp-root"),
         configPath,
         true,
         logName,
         { PUBLISHER_LOGGING_LEVEL: "info" },
      );
      const publish = async (name: string, dir: string): Promise<string> => {
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/fp/packages`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ name, location: dir }),
            },
         );
         const body = await res.text();
         return res.ok ? "" : `${name}: ${res.status} ${body.slice(0, 200)}`;
      };
      // One untimed load first, so the process's first-ever compile (JIT,
      // DuckDB start-up) lands on neither variant.
      await publish("warm_0", dirs.plain);
      const family = "publisher_package_load_phase_duration_ms";
      // Interleaved (plain_1, indexed_1, plain_2 …), so warm-up past the
      // first load favours neither variant; each publish's own histogram
      // delta and wall time go to its variant, and only successful loads count.
      const acc = Object.fromEntries(
         FINGERPRINT_VARIANTS.map((v) => [
            v,
            {
               names: new Set<string>(),
               failures: [] as string[],
               ok: 0,
               publishMs: 0,
               phase: Object.fromEntries(
                  LOAD_PHASES.map((ph) => [ph, { sum: 0, count: 0 }]),
               ) as Record<
                  (typeof LOAD_PHASES)[number],
                  { sum: number; count: number }
               >,
            },
         ]),
      ) as Record<
         FingerprintVariant,
         {
            names: Set<string>;
            failures: string[];
            ok: number;
            publishMs: number;
            phase: Record<
               (typeof LOAD_PHASES)[number],
               { sum: number; count: number }
            >;
         }
      >;
      for (let i = 1; i <= k; i++) {
         for (const variant of FINGERPRINT_VARIANTS) {
            const a = acc[variant];
            const name = `${variant}_${i}`;
            const before = await metricsText(server);
            const t0 = Date.now();
            const err = await publish(name, dirs[variant]);
            const ms = Date.now() - t0;
            const after = await metricsText(server);
            if (err) {
               a.failures.push(err);
               continue;
            }
            a.names.add(name);
            a.ok++;
            a.publishMs += ms;
            for (const phase of LOAD_PHASES) {
               const x = phaseHistogram(before, family, phase);
               const y = phaseHistogram(after, family, phase);
               a.phase[phase].sum += y.sum - x.sum;
               a.phase[phase].count += y.count - x.count;
            }
         }
      }
      const partial = FINGERPRINT_VARIANTS.map((variant) => {
         const a = acc[variant];
         const phaseMeanMs: FingerprintResult["phaseMeanMs"] = {};
         for (const phase of LOAD_PHASES) {
            const h = a.phase[phase];
            if (h.count > 0) phaseMeanMs[phase] = h.sum / h.count;
         }
         return {
            preset,
            variant,
            loads: a.ok,
            failures: a.failures,
            publishMeanMs: a.ok > 0 ? a.publishMs / a.ok : NaN,
            phaseMeanMs,
            names: a.names,
         };
      });
      await this.stop();
      const logFile = path.join(o.out, logName);
      return partial.map(({ names, ...r }) => {
         const lines = entitiesLogLines(logFile, names);
         const result: FingerprintResult = {
            ...r,
            fingerprintedDimensions: mean(
               lines.map((l) => l.fingerprintedDimensions),
            ),
            workerPlanMs: mean(lines.map((l) => l.workerPlanMs)),
         };
         console.log(
            `[fleet]   ${r.variant}: publish ${r.publishMeanMs.toFixed(0)} ms/load, total phase ${r.phaseMeanMs.total?.toFixed(0) ?? "–"} ms, ${result.fingerprintedDimensions ?? "–"} fingerprinted dims, plan ${result.workerPlanMs?.toFixed(0) ?? "–"} ms${r.failures.length ? `, ${r.failures.length} failed` : ""}`,
         );
         return result;
      });
   }

   /**
    * scale, --store-postgres: send each op `probeRequests` times, one at a
    * time, with nothing else running, and count the catalog statements, rows
    * and pages each request cost. This is the direct form of "a one-package
    * request reads only that package's rows" (S7 in docs/load-test.md).
    */
   private async catalogProbe(
      server: Server,
      fleet: Fleet,
   ): Promise<Record<string, CatalogCost> | undefined> {
      const catalog = this.catalog;
      const db = this.liveDb;
      if (!catalog || !db) return undefined;
      const k = this.o.preset.probeRequests;
      const env = fleet.envs[0]!;
      const base = `${server.baseUrl}/api/v0`;
      const pkgs = fleet.packages;
      const pick = (i: number) => pkgs[(i * 7919) % pkgs.length]!;
      const get = (url: string) => async () => {
         const r = await fetch(url);
         await r.arrayBuffer();
         return r.ok;
      };
      const ops: Record<string, (i: number) => () => Promise<boolean>> = {
         status: () => get(`${base}/status`),
         env_get: () => get(`${base}/environments/${env}`),
         pkg_list: () => get(`${base}/environments/${env}/packages`),
         pkg_get: (i) =>
            get(`${base}/environments/${env}/packages/${pick(i).name}`),
         models: (i) =>
            get(`${base}/environments/${env}/packages/${pick(i).name}/models`),
         versions: (i) =>
            get(
               `${base}/environments/${env}/packages/${pick(i).name}/versions`,
            ),
         query: (i) => async () => {
            const p = pick(i);
            const r = await fetch(
               `${base}/environments/${env}/packages/${p.name}/models/${p.modelPath}/query`,
               {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                     query: `run: ${p.source} -> kpis`,
                     compactJson: true,
                  }),
               },
            );
            await r.arrayBuffer();
            return r.ok;
         },
      };
      const idle = await idleRate(catalog, db, 2000);
      const out: Record<string, CatalogCost> = {};
      for (const [op, make] of Object.entries(ops)) {
         // The same requests untimed first, so no package's cold path is
         // what is counted.
         for (let i = 1; i <= k; i++) await make(i)();
         const a = await catalog.snapshot(db);
         const t0 = Date.now();
         let failed = 0;
         for (let i = 1; i <= k; i++) if (!(await make(i)())) failed++;
         const b = await catalog.snapshot(db);
         if (b.dealloc !== a.dealloc) {
            console.log(
               `[fleet]   probe ${op}: pg_stat_statements evicted entries; raise pg_stat_statements.max`,
            );
            failed = k;
         }
         out[op] = costPerRequest(a, b, k, Date.now() - t0, idle, failed);
         if (failed)
            console.log(`[fleet]   probe ${op}: ${failed}/${k} failed`);
      }
      return out;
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
         const probe = await this.catalogProbe(server, fleet);
         if (run.catalog && probe) run.catalog.ops = probe;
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
      if (this.o.preset.fingerprintLoads > 0) {
         this.fingerprints.push(...(await this.fingerprintProbe()));
      }
      if (this.o.preset.versionSteps.length === 0) return;
      for (const shape of this.o.m0Shapes) {
         this.m0.push(
            await m0Probe(
               {
                  start: (root, config, init, log, env) =>
                     this.start("scale", root, config, init, log, env),
                  stop: () => this.stop(),
                  tmp: this.tmp,
               },
               this.o,
               shape,
            ),
         );
      }
   }
}

/** Median of a few samples, so one GC pause does not set a step's figure. */
function median(xs: Array<number | undefined>): number | undefined {
   const v = xs
      .filter((x): x is number => x !== undefined)
      .sort((a, b) => a - b);
   return v.length === 0 ? undefined : v[Math.floor((v.length - 1) / 2)];
}

/** Where the heap probe answers: beside the server's own ports. */
const HEAP_PROBE = path.join(import.meta.dir, "lib", "heap-probe.ts");

/**
 * scale, M0: publish one package as max(versionSteps) versions, restart warm,
 * then load versions one by one, recording memory at each step; then query
 * every loaded version, then delete all but the last. Exported for Runner only.
 */
async function m0Probe(
   r: {
      start: (
         root: string,
         config: string,
         init: boolean,
         log: string,
         env: Record<string, string>,
      ) => Promise<Server>;
      stop: () => Promise<void>;
      tmp: string;
   },
   o: FleetOptions,
   shape: M0Shape,
): Promise<M0Result> {
   const steps = o.preset.versionSteps;
   const max = steps.at(-1)!;
   const v = await m0Versions(o.dataDir, o.preset.m0Preset, shape, max, o.seed);
   const env = "m0";
   const pkg = "pkg";
   // The server records its root's path, so a kept root is always run in one
   // place: published there once, copied aside, and put back for each repeat.
   const home = o.m0Roots ?? r.tmp;
   const root = path.join(home, `m0-${o.preset.m0Preset}-${shape}-${max}`);
   const kept = `${root}.published`;
   const progress = `${root}.progress`;
   mkdirSync(home, { recursive: true });
   const published = existsSync(progress)
      ? Number(readFileSync(progress, "utf8"))
      : 0;
   if (published === 0) rmSync(root, { recursive: true, force: true });
   const configPath = `${root}.config.json`;
   writeFileSync(
      configPath,
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: env,
               packages: [{ name: pkg, location: v.dirs[0] }],
               connections: v.connections,
            },
         ],
      }),
   );
   const failures: string[] = [];
   console.log(
      `[fleet] scale M0: ${o.preset.m0Preset} package, ${shape} versions, steps ${steps.join(",")}`,
   );
   // The probe reads the engine Bun runs on, so only the local build under it
   // is probed; a release answers with its own gauges.
   const probePort = Math.max(o.port, o.mcpPort) + 1;
   const probed = o.server.kind === "local";
   const start = (init: boolean, log: string): Promise<Server> =>
      r.start(root, configPath, init, log, {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         ...(probed
            ? {
                 // `bun run` reads a preload given as a separate word as its script.
                 BUN_OPTIONS: `--preload=${HEAP_PROBE}`,
                 M0_PROBE_PORT: String(probePort),
              }
            : {}),
      });
   let server!: Server;
   const pkgUrl = () =>
      `${server.baseUrl}/api/v0/environments/${env}/packages/${pkg}`;
   const send = async (
      what: string,
      url: string,
      method = "GET",
      body?: unknown,
   ): Promise<string | undefined> => {
      const res = await fetch(url, {
         method,
         ...(body
            ? {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }
            : {}),
      });
      const text = await res.text();
      if (res.ok) return text;
      failures.push(`${what}: ${res.status} ${text.slice(0, 200)}`);
      return undefined;
   };
   const query = (versionId: string, malloy: string) =>
      send(
         `query ${versionId}`,
         `${pkgUrl()}/models/index.malloy/query`,
         "POST",
         { query: malloy, versionId, compactJson: true },
      );

   const t0 = Date.now();
   if (published < max) {
      server = await start(published === 0, `m0-${shape}.server.log`);
   }
   for (let k = published + 1; k <= max; k++) {
      const versionId = `1.0.${k}`;
      if (k > 1) {
         await send(
            `publish ${versionId}`,
            `${pkgUrl()}`.replace(/\/[^/]+$/, ""),
            "POST",
            {
               name: pkg,
               location: v.dirs[k - 1],
            },
         );
      }
      if (shape === "bound") {
         const plan = await send(
            `plan ${versionId}`,
            `${pkgUrl()}/build-plan?versionId=${versionId}`,
         );
         const manifest = path.join(
            home,
            `m0-${o.preset.m0Preset}-manifest-${k}.json`,
         );
         writeFileSync(
            manifest,
            JSON.stringify(m0Manifest(JSON.parse(plan ?? "{}"), v.tables)),
         );
         await send(
            `bind ${versionId}`,
            `${pkgUrl()}/versions/${versionId}/manifest`,
            "PUT",
            { manifestLocation: manifest },
         );
      }
      if (failures.length === 0) writeFileSync(progress, String(k));
      // A publish leaves its version loaded, so publishing many would pass
      // the limit before the measurement starts: drop them with a restart.
      if (serverRssBytes(server.proc.pid) > o.m0MaxRssBytes / 2) {
         await r.stop();
         server = await start(false, `m0-${shape}.publish-${k}.server.log`);
      }
   }
   const publishMs = Date.now() - t0;
   await r.stop();
   if (o.m0Roots) {
      if (!existsSync(kept)) {
         cpSync(root, kept, { recursive: true, verbatimSymlinks: true });
      } else {
         rmSync(root, { recursive: true, force: true });
         cpSync(kept, root, { recursive: true, verbatimSymlinks: true });
      }
   }

   // Warm start: nothing is loaded until a request names it.
   server = await start(false, `m0-${shape}.warm.server.log`);
   const sample = async (): Promise<Omit<M0Point, "versions" | "loadMs">> => {
      await sleep(1000);
      const rss: number[] = [];
      const heap: Array<number | undefined> = [];
      const inWorkers: Array<number | undefined> = [];
      const ext: Array<number | undefined> = [];
      for (let i = 0; i < 3; i++) {
         if (i) await sleep(300);
         rss.push(serverRssBytes(server.proc.pid));
         const text = await metricsText(server);
         heap.push(promSum(text, "publisher_heap_used_bytes"));
         inWorkers.push(promSum(text, "publisher_load_worker_heap_used_bytes"));
         // RSS less the JS heap. The governor exports it as
         // publisher_memory_native_bytes only while it runs, so the harness
         // computes the same thing from the two it always has.
         const h = heap.at(-1);
         ext.push(
            promSum(text, "publisher_memory_native_bytes") ??
               (h === undefined ? undefined : rss.at(-1)! - h),
         );
      }
      const status = await getJson<unknown>(`${server.baseUrl}/api/v0/status`);
      return {
         loaded: loadedVersions(status, env, pkg),
         rssBytes: median(rss)!,
         heapBytes: median(heap),
         loadWorkerHeapBytes: median(inWorkers),
         externalBytes: median(ext),
         ...(probed
            ? {
                 retained: await getJson<HeapProbe>(
                    `http://127.0.0.1:${probePort}/`,
                 ),
              }
            : {}),
      };
   };
   const idle = await sample();
   const points: M0Point[] = [];
   const loadedIds: string[] = [];
   let stopped: string | undefined;
   let next = 1;
   for (const step of steps) {
      const t1 = Date.now();
      for (; next <= step && !stopped; next++) {
         const rss = serverRssBytes(server.proc.pid);
         if (rss > o.m0MaxRssBytes) {
            stopped = `${next - 1} versions loaded, RSS ${(rss / 2 ** 20).toFixed(0)} MiB over --m0-max-rss-mib`;
            break;
         }
         const id = `1.0.${next}`;
         const ok =
            o.m0Load === "read"
               ? await send(`load ${id}`, `${pkgUrl()}?versionId=${id}`)
               : await query(id, `run: ${v.source} -> kpis`);
         if (ok !== undefined) loadedIds.push(id);
      }
      const loadMs = Date.now() - t1;
      const point = { versions: next - 1, loadMs, ...(await sample()) };
      points.push(point);
      console.log(
         `[fleet]   ${point.versions} version(s) asked, ${point.loaded} loaded: RSS ${mib(point.rssBytes)} MiB, heap ${mib(point.heapBytes)} MiB (load workers ${mib(point.loadWorkerHeapBytes)}), retained heap ${mib(point.retained?.heapBytes)} MiB, ${point.loadMs} ms`,
      );
      if (stopped) {
         console.log(`[fleet]   stopped: ${stopped}`);
         break;
      }
   }
   // What use adds: the serving models a version builds as it is queried.
   const spread = v.sources.filter(
      (_, i) => i % Math.max(1, Math.floor(v.sources.length / 8)) === 0,
   );
   for (const id of loadedIds) {
      if (serverRssBytes(server.proc.pid) > o.m0MaxRssBytes) {
         stopped ??= `querying, at ${id}`;
         break;
      }
      for (const s of spread.slice(0, 8)) {
         await query(id, `run: ${s} -> by_category_region`);
      }
      if (shape === "bound") {
         const text = await query(
            id,
            `run: ${v.tables[0]!.source} -> { select: * }`,
         );
         const from = (JSON.parse(text ?? "{}") as { servedFrom?: unknown })
            .servedFrom;
         if (from !== "database") {
            failures.push(`${id} is not bound: servedFrom ${String(from)}`);
         }
      }
   }
   const queried = await sample();
   // What unloading gives back. A DELETE unloads the version first, and v0
   // has no route that unloads one alone.
   for (const id of loadedIds.slice(0, -1)) {
      await send(`delete ${id}`, `${pkgUrl()}/versions/${id}`, "DELETE");
   }
   // An unloaded version's connections drain for 30 s before they close
   // (RETIRED_CONNECTION_DRAIN_MS), and what holds them holds the version.
   await sleep(40_000);
   const freed = await sample();
   await r.stop();
   // The warm start is a point too: it holds what it loaded at boot.
   const all = [idle, ...points];
   const per = (read: (p: (typeof all)[number]) => number | undefined) =>
      slope(
         all.map((p) => p.loaded),
         all.map(read),
      );
   return {
      preset: o.preset.m0Preset,
      shape,
      points,
      idle,
      perVersion: {
         rss: per((p) => p.rssBytes),
         heap: per((p) => p.heapBytes),
         external: per((p) => p.externalBytes),
         retainedHeap: per((p) => p.retained?.heapBytes),
         retainedExternal: per((p) => p.retained?.externalBytes),
      },
      queried,
      freed,
      ...(stopped ? { stopped } : {}),
      publishMs,
      failures,
   };
}

const mib = (b: number | undefined): string =>
   b === undefined ? "–" : (b / 2 ** 20).toFixed(0);

export async function runFleet(o: FleetOptions): Promise<string> {
   if (o.server.kind === "local" && !Bun.file(SERVER_ENTRY).size) {
      throw new Error(
         `${SERVER_ENTRY} not found — run \`bun run build\` at the repo root first`,
      );
   }
   mkdirSync(o.out, { recursive: true });
   // Now, not hours in when S10 is reached: a CI job's npm credentials expire.
   if (
      o.upgradeFrom &&
      o.scenarios.includes("storage") &&
      (!o.loadChecks || o.loadChecks.has("S10"))
   ) {
      serverEntry(o.upgradeFrom);
   }
   let catalog: CatalogStore | undefined;
   if (o.storePostgres) {
      if (o.server.kind === "local") {
         catalog = await CatalogStore.open(o.storePostgres);
      } else {
         // A release before 0.26.0 has no Postgres store; counting a
         // release's catalog is left to a run with --server local.
         console.log(
            "[fleet] --store-postgres applies to --server local only; this run keeps the release's own store",
         );
      }
   }
   const runner = new Runner(o);
   runner.catalog = catalog;
   const onSignal = (): void => {
      console.error("\ninterrupted — stopping the server and cleaning up");
      void runner.cleanup().finally(() => process.exit(130));
   };
   process.on("SIGINT", onSignal);
   process.on("SIGTERM", onSignal);
   try {
      const fleets = o.scenarios.filter((s) => !isLoad(s));
      let set: TemplateSet | undefined;
      if (fleets.length > 0) {
         const versions = Math.max(
            o.preset.versions,
            fleets.includes("churn") ? 2 : 1,
         );
         console.log(
            `[fleet] templates in ${o.dataDir} (versions ${versions}, seed ${o.seed})`,
         );
         set = await buildTemplates(o.dataDir, o.preset.rows, versions, o.seed);
      }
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
         if (isLoad(s)) await runner.runLoad(s);
         else if (s === "scale") await runner.scale(set!);
         else await runner.tenants(set!, s === "churn");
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
      if (runner.fingerprints.length > 0) {
         writeFileSync(
            path.join(o.out, "fingerprints.json"),
            JSON.stringify(runner.fingerprints, null, 2),
         );
      }
      if (runner.m0.length > 0) {
         writeFileSync(
            path.join(o.out, "m0.json"),
            JSON.stringify(runner.m0, null, 2),
         );
      }
      if (runner.checks.length > 0) {
         writeFileSync(
            path.join(o.out, "checks.json"),
            JSON.stringify(runner.checks, null, 2),
         );
      }
      const report = writeFleetReport(o.out);
      if (
         runner.entries.some((e) => e.k6ExitCode !== 0) ||
         runner.checks.some((c) => c.outcome === "FAILS")
      ) {
         process.exitCode = 1;
      }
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
