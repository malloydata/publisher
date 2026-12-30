// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { noteDeprecated } from "./deprecations/deprecation_notes";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath } from "url";
import { components } from "./api";
import {
   API_PREFIX,
   DEFAULT_EMBEDDING_MIN_SIMILARITY,
   PUBLISHER_CONFIG_NAME,
} from "./constants";
import { BadRequestError } from "./errors";
import { logger } from "./logger";
import {
   describeSource,
   referencedVariable,
   REGISTRY,
   RetrievalSettingsError,
   settings,
   Settings,
   type SettingKey,
   type SettingValue,
} from "./settings";
import {
   defaultOpenAiBaseUrl,
   type ProviderName,
} from "./settings/registry/provider_names";
import type {
   EmbeddingSettings,
   LlmSettings,
} from "./settings/retrieval_config";
import {
   loadedRetrievalConfig,
   parseRetrievalConfig,
   type RetrievalConfig,
   type RetrievalEmbeddingConfig,
   type RetrievalLlmConfig,
} from "./settings/retrieval_config";

// Re-exported: callers import these from here.
export {
   DEFAULT_EMBEDDING_MIN_SIMILARITY,
   parseRetrievalConfig,
   type RetrievalConfig,
};
import { accessSync, constants as fsConstants, mkdirSync } from "node:fs";

/**
 * The sample config shipped inside the package, so a zero-argument
 * `npx @malloy-publisher/server` boots. `build.ts` copies it next to the
 * running module; in a checkout it lives beside this file.
 */
const BUNDLED_DEFAULT_CONFIG_PATH = path.join(
   path.dirname(fileURLToPath(import.meta.url)),
   "default-publisher.config.json",
);

/**
 * Decide which `publisher.config.json` to read.
 *
 * Precedence:
 *   1. the `config` setting (`--config <path>`, `PUBLISHER_CONFIG_PATH`)
 *   2. `<serverRoot>/publisher.config.json`
 *   3. The bundled default, ONLY when `useBundledDefault` is on (a zero-flag
 *      CLI run), so programmatic callers get no surprise filesystem fallback.
 *
 * Returns `null` if step 1 names a missing file: an explicit mistake to
 * surface, not to fall back from.
 */
function resolvePublisherConfigPath(serverRoot: string): {
   path: string;
   isBundledDefault: boolean;
} | null {
   const explicitPath = settings.get("config");
   if (explicitPath) {
      if (!fs.existsSync(explicitPath)) {
         return null;
      }
      return { path: explicitPath, isBundledDefault: false };
   }

   const serverRootPath = path.join(serverRoot, PUBLISHER_CONFIG_NAME);
   if (fs.existsSync(serverRootPath)) {
      return { path: serverRootPath, isBundledDefault: false };
   }

   if (
      settings.get("useBundledDefault") &&
      fs.existsSync(BUNDLED_DEFAULT_CONFIG_PATH)
   ) {
      return { path: BUNDLED_DEFAULT_CONFIG_PATH, isBundledDefault: true };
   }

   return null;
}

// Home paths are POSIX form only: `~/` expands, while bare `~`, `~user/…`,
// and Windows-style `~\` are not local paths and are rejected downstream.
type FilesystemPath =
   | `./${string}`
   | `../${string}`
   | `/${string}`
   | `~/${string}`;
type GcsPath = `gs://${string}`;
type ApiConnection = components["schemas"]["Connection"];
export type Theme = components["schemas"]["Theme"];

/**
 * Palette colour keys that have separate light/dark variants. Hand-copied
 * from `packages/sdk/src/theme/keys.ts` because the server and SDK share only
 * api-doc.yaml; `theme_key_parity.spec.ts` fails if the copies drift.
 */
export const PER_MODE_COLOR_KEYS = [
   "background",
   "tableHeader",
   "tableHeaderBackground",
   "tableBody",
   "tile",
   "tileTitle",
   "mapColor",
   "border",
   "cardBorder",
   "axis",
   "gridline",
   "chartText",
   "value",
] as const;

export type Package = {
   name: string;
   location: FilesystemPath | GcsPath;
};

export type Connection = {
   name: string;
   type: string;
};

export type Environment = {
   name: string;
   theme?: Theme;
   packages: Package[];
   connections?: Connection[];
   storageDestinations?: Connection[];
};

/**
 * What publisher.config.json serves. Its scalar settings (`frozenConfig`,
 * `mcp.includeHiddenFilesAndSources`, the API switches) are read through the
 * settings registry, not from here.
 */
export type PublisherConfig = {
   theme?: Theme;
   retrieval?: RetrievalConfig;
   environments: Environment[];
};

/**
 * `PUBLISHER_MODEL_PAGE`: which page the Console shows for a model, `explorer`
 * (the default) or `viewer`. Read from the environment only, and reported on
 * `/status` as `modelPage`, where the Console reads it; the Console keeps both
 * pages. `viewer` shows a page that builds no query, and takes the Explorer out
 * of the legacy notebook too.
 */
export type ModelPageMode = "explorer" | "viewer";

/**
 * Who moves a package's `latest` version.
 *
 *  - `on-publish` (default): a publish makes the new version `latest` unless a
 *    higher version already is.
 *  - `explicit`: a publish never moves it; only `PUT .../packages/{name}/latest`
 *    does. For an orchestrator that decides when a version is ready to serve.
 */
export type VersionPromotionMode = "on-publish" | "explicit";

export type ProcessedEnvironment = {
   name: string;
   theme?: Theme;
   packages: Package[];
   connections: ApiConnection[];
   /**
    * Unfiltered: every path onto an Environment, config or request body,
    * validates destinations in `processStorageDestinations`.
    */
   storageDestinations: ApiConnection[];
};

export type ProcessedPublisherConfig = {
   theme?: Theme;
   environments: ProcessedEnvironment[];
};

/**
 * Tunables for {@link PackageMemoryGovernor}, parsed by
 * {@link getMemoryGovernorConfig}. The governor is admission control only: it
 * toggles back-pressure on an RSS hysteresis band and never evicts or
 * interrupts loaded packages.
 */
export interface MemoryGovernorConfig {
   /** Hard ceiling for process RSS in bytes (the OOM-relevant figure). */
   maxMemoryBytes: number;
   /** Fraction of `maxMemoryBytes` at which the governor activates back-pressure (new package loads start returning HTTP 503). Must be in (0, 1) and strictly greater than `lowWaterFraction`. */
   highWaterFraction: number;
   /** Fraction of `maxMemoryBytes` at which the governor clears back-pressure (new package loads admitted again). Must be in (0, 1) and strictly less than `highWaterFraction`; the gap is the hysteresis band that prevents flap. */
   lowWaterFraction: number;
   /** Polling cadence for the RSS sampler, in milliseconds. */
   checkIntervalMs: number;
   /** When false, the governor samples and emits metrics but never rejects: a monitoring-only rollout. */
   backpressureEnabled: boolean;
   /** How long back-pressure on native memory, with nothing in flight and RSS not falling, lasts before readiness fails. `0` turns the stuck rule off. */
   stuckReadinessAfterMs: number;
   /** How long readiness fails on a stuck governor before the process exits. `0` keeps it running, unready. */
   stuckExitAfterMs: number;
}

/**
 * How long a shutdown waits for the materialization runs in this process:
 * to finish on their own (`shutdown.runDrainSeconds`), then, once
 * interrupted, to unwind (`shutdown.runCancelSeconds`).
 */
export function runShutdownWaits(): { drainMs: number; cancelMs: number } {
   return {
      drainMs: settings.get("shutdown.runDrainSeconds") * 1000,
      cancelMs: settings.get("shutdown.runCancelSeconds") * 1000,
   };
}

/**
 * Memory-governor settings, or `null` when `memory.maxBytes` is `0` (its
 * default). The fractions and interval are read only with a ceiling set, so a
 * bad one fails then rather than while the governor is off.
 */
export const getMemoryGovernorConfig = (): MemoryGovernorConfig | null => {
   const maxMemoryBytes = settings.get("memory.maxBytes");
   if (maxMemoryBytes === 0) {
      return null;
   }

   const highWaterFraction = settings.get("memory.highWaterFraction");
   const lowWaterFraction = settings.get("memory.lowWaterFraction");
   const checkIntervalMs = settings.get("memory.checkIntervalMs");
   const backpressureEnabled = settings.get("memory.backpressureEnabled");
   const stuckReadinessAfterMs = settings.get("memory.stuckReadinessAfterMs");
   const stuckExitAfterMs = settings.get("memory.stuckExitAfterMs");

   // The one rule across settings here; each value's own range is its type's.
   if (lowWaterFraction >= highWaterFraction) {
      throw new Error(
         `PUBLISHER_MEMORY_LOW_WATER_FRACTION (${lowWaterFraction}) must be strictly less than PUBLISHER_MEMORY_HIGH_WATER_FRACTION (${highWaterFraction})`,
      );
   }

   return {
      maxMemoryBytes,
      highWaterFraction,
      lowWaterFraction,
      checkIntervalMs,
      backpressureEnabled,
      stuckReadinessAfterMs,
      stuckExitAfterMs,
   };
};

/**
 * Whether the operator opted out with `off`, as distinct from never setting
 * the variable: both mean "no limit", but only the unset case deserves the
 * startup warning about unbounded instances.
 */
export const isDuckDBMemoryLimitDisabled = (): boolean =>
   settings.get("duckdb.memoryLimit")?.toLowerCase() === "off";

/** Where the memory ceiling a derived DuckDB `memory_limit` splits came from. */
export type MemoryCeilingSource = "memory.maxBytes" | "cgroup" | "host";

/** The smallest `memory_limit` the server derives: below it a sandbox's own reads fail. */
export const MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES = 128 * 1024 * 1024;

/**
 * The share of the memory ceiling every DuckDB instance together may hold. Half,
 * because `memory_limit` bounds only what DuckDB holds: its allocator keeps freed
 * memory past it, and the JavaScript heap and thread stacks share the process.
 */
export const DUCKDB_MEMORY_BUDGET_FRACTION = 0.5;

/**
 * A cgroup memory limit in bytes, from the text of v2 `memory.max` or v1
 * `memory.limit_in_bytes`; undefined for none (v2 `max`, v1's page-rounded
 * `LONG_MAX`, anything at or above the host's memory) or text that is not one.
 */
export function cgroupMemoryLimit(
   text: string | undefined,
   hostBytes: number,
): number | undefined {
   const value = Number(text?.trim());
   return Number.isSafeInteger(value) && value > 0 && value < hostBytes
      ? value
      : undefined;
}

let containerCeiling: {
   bytes: number;
   source: "cgroup" | "host";
} | null = null;

/**
 * The memory files that may bound this process: its own cgroup's and each
 * ancestor's, from `/proc/self/cgroup` (`0::/path` on v2; the line whose
 * controllers include `memory` on v1), and the mount root's, which is the
 * process's own cgroup inside a container's cgroup namespace. A process
 * outside a namespace under a limit (a systemd unit with `MemoryMax`, a
 * worker in a parent's slice) is bounded by its own cgroup, which the root
 * does not show. Pure.
 */
export function cgroupMemoryFiles(procSelfCgroup: string): string[] {
   const files = new Set<string>([
      "/sys/fs/cgroup/memory.max",
      "/sys/fs/cgroup/memory/memory.limit_in_bytes",
   ]);
   for (const line of procSelfCgroup.split("\n")) {
      const match = /^\d+:([^:]*):(\/.*)$/.exec(line.trim());
      if (!match) continue;
      const [, controllers, cgroupPath] = match;
      const [root, file] =
         controllers === ""
            ? ["/sys/fs/cgroup", "memory.max"]
            : controllers.split(",").includes("memory")
              ? ["/sys/fs/cgroup/memory", "memory.limit_in_bytes"]
              : [undefined, undefined];
      if (!root || !file) continue;
      // The cgroup and each ancestor up to the root: the tightest one binds.
      for (
         let dir = path.posix.join(root, cgroupPath);
         dir.startsWith(root);
         dir = path.posix.dirname(dir)
      ) {
         files.add(path.posix.join(dir, file));
         if (dir === root) break;
      }
   }
   return [...files];
}

/**
 * The tightest cgroup memory limit among `files` (read with `read`, which
 * answers undefined for a file it cannot read); undefined when none binds.
 */
export function tightestCgroupMemoryLimit(
   files: readonly string[],
   read: (file: string) => string | undefined,
   hostBytes: number,
): number | undefined {
   let tightest: number | undefined;
   for (const file of files) {
      const limit = cgroupMemoryLimit(read(file), hostBytes);
      if (limit !== undefined && (tightest === undefined || limit < tightest)) {
         tightest = limit;
      }
   }
   return tightest;
}

/** The tightest cgroup memory limit on this process (v2, else v1), else the host's memory; read once a process. */
function containerMemoryCeiling(): {
   bytes: number;
   source: "cgroup" | "host";
} {
   if (containerCeiling) return containerCeiling;
   const host = os.totalmem();
   const read = (file: string): string | undefined => {
      try {
         return fs.readFileSync(file, "utf8");
      } catch {
         // Not this cgroup version, not this path, or not Linux.
         return undefined;
      }
   };
   const limit = tightestCgroupMemoryLimit(
      cgroupMemoryFiles(read("/proc/self/cgroup") ?? ""),
      read,
      host,
   );
   containerCeiling =
      limit !== undefined
         ? { bytes: limit, source: "cgroup" }
         : { bytes: host, source: "host" };
   return containerCeiling;
}

/**
 * The memory DuckDB itself detects for an instance with no `memory_limit`
 * (the tightest cgroup limit, else the host's memory), whatever
 * `memory.maxBytes` says: what an instance under `off` sizes its 80% from.
 */
export function detectedMemoryBytes(): number {
   return containerMemoryCeiling().bytes;
}

/**
 * The memory the container allows this process, whatever `memory.maxBytes`
 * says: the tightest cgroup limit, else the host's memory (`/status`
 * `resourceUsage.memory.limitBytes`).
 */
export function containerMemoryLimit(): {
   bytes: number;
   source: "cgroup" | "host";
} {
   return containerMemoryCeiling();
}

/**
 * The memory the process may use: `memory.maxBytes` when set (the governor's
 * ceiling), else the container's cgroup limit, else the host's memory.
 */
export function memoryCeiling(): {
   bytes: number;
   source: MemoryCeilingSource;
} {
   const max = settings.get("memory.maxBytes");
   return max > 0
      ? { bytes: max, source: "memory.maxBytes" }
      : containerMemoryCeiling();
}

/**
 * The `memory_limit`, in bytes, each DuckDB instance gets when the operator
 * sets none: {@link DUCKDB_MEMORY_BUDGET_FRACTION} of `ceilingBytes` split
 * across `instances`, never below {@link MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES}.
 */
export function deriveDuckDBMemoryLimitBytes(
   ceilingBytes: number,
   instances: number,
): number {
   return Math.max(
      MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES,
      Math.floor(
         (ceilingBytes * DUCKDB_MEMORY_BUDGET_FRACTION) /
            Math.max(1, instances),
      ),
   );
}

/** Bytes as a DuckDB size in whole MiB (`256MiB`), rounding down. */
function mebibytes(bytes: number): string {
   return `${Math.floor(bytes / (1024 * 1024))}MiB`;
}

/** The most memory compiled models may take when the operator sets no limit. */
const MAX_DERIVED_MODEL_CACHE_BYTES = 1024 * 1024 * 1024;

/**
 * The memory for compiled models, in bytes: the operator's
 * `packageLoad.modelCacheMaxBytes`, or, unset, a quarter of the memory ceiling,
 * at most {@link MAX_DERIVED_MODEL_CACHE_BYTES}. It needs no smallest value: a
 * model in use never leaves memory, so one larger than this is still read.
 */
export const getModelCacheMaxBytes = (): number =>
   settings.get("packageLoad.modelCacheMaxBytes") ??
   Math.min(
      MAX_DERIVED_MODEL_CACHE_BYTES,
      Math.floor(memoryCeiling().bytes / 4),
   );

/** Where every DuckDB instance's `memory_limit` comes from. */
export type DuckDBMemoryLimitSource = "configured" | "derived" | "off";

export const duckDBMemoryLimitSource = (): DuckDBMemoryLimitSource => {
   const raw = settings.get("duckdb.memoryLimit");
   if (raw === undefined) return "derived";
   return raw.toLowerCase() === "off" ? "off" : "configured";
};

/**
 * DuckDB `memory_limit` for every Publisher-owned DuckDB session and instance,
 * as a FLAT value (`'1GB'`): the operator's own, or, unset, one derived from
 * the memory ceiling ({@link deriveDuckDBMemoryLimitBytes}); undefined under
 * `off`, which leaves DuckDB's per-instance default. DuckDB sizes that default
 * per INSTANCE, so N instances overcommit N-fold. See docs/configuration.md.
 */
export const getDuckDBMemoryLimit = (): string | undefined => {
   const raw = settings.get("duckdb.memoryLimit");
   if (raw === undefined) {
      return mebibytes(
         deriveDuckDBMemoryLimitBytes(
            memoryCeiling().bytes,
            settings.get("duckdb.memoryBudgetInstances"),
         ),
      );
   }
   return raw.toLowerCase() === "off" ? undefined : raw;
};

/** The operator's own `duckdb.memoryLimit`; undefined when unset (derived) or `off`. */
export const getConfiguredDuckDBMemoryLimit = (): string | undefined =>
   duckDBMemoryLimitSource() === "configured"
      ? settings.get("duckdb.memoryLimit")
      : undefined;

/**
 * Threads each Publisher-owned DuckDB instance starts with, unless its
 * connection sets its own `threads`, as DuckDB's option string; undefined
 * under `off`, which leaves DuckDB's one-thread-per-core default. A default,
 * not opt-in like the memory limit: DuckDB sizes its pool per INSTANCE, so N
 * instances start N pools of one thread per core, and enough of them exhaust
 * the process's threads and abort it. See docs/configuration.md.
 */
export const getDuckDBThreads = (): string | undefined => {
   const raw = settings.get("duckdb.threads");
   return raw.toLowerCase() === "off" ? undefined : raw;
};

/**
 * The `storage_compatibility_version` every DuckDB instance Publisher opens
 * writes its files in, publisher.db and each Malloy-built instance alike, so
 * that a rollback to the Publisher release before DuckDB 2.0 (DuckDB 1.5, which reads storage
 * versions up to v1.5) can still open them. DuckDB 2.0's own default,
 * `latest`, writes a format 1.5 cannot read. A file a new instance ATTACHes
 * inherits it; a DuckLake catalog kept in a DuckDB file does not, and nor
 * does SQL that names its own `STORAGE_VERSION`.
 */
// TODO(duckdb-2.0): a release after the one that moves to DuckDB 2.0, raise the
// pin to a fixed 2.0 version, the oldest release to roll back to. Not `latest`:
// it follows the engine, so the next DuckDB bump could write files that release
// cannot open.
export const DUCKDB_STORAGE_COMPATIBILITY_VERSION = "v1.5.0";

/**
 * The DuckDB optimizers every instance that reads data runs without.
 *
 * `type_pushdown` (new in DuckDB 2.0) moves a cast into the CSV reader, so the
 * cast reads the file's text and not the column's typed value: a timestamp
 * column cast to a date fails, and a date cast to text keeps the file's
 * spelling (duckdb#28130, duckdb#29551). DuckDB 1.5 cast the typed value.
 */
// TODO(duckdb-2.0): drop `type_pushdown` once DuckDB casts the typed value
// again; duckdb_disabled_optimizers.spec.ts fails when it does.
export const DUCKDB_DISABLED_OPTIMIZERS: readonly string[] = ["type_pushdown"];

/**
 * `disabled_optimizers` holds one list, which each `SET` replaces: `current`
 * with every {@link DUCKDB_DISABLED_OPTIMIZERS} it lacks added.
 */
export function withDisabledOptimizers(current = ""): string {
   const names = current
      .split(",")
      .map((name) => name.trim().toLowerCase())
      .filter((name) => name !== "");
   return [...new Set([...names, ...DUCKDB_DISABLED_OPTIMIZERS])].join(",");
}

/**
 * DuckDB 2.0's own options for what DuckDB 1.5 did: `~` and `!~` match the
 * whole text, a division by zero with `//`, `%`, `mod()` or `divide()`
 * answers null, and `x -> x + 1` is a lambda. Every instance that runs a
 * package's SQL opens with them, and a connection's own `SET` wins. A
 * MotherDuck connection that refuses one opens without it, and then refuses
 * SQL that uses `~` or `!~` (duckdb_instance_sharing.ts).
 */
// TODO(duckdb-2.x): DuckDB marks all three deprecated. Before taking a DuckDB
// that drops one, a release must refuse the old form its package warning names
// (model/duckdb_old_sql.ts); duckdb_1_5_sql_options.spec.ts fails when one is gone.
export const DUCKDB_1_5_SQL_OPTIONS = {
   regex_match_operator_semantics: "full",
   error_on_division_by_zero: "false",
   lambda_syntax: "ENABLE_SINGLE_ARROW",
} as const;

/**
 * `options` with `async_threads` following the instance's `threads` when the
 * connection set neither: DuckDB 2.0 starts a pool of async I/O threads per
 * instance beside its worker pool, four per CPU by default (72 on an
 * 18-core host, duckdb#27750), which `duckdb.threads` would otherwise not
 * bound. Unchanged when `threads` is unset (`duckdb.threads` off).
 */
export function withAsyncThreadsCap(
   options: Record<string, string>,
): Record<string, string> {
   if (
      options["async_threads"] === undefined &&
      options["threads"] !== undefined
   ) {
      options["async_threads"] = String(options["threads"]);
   }
   return options;
}

/**
 * `PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION` as given; undefined for the
 * derived default, which destination_sessions.ts computes from the native
 * pool. See docs/configuration.md.
 */
export const getDuckDBSessionsPerDestination = (): number | undefined =>
   settings.get("duckdb.sessionsPerDestination");

/**
 * `memory_limit` of a storage destination's DuckDB instance: its own setting,
 * else the operator's `duckdb.memoryLimit` ({@link getDuckDBMemoryLimit}), else,
 * when that is derived, the whole DuckDB budget (half the memory ceiling).
 * Undefined only under `off` with no destination value.
 */
export const getDuckDBDestinationMemoryLimit = (): string | undefined => {
   const own = settings.get("duckdb.destinationMemoryLimit");
   if (own !== undefined) return own;
   // A derived per-instance share is sized for a sandbox; a destination serves
   // and builds stored tables, so it may hold the whole DuckDB budget.
   return duckDBMemoryLimitSource() === "derived"
      ? mebibytes(
           Math.max(
              MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES,
              Math.floor(memoryCeiling().bytes * DUCKDB_MEMORY_BUDGET_FRACTION),
           ),
        )
      : getDuckDBMemoryLimit();
};

/**
 * Threads of a storage destination's DuckDB instance, as DuckDB's option
 * string; undefined when unset, which keeps the pool the instance opened with
 * ({@link getDuckDBThreads}).
 */
export const getDuckDBDestinationThreads = (): string | undefined => {
   const threads = settings.get("duckdb.destinationThreads");
   return threads === undefined ? undefined : String(threads);
};

/**
 * `validate_external_file_cache` of a storage destination's DuckDB instance;
 * undefined leaves DuckDB's default.
 */
export const getDuckDBDestinationCacheValidation = ():
   | "VALIDATE_ALL"
   | "VALIDATE_REMOTE"
   | "NO_VALIDATION"
   | undefined => settings.get("duckdb.destinationCacheValidation");

/**
 * DuckDB's `allocator_bulk_deallocation_flush_threshold` for every Publisher-owned
 * session: a release of DuckDB memory larger than this is handed back to the
 * operating system at once. `memory_limit` bounds what DuckDB holds, not what its
 * allocator keeps after a free, and a one-thread session has no worker threads
 * to flush it, so without this the process grows past the limit statement by
 * statement. See docs/performance.md.
 */
export const getDuckDBBulkDeallocationFlushThreshold = (): string =>
   settings.get("duckdb.bulkDeallocationFlushThreshold");

/**
 * Bytes DuckLake buffers per column before flushing a Parquet row group
 * (`PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES`, e.g. `16MB`); unset issues
 * nothing on attach. Write memory scales with table WIDTH and sits outside
 * `memory_limit`; bytes rather than rows so one value suits narrow and wide
 * tables. See docs/configuration.md.
 */
export const getDuckLakeRowGroupSizeBytes = (): string | undefined =>
   settings.get("ducklake.rowGroupSizeBytes");

/**
 * Bound on how large a Parquet file DuckLake writes before rotating to the next
 * one (`PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES`, e.g. `256MB`). Unset leaves
 * DuckLake's own default and issues nothing at all on attach.
 *
 * Writing to object storage keeps a file's bytes resident until it completes,
 * outside `memory_limit`, so peak memory tracks FILE size. A separate term from
 * {@link getDuckLakeRowGroupSizeBytes}, which bounds the buffer within a file.
 * Want the largest value that clears the memory ceiling; see
 * docs/configuration.md.
 */
export const getDuckLakeTargetFileSizeBytes = (): string | undefined =>
   settings.get("ducklake.targetFileSizeBytes");

/**
 * Directory DuckDB spills to. A materialization build overrides this with its
 * own disposable working directory; every other session and instance uses this.
 *
 * No `off` sentinel, unlike {@link getDuckDBMemoryLimit}: a directory named
 * `off` is a legal path, and unset already means "DuckDB's default".
 */
export const getDuckDBTempDirectory = (): string | undefined =>
   settings.get("duckdb.tempDirectory");

/**
 * The byte sizes DuckDB itself accepts (probed against v1.5.5): the 1000^i and
 * 1024^i units up to TB/TiB, with `K`/`M`/`G`/`T` as short forms of `KB`..`TB`,
 * and no bare byte count. Only ASCII whitespace may separate the amount from the
 * unit: DuckDB rejects a non-breaking space, which `\s` would let through, and
 * session setup would then leave the setting at DuckDB's default. Shared by every size setting
 * because a validator narrower than the engine fails the pod on a value DuckDB
 * would take. Zero is rejected: DuckDB stores `0MB`, and no setting here has a
 * sensible zero.
 */
const DUCKDB_BYTE_SIZE =
   /^(?!0+(\.0+)?[ \t\n\v\f\r]*[A-Za-z])(?<amount>\d+(\.\d+)?)[ \t\n\v\f\r]*(?<unit>B|K|KB|KIB|M|MB|MIB|G|GB|GIB|T|TB|TIB)$/i;

/** A size {@link DUCKDB_BYTE_SIZE} accepts, in bytes: `GB` is 1000^3 and `GiB` 1024^3, as DuckDB reads them. */
export function duckDBByteSize(size: string): number {
   const groups = DUCKDB_BYTE_SIZE.exec(size.trim())?.groups;
   if (!groups) throw new Error(`Not a DuckDB size: "${size}"`);
   const unit = groups.unit.toUpperCase();
   return (
      Number(groups.amount) *
      (unit.includes("I") ? 1024 : 1000) ** "BKMGT".indexOf(unit[0])
   );
}

/**
 * Validate the DuckDB resource settings at boot, and create the spill
 * directory. Otherwise a typo surfaces only on the first DuckDB session, after
 * the health probes (which never touch DuckDB) report ready. The directory is
 * created because `SET temp_directory` accepts a missing path and fails only
 * at the first spill, without naming the variable.
 */
export function assertDuckDBResourceConfig(): void {
   const memoryLimit = getDuckDBMemoryLimit();
   if (memoryLimit !== undefined && !DUCKDB_BYTE_SIZE.test(memoryLimit)) {
      throw new Error(
         `Invalid value for PUBLISHER_DUCKDB_MEMORY_LIMIT: expected a size like ` +
            `"1GB" or "512MB" (or "off" to disable), got "${memoryLimit}"`,
      );
   }
   const destinationMemoryLimit = settings.get("duckdb.destinationMemoryLimit");
   if (
      destinationMemoryLimit !== undefined &&
      !DUCKDB_BYTE_SIZE.test(destinationMemoryLimit)
   ) {
      throw new Error(
         `Invalid value for PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: expected a ` +
            `size like "2GB" or "1536MB", got "${destinationMemoryLimit}"`,
      );
   }
   for (const [key, variable] of [
      ["admin.memoryLimit", "PUBLISHER_ADMIN_MEMORY_LIMIT"],
      ["admin.maxTempDirectorySize", "PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE"],
      [
         "duckdb.bulkDeallocationFlushThreshold",
         "PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD",
      ],
   ] as const) {
      const size = settings.get(key);
      if (!DUCKDB_BYTE_SIZE.test(size)) {
         throw new Error(
            `Invalid value for ${variable}: expected a size like "1.5GB" or ` +
               `"6GiB", got "${size}"`,
         );
      }
   }
   const rowGroupSizeBytes = getDuckLakeRowGroupSizeBytes();
   if (
      rowGroupSizeBytes !== undefined &&
      !DUCKDB_BYTE_SIZE.test(rowGroupSizeBytes)
   ) {
      throw new Error(
         `Invalid value for PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES: expected a ` +
            `size like "16MB", got "${rowGroupSizeBytes}"`,
      );
   }
   const targetFileSizeBytes = getDuckLakeTargetFileSizeBytes();
   if (
      targetFileSizeBytes !== undefined &&
      !DUCKDB_BYTE_SIZE.test(targetFileSizeBytes)
   ) {
      throw new Error(
         `Invalid value for PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES: expected a ` +
            `size like "256MB", got "${targetFileSizeBytes}"`,
      );
   }
   const threads = settings.get("duckdb.threads");
   if (threads.toLowerCase() !== "off" && !/^[1-9]\d{0,3}$/.test(threads)) {
      throw new Error(
         `Invalid value for PUBLISHER_DUCKDB_THREADS: expected a thread count ` +
            `like "4", or "off" for DuckDB's one-per-core default, got "${threads}"`,
      );
   }
   const tempDirectory = getDuckDBTempDirectory();
   if (tempDirectory !== undefined) {
      try {
         mkdirSync(tempDirectory, { recursive: true });
         // mkdir succeeds on an existing directory whatever its permissions
         // (a volume mounted with the wrong owner), so check writability too.
         accessSync(tempDirectory, fsConstants.W_OK);
      } catch (error) {
         const detail = error instanceof Error ? error.message : String(error);
         throw new Error(
            `Cannot use PUBLISHER_DUCKDB_TEMP_DIRECTORY "${tempDirectory}": ` +
               `${detail}`,
         );
      }
   }
}

/**
 * Settings for the optional embedding provider behind semantic
 * `get_context` retrieval. See {@link getEmbeddingConfig}.
 */
export interface EmbeddingConfig {
   /** Bearer token sent to the embedding endpoint. */
   apiKey: string;
   /** Embedding model name, e.g. "text-embedding-3-small". */
   model: string;
   /** Base URL of an OpenAI-compatible API (no trailing slash). */
   baseUrl: string;
   /**
    * Optional `dimensions` request parameter. Omitted from requests when
    * unset; the vector length then comes from the provider's response.
    */
   dimensions?: number;
   /**
    * Cosine-similarity floor a match must clear to be returned at all.
    * See {@link DEFAULT_EMBEDDING_MIN_SIMILARITY}.
    */
   minSimilarity: number;
   /** Which provider the settings came from; absent means openai-compatible. */
   provider?: ProviderName;
   /** Put before a search query / before indexed text. Default ''. */
   queryPrefix?: string;
   documentPrefix?: string;
   /** Extra request headers, from a credential file; never replace the client's own. */
   headers?: Record<string, string>;
}

const DEFAULT_EMBEDDING_MODEL = "text-embedding-3-small";
const DEFAULT_EMBEDDING_API_BASE = "https://api.openai.com/v1";

type EmbeddingFileKey =
   | "retrieval.embedding.model"
   | "retrieval.embedding.baseUrl"
   | "retrieval.embedding.dimensions";

/**
 * A `retrieval.embedding` key the file can give. With no `file`, because the
 * `retrieval` block was rejected, the file's value is set aside for a lower
 * source's, or the default, as it was before the registry: a block the server
 * refused must not choose where the embedding key is sent.
 */
function embeddingValue<K extends EmbeddingFileKey>(
   key: K,
   file: RetrievalEmbeddingConfig | undefined,
): SettingValue<K> | undefined {
   if (file !== undefined || settings.source(key).kind !== "file") {
      return settings.get(key);
   }
   const variable = settings
      .shadowed(key)
      .find((shadowed) => shadowed.source.kind !== "file");
   return variable?.value as SettingValue<K> | undefined;
}

/**
 * A Google or Vertex embedding key: from a flag, a current variable
 * (`PUBLISHER_RETRIEVAL_EMBEDDING_*`) or the file, never from `EMBEDDING_MODEL`,
 * `EMBEDDING_API_BASE` or `EMBEDDING_DIMENSIONS`. Those were only ever the
 * OpenAI-compatible provider's, and a leftover `EMBEDDING_API_BASE` would send
 * the Google key, and the text embedded, to that endpoint.
 */
function googleEmbeddingValue<K extends EmbeddingFileKey>(
   key: K,
): SettingValue<K> | undefined {
   if (!fromOldVariable(key)) return settings.get(key);
   const file = settings
      .shadowed(key)
      .find((shadowed) => shadowed.source.kind === "file");
   return file?.value as SettingValue<K> | undefined;
}

/**
 * Embedding-provider settings for semantic `get_context` retrieval, or `null`
 * when disabled (no `EMBEDDING_API_KEY` and no credential file), leaving
 * lexical ranking.
 *
 * An ambient key such as `OPENAI_API_KEY` is deliberately NOT read: this
 * sends entity names, `#(doc)` text and queries to the endpoint, and that
 * egress must not switch on because a common variable happens to be set.
 * Throws on malformed companion values rather than degrading silently.
 *
 * `file` (`retrieval.embedding`) wins over the matching `EMBEDDING_*`
 * variable. OpenAI-style providers only; see {@link getEmbeddingSettings}.
 */
export const getEmbeddingConfig = (
   file?: RetrievalEmbeddingConfig,
): EmbeddingConfig | null => {
   const provider = file?.provider;
   if (provider === "google" || provider === "vertex") return null;
   const envKey = settings.get("retrieval.embedding.apiKey");
   // Ollama serves without a key; for every other provider no key means the
   // feature is off, never an error. A credential file turns it on whatever
   // the file holds now: its key is read at each call.
   if (!envKey && provider !== "ollama" && !file?.credentialFile) {
      return null;
   }
   const apiKey = envKey || "ollama";

   // model, baseUrl and dimensions come from a flag, a variable or the file,
   // with one precedence; the provider's default applies when none gives one.
   // A rejected block's file values are set aside.
   const rawBase = embeddingValue("retrieval.embedding.baseUrl", file);
   const baseUrl = (
      rawBase ||
      (provider ? defaultOpenAiBaseUrl(provider) : undefined) ||
      DEFAULT_EMBEDDING_API_BASE
   ).replace(/\/+$/, "");
   try {
      new URL(baseUrl);
   } catch {
      throw new Error(
         `Invalid value for PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL: expected a URL, got "${rawBase}"`,
      );
   }

   const model =
      embeddingValue("retrieval.embedding.model", file) ||
      DEFAULT_EMBEDDING_MODEL;

   const dimensions = embeddingValue("retrieval.embedding.dimensions", file);

   return {
      apiKey,
      model,
      baseUrl,
      dimensions,
      minSimilarity: embeddingMinSimilarity(),
      ...(provider ? { provider } : {}),
      ...(file?.queryPrefix ? { queryPrefix: file.queryPrefix } : {}),
      ...(file?.documentPrefix ? { documentPrefix: file.documentPrefix } : {}),
   };
};

/**
 * The cosine floor. Its range, [0, 1), is refused rather than clamped: a floor
 * of 1 returns nothing and a negative one everything, and both look like a
 * broken index, not a bad setting.
 */
function embeddingMinSimilarity(): number {
   return settings.get("retrieval.embedding.minSimilarity");
}

/**
 * The embedding provider settings in force, for every provider, or `null`
 * when the feature is off. On iff the provider is named and has what it needs
 * (a key in `EMBEDDING_API_KEY`, or the provider is Ollama or Vertex, which
 * need none), or, with no provider named, `EMBEDDING_API_KEY` is set. A
 * credential file (`retrieval.embedding.credentialFile`) also turns it on: the
 * key it holds is read at each call, not here.
 */
export function getEmbeddingSettings(
   file?: RetrievalEmbeddingConfig,
): EmbeddingSettings | null {
   const queryPrefix = file?.queryPrefix ?? "";
   const documentPrefix = file?.documentPrefix ?? "";
   const provider = file?.provider;
   if (provider === "google" || provider === "vertex") {
      const apiKey = settings.get("retrieval.embedding.apiKey") || undefined;
      // Vertex authenticates with Application Default Credentials, so it has
      // no key for a credential file to hold.
      const credentialFile =
         provider === "google" ? file?.credentialFile : undefined;
      if (provider === "google" && !apiKey && !credentialFile) return null;
      const model = googleEmbeddingValue("retrieval.embedding.model");
      if (!model) return null;
      return {
         provider,
         model,
         dimensions: googleEmbeddingValue("retrieval.embedding.dimensions"),
         baseUrl: googleEmbeddingValue("retrieval.embedding.baseUrl"),
         projectId: file?.projectId,
         location: file?.location,
         // Vertex authenticates with Application Default Credentials.
         apiKey: provider === "google" ? apiKey : undefined,
         minSimilarity: embeddingMinSimilarity(),
         queryPrefix,
         documentPrefix,
         ...(credentialFile ? { credentialFile } : {}),
      };
   }
   const config = getEmbeddingConfig(file);
   if (!config) return null;
   const envKey = settings.get("retrieval.embedding.apiKey");
   const keyless = provider === "ollama" && !envKey;
   const credentialFile = file?.credentialFile;
   return {
      provider: config.provider ?? "openai-compatible",
      model: config.model,
      dimensions: config.dimensions,
      baseUrl: config.baseUrl,
      // With a credential file the configured key is only the fallback for a
      // file that names none.
      apiKey: credentialFile
         ? envKey || undefined
         : keyless
           ? undefined
           : config.apiKey,
      minSimilarity: config.minSimilarity,
      queryPrefix,
      documentPrefix,
      ...(credentialFile ? { credentialFile } : {}),
   };
}

/** A line for the startup log about the embedding settings. */
export interface StartupNotice {
   level: "info" | "warn";
   message: string;
}

const hostOf = (url: string): string => {
   try {
      return new URL(url).host;
   } catch {
      return "<invalid URL>";
   }
};

/**
 * What the startup log should say about the embedding settings that would
 * otherwise act silently:
 *
 * - a provider that needs a key is named but `EMBEDDING_API_KEY` is unset and
 *   no credential file is set, so semantic search is off.
 * - a variable or flag overrides a different value in the file, and a changed
 *   model or dimensions re-embeds every package.
 *
 * A base URL is shown as its host only: the URL can carry credentials.
 */
export function embeddingStartupNotices(
   file?: RetrievalEmbeddingConfig,
): StartupNotice[] {
   if (!file) return [];
   const notices: StartupNotice[] = [];
   const key = settings.get("retrieval.embedding.apiKey");
   const provider = file.provider;
   // A credential file turns semantic search on whatever it holds now, so
   // its key is not missing here.
   if (
      !key &&
      !file.credentialFile &&
      (provider === "openai" ||
         provider === "openai-compatible" ||
         provider === "google")
   ) {
      notices.push({
         level: "warn",
         message:
            `retrieval.embedding names provider "${provider}" but PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY is not set, so semantic search is off and get_context ranks lexically. ` +
            `Fix: set PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY in the server's environment.`,
      });
   }
   const reembeds =
      "Changing the model or its dimensions re-embeds every package.";
   const model = overriddenFileValue("retrieval.embedding.model");
   if (model) {
      notices.push({
         level: "info",
         message: `${model.by} "${model.value}" overrides retrieval.embedding.model "${model.file}" in publisher.config.json. ${reembeds}`,
      });
   }
   const dimensions = overriddenFileValue("retrieval.embedding.dimensions");
   if (dimensions) {
      notices.push({
         level: "info",
         message: `${dimensions.by} ${dimensions.value} overrides retrieval.embedding.dimensions ${dimensions.file} in publisher.config.json. ${reembeds}`,
      });
   }
   const base = overriddenFileValue("retrieval.embedding.baseUrl");
   if (
      base &&
      String(base.value).replace(/\/+$/, "") !==
         String(base.file).replace(/\/+$/, "")
   ) {
      notices.push({
         level: "info",
         message: `${base.by} (host "${hostOf(String(base.value))}") overrides retrieval.embedding.baseUrl (host "${hostOf(String(base.file))}") in publisher.config.json.`,
      });
   }
   return notices;
}

/**
 * The file's value of an embedding setting that a variable or flag overrides
 * with a different one, and the name that overrides it.
 */
function overriddenFileValue(
   key:
      | "retrieval.embedding.model"
      | "retrieval.embedding.dimensions"
      | "retrieval.embedding.baseUrl",
): { by: string; value: unknown; file: unknown } | undefined {
   const source = settings.source(key);
   if (source.kind !== "env" && source.kind !== "flag") return undefined;
   const file = settings
      .shadowed(key)
      .find((shadowed) => shadowed.source.kind === "file");
   const value = settings.get(key);
   if (!file || String(file.value) === String(value)) return undefined;
   return { by: source.name, value, file: file.value };
}

/**
 * The LLM settings in force, or `null` when every LLM feature is off. On iff
 * `retrieval.llm.provider` is set and either `LLM_API_KEY` is present or the
 * provider needs none (Ollama, Vertex), or a credential file
 * (`retrieval.llm.credentialFile`) holds it, read at each call. The key is a
 * variable, or in the file
 * one `${VAR}` reference, never a literal. An ambient `OPENAI_API_KEY`-style variable is not read,
 * for the reason {@link getEmbeddingConfig} gives.
 */
export function getLlmSettings(file?: RetrievalLlmConfig): LlmSettings | null {
   if (!file) return null;
   const apiKey = settings.get("retrieval.llm.apiKey") || undefined;
   const needsKey = file.provider !== "ollama" && file.provider !== "vertex";
   // Vertex has no key for a credential file to hold. Any other provider with
   // a credential file is on whatever the file holds now: its key is read at
   // each call.
   const credentialFile =
      file.provider === "vertex" ? undefined : file.credentialFile;
   if (needsKey && !apiKey && !credentialFile) return null;
   return {
      ...(credentialFile ? { credentialFile } : {}),
      provider: file.provider,
      model: file.model,
      baseUrl: file.baseUrl,
      projectId: file.projectId,
      location: file.location,
      apiKey,
      timeoutMs: file.timeoutMs,
      concurrency: file.concurrency,
      maxCallsPerSync: file.maxCallsPerSync,
      maxCallsPerRequest: file.maxCallsPerRequest,
   };
}

/**
 * Whether the operator has an LLM configured: the publisher.config.json
 * `retrieval.llm` block in force resolves to settings (see
 * {@link getLlmSettings}). Reads settings only, so package loading can ask it
 * without depending on the retrieval engine; retrieval's chat-model slot
 * (retrieval/llm/chat_model_slot.ts, `settings()`) answers the same question,
 * and a test may override it.
 */
export function operatorLlmConfigured(): boolean {
   return getLlmSettings(loadedRetrievalConfig()?.llm) !== null;
}

/**
 * Whether `search_database_schema` may send a connection's table and
 * column names to the configured embedding provider. Off unless set.
 *
 * A second switch on top of `EMBEDDING_API_KEY` because it authorises a
 * different disclosure: that key covers the operator's own model text, while
 * a warehouse's table and column names are the customer's. Off, schema search
 * ranks lexically with no network.
 */
export const schemaEmbeddingEnabled = (): boolean =>
   settings.get("retrieval.embedding.connectionSchemaIndexingEnabled");

/**
 * Tunables for the standalone {@link MaterializationScheduler}, which fires a
 * package's `materialization.schedule` cron when no control plane does. See
 * {@link getMaterializationSchedulerConfig}.
 */
export interface MaterializationSchedulerConfig {
   /** Cadence of the due-schedule sweep, in milliseconds. */
   tickIntervalMs: number;
   /**
    * Max packages fired per tick, a stampede guard. Not a setting: the
    * scheduler's own MAX_FIRES_PER_TICK unless a test sets it.
    */
   maxFiresPerTick?: number;
   /**
    * Most runs the scheduler's own fires hold in flight at once
    * (`materialization.schedulerMaxRuns`); `0` or unset: no cap.
    */
   maxRuns?: number;
}

/**
 * Standalone-scheduler settings, or `null` unless
 * `materialization.schedulerEnabled` is on. Throws on malformed input.
 *
 * **Never set it on an orchestrated worker.** It is the primary guard: a
 * control-plane-loaded package serving live has `manifestLocation === null`,
 * so the scheduler's per-package skip does not cover it, and only this flag
 * keeps it from double-driving the control plane.
 */
export const getMaterializationSchedulerConfig =
   (): MaterializationSchedulerConfig | null => {
      if (!settings.get("materialization.schedulerEnabled")) {
         return null;
      }
      return {
         tickIntervalMs: settings.get("materialization.schedulerIntervalMs"),
         maxRuns: settings.get("materialization.schedulerMaxRuns"),
      };
   };

/**
 * Row cap on ad-hoc connection SQL (`PUBLISHER_MAX_QUERY_ROWS`, default
 * {@link DEFAULT_MAX_QUERY_ROWS}). `0` disables it, leaving only the byte cap.
 * Like every getter here, throws on malformed input so a manifest typo fails
 * loudly instead of silently changing the bound.
 */
export const getMaxQueryRows = (): number => settings.get("query.maxRows");

/**
 * Byte cap on ad-hoc connection SQL responses from a `StreamingConnection`
 * (`PUBLISHER_MAX_RESPONSE_BYTES`, default {@link DEFAULT_MAX_RESPONSE_BYTES}).
 * `0` disables it, leaving only the row cap.
 */
export const getMaxResponseBytes = (): number =>
   settings.get("query.maxResponseBytes");

/**
 * Default row limit for a Malloy model query that carries no `LIMIT` of its
 * own (`PUBLISHER_DEFAULT_QUERY_ROW_LIMIT`, default
 * {@link DEFAULT_QUERY_ROW_LIMIT}). `0` is rejected: "return zero rows" would
 * silently break every report, and the operator likely meant
 * `PUBLISHER_MAX_QUERY_ROWS=0`.
 */
export const getDefaultQueryRowLimit = (): number =>
   settings.get("query.defaultRowLimit");

/**
 * Per-query wall-clock timeout in ms (`PUBLISHER_QUERY_TIMEOUT_MS`, default
 * {@link DEFAULT_QUERY_TIMEOUT_MS}). `0` disables it.
 */
export const getQueryTimeoutMs = (): number => settings.get("query.timeoutMs");

/**
 * Per-process inbound query concurrency cap
 * (`PUBLISHER_MAX_CONCURRENT_QUERIES`, default
 * {@link DEFAULT_MAX_CONCURRENT_QUERIES}). `0` disables it, for deployments
 * with concurrency control upstream.
 */
export const getMaxConcurrentQueries = (): number =>
   settings.get("query.maxConcurrent");

/**
 * The client application every Snowflake session reports
 * (`PUBLISHER_SNOWFLAKE_APPLICATION_NAME`), or undefined to leave each driver's
 * own. A variable only, as the ADBC driver shim reads it too. The registry's
 * type refuses a value snowflake-sdk would refuse, when the settings load, so
 * every startup path fails on it before any connection is built.
 */
export const getSnowflakeApplicationName = (): string | undefined =>
   settings.get("snowflake.applicationName");

/**
 * DuckDB extension-fetch policy. Governs whether Publisher's explicit extension
 * INSTALL step (see `installAndLoadExtension` in service/connections/connection.ts) may
 * reach the DuckDB extension network.
 */
export type ExtensionFetchPolicy = "on-demand" | "local-only";

/**
 * The DuckDB extension-fetch policy from `EXTENSION_FETCH_POLICY` (default
 * `on-demand`).
 *
 * - `on-demand`: `INSTALL` a missing extension on first use, fetching it from
 *   the extension network unless it is already on disk.
 * - `local-only`: never `INSTALL`, and disable DuckDB's implicit auto-install,
 *   so nothing reaches the network; an on-disk extension still auto-loads and
 *   a missing one is a loud error. For air-gapped / pinned-image deployments.
 *
 * Throws on an unrecognised value. server.ts calls it at boot so a typo fails
 * there rather than on the first DuckDB connection, possibly long after
 * `serving`; it is also read per connection, so no restart is needed.
 */
export const getExtensionFetchPolicy = (): ExtensionFetchPolicy =>
   settings.get("duckdb.extensionFetchPolicy");

export const ALLOW_DUCKDB_SETUP_SQL_ENV = "PUBLISHER_ALLOW_DUCKDB_SETUP_SQL";

/**
 * Whether environment-authored DuckDB connections may carry `setupSQL`. Off
 * unless set.
 *
 * `setupSQL` runs arbitrary DuckDB statements (`COPY ... TO` a host path,
 * `CREATE PERSISTENT SECRET` shared by every instance, community extensions)
 * from connection config, which Malloy's restricted mode never sees. Only for
 * deployments whose connection authors are trusted with the host.
 */
export const isDuckdbSetupSqlAllowed = (): boolean =>
   settings.get("allow.duckdbSetupSql");

/**
 * Where an `s3` connection may select `provider: credential_chain` — host-resolved
 * credentials rather than a configured key pair.
 */
export type S3CredentialChainPolicy = "any" | "destinations-only" | "off";

/** Who authored a connection config, which is what S3CredentialChainPolicy turns on. */
export type ConnectionOrigin = "connection" | "storage-destination";

/**
 * Resolve the S3 credential-chain policy from `S3_CREDENTIAL_CHAIN_POLICY`; falls
 * back to `any` when unset or empty.
 *
 * `credential_chain` makes DuckDB act as the HOST (an EKS pod's IRSA role, an
 * EC2 instance profile). Connection create/test endpoints take an arbitrary
 * body, so whoever reaches them can lend the host's identity to any bucket
 * its role permits; this lets a deployment fronted by its own authorization
 * say so.
 *
 * - `any` (default): any `s3` connection may name it.
 * - `destinations-only`: allowed on an operator-configured
 *   `storageDestinations` entry, refused on an author-supplied connection.
 * - `off`: refused everywhere.
 *
 * Throws on an unrecognised value rather than choosing the permissive option.
 */
export const getS3CredentialChainPolicy = (): S3CredentialChainPolicy =>
   settings.get("allow.s3CredentialChain");

/**
 * The Azure counterpart of {@link getS3CredentialChainPolicy}, from
 * `allow.azureCredentialChain`: where a DuckLake catalog's Azure storage may
 * sign as the host's own identity (an AKS pod's workload identity).
 */
export const getAzureCredentialChainPolicy = (): S3CredentialChainPolicy =>
   settings.get("allow.azureCredentialChain");

/**
 * Which origins may read a cross-origin response from the MCP endpoint, from
 * `MCP_CORS_ORIGINS` (comma-separated; `*` allows any).
 *
 * Returns the value for `cors`'s `origin` option. The default, `false`, sends
 * no `Access-Control-Allow-Origin`: the safe choice for an unauthenticated
 * endpoint that can read whatever the models connect to.
 */
export const getMcpCorsOrigins = (): string[] | boolean | string => {
   const origins = settings.get("mcp.corsOrigins");
   if (origins.length === 1 && origins[0] === "*") return "*";
   // A value that parses to nothing (`","`) is a typo: deny, never allow all.
   return origins.length > 0 ? origins : false;
};

/**
 * Whether the publisher attaches per-query metadata at all, from
 * `PUBLISHER_QUERY_METADATA` (default `off`).
 *
 * Off by default because it touches EVERY statement: without a native tag
 * facility the bag rides as a leading SQL comment, visible in query logs. And
 * Malloy THROWS on a bag it cannot render, so if the contract mirrored in
 * `service/connections/query_metadata.ts` drifts from upstream, queries fail; a
 * deployment should opt in deliberately. Case-insensitive; throws on an
 * unrecognized value.
 */
export type QueryMetadataMode = "on" | "off";

export const getQueryMetadataMode = (): QueryMetadataMode =>
   settings.get("query.metadataEnabled") ? "on" : "off";

function substituteEnvVars(value: string): string {
   const envVarPattern = /\$\{([A-Z_][A-Z0-9_]*)\}/g;

   return value.replace(envVarPattern, (_match, varName) => {
      const envValue = referencedVariable(varName);

      if (envValue !== undefined) {
         return envValue;
      }

      throw new Error(
         `Environment variable '\${${varName}}' is not set in configuration file`,
      );
   });
}

function processConfigValue(value: unknown): unknown {
   if (typeof value === "string") {
      return substituteEnvVars(value);
   }

   if (Array.isArray(value)) {
      return value.map((item) => processConfigValue(item));
   }

   if (value !== null && typeof value === "object") {
      const result: Record<string, unknown> = {};
      for (const [key, val] of Object.entries(value)) {
         result[key] = processConfigValue(val);
      }
      return result;
   }

   return value;
}

/**
 * Absolute directory that a relative package `location` is resolved against:
 * the one holding the active config file.
 *
 * Null when there is nothing sensible to anchor to: no config, the bundled
 * default (inside node_modules), or a `--config` naming a directory.
 */
export const getPublisherConfigDir = (serverRoot: string): string | null => {
   const resolved = resolvePublisherConfigPath(serverRoot);
   if (!resolved || resolved.isBundledDefault) {
      return null;
   }
   try {
      if (!fs.statSync(resolved.path).isFile()) {
         return null;
      }
   } catch {
      return null;
   }
   // `--config` may be relative; a relative anchor would follow the reader's cwd.
   return path.resolve(path.dirname(resolved.path));
};

/**
 * Which of the server's APIs this process may run: its `role` (`serve` and
 * `build` run the main API, and the environments it serves, `admin` only the
 * admin API) and `adminApiEnabled` (the admin API, when its port is set, `true`
 * by default). `declaresEnvironments` is whether the config lists any.
 *
 * Each is a top-level setting (registry/server.ts): its key in the file,
 * `PUBLISHER_ROLE` / `PUBLISHER_ADMIN_API_ENABLED`, or `--role` /
 * `--[no-]admin-api-enabled`, with the flag over the variable over the file. A
 * config that cannot be read contributes nothing: the main server reports that
 * file's error itself, on /status.
 */
export type ServerApiSettings = {
   role: SettingValue<"role">;
   adminApiEnabled: boolean;
   declaresEnvironments: boolean;
};

export const getServerApiSettings = (): ServerApiSettings => {
   const environments = settings.get("environments");
   return {
      role: settings.get("role"),
      adminApiEnabled: settings.get("adminApiEnabled"),
      declaresEnvironments:
         Array.isArray(environments) && environments.length > 0,
   };
};

/**
 * The `publisher.config.json` path that was looked for and not found, or null
 * whenever a config did resolve. `explicit` says the path came from `--config`.
 *
 * For a caller running ONCE at boot to explain an empty environment list;
 * `getPublisherConfig` runs per read, so it does not log this. It does log a
 * missing `--config` (flagged `explicit` here), so don't log that twice.
 */
export const getUnresolvedPublisherConfigPath = (
   serverRoot: string,
): { path: string; explicit: boolean } | null => {
   if (resolvePublisherConfigPath(serverRoot)) {
      return null;
   }
   const explicitPath = settings.get("config");
   if (explicitPath) {
      return { path: explicitPath, explicit: true };
   }
   return {
      path: path.join(serverRoot, PUBLISHER_CONFIG_NAME),
      explicit: false,
   };
};

export const getPublisherConfig = (serverRoot: string): PublisherConfig => {
   const resolved = resolvePublisherConfigPath(serverRoot);
   if (!resolved) {
      const explicitPath = settings.get("config");
      if (explicitPath) {
         // A typo in --config must not boot silently with no environments.
         logger.error(
            `--config path not found: ${explicitPath}. Using default empty config.`,
         );
      }
      // With no file, the retrieval block can still come from flags and
      // variables.
      const retrieval = retrievalInForce(undefined);
      return { ...(retrieval ? { retrieval } : {}), environments: [] };
   }
   const publisherConfigPath = resolved.path;
   if (resolved.isBundledDefault) {
      logger.info(
         `No publisher.config.json found at ${path.join(serverRoot, PUBLISHER_CONFIG_NAME)}; falling back to bundled DuckDB-only default. Pass --config <path> or place a config in the server root to override.`,
      );
   }

   let rawConfig: unknown;
   try {
      const fileContent = fs.readFileSync(publisherConfigPath, "utf8");
      rawConfig = JSON.parse(fileContent);
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      // Raised, not absorbed into an empty config: that would boot a server
      // reporting "serving" with nothing loaded and the reason only in the
      // log. Callers that can carry on without a config catch it.
      throw new Error(`Failed to parse ${publisherConfigPath}: ${message}`);
   }

   const processedConfig = processConfigValue(rawConfig);

   // The deprecated top-level `projects` key is still accepted, with a
   // warning, so an old config does not silently parse as empty.
   if (
      processedConfig &&
      typeof processedConfig === "object" &&
      !("environments" in processedConfig) &&
      "projects" in processedConfig
   ) {
      // Counted at startup as `config:projects` (server.ts).
      noteDeprecated("config:projects", {
         count: 0,
         vars: { file: PUBLISHER_CONFIG_NAME },
      });
      (processedConfig as Record<string, unknown>).environments = (
         processedConfig as Record<string, unknown>
      ).projects;
   }

   if (
      processedConfig &&
      typeof processedConfig === "object" &&
      "environments" in processedConfig &&
      processedConfig.environments &&
      typeof processedConfig.environments === "object" &&
      !Array.isArray(processedConfig.environments)
   ) {
      logger.error(
         `Invalid ${PUBLISHER_CONFIG_NAME}: the "environments" field must be a JSON array. Using default empty config.`,
      );
      return { environments: [] };
   }

   let environments: unknown[] = [];
   if (
      processedConfig &&
      typeof processedConfig === "object" &&
      "environments" in processedConfig &&
      Array.isArray((processedConfig as { environments: unknown }).environments)
   ) {
      environments = (processedConfig as { environments: unknown[] })
         .environments;
   }

   const instanceTheme = sanitizeTheme(
      processedConfig &&
         typeof processedConfig === "object" &&
         "theme" in processedConfig
         ? (processedConfig as { theme: unknown }).theme
         : undefined,
      "publisher.config.json",
   );

   const retrieval = retrievalInForce(
      processedConfig && typeof processedConfig === "object"
         ? (processedConfig as { retrieval?: unknown }).retrieval
         : undefined,
   );

   return {
      ...(instanceTheme ? { theme: instanceTheme } : {}),
      ...(retrieval ? { retrieval } : {}),
      environments,
   } as PublisherConfig;
};

/**
 * The Console's model page, {@link ModelPageMode}: `PUBLISHER_MODEL_PAGE`, or
 * `explorer` when unset.
 */
export const getModelPageMode = (): ModelPageMode => settings.get("modelPage");

/**
 * The server's {@link VersionPromotionMode}: `PUBLISHER_VERSION_PROMOTION` when
 * set, otherwise `versionPromotion` in publisher.config.json, otherwise
 * `on-publish`.
 */
export const getVersionPromotionMode = (): VersionPromotionMode =>
   settings.get("versionPromotion");

/** The `retrieval` block's leaves that the block's parser reads; not its secrets. */
const RETRIEVAL_LEAVES = REGISTRY.filter(
   (entry) =>
      entry.key.startsWith("retrieval.") &&
      entry.kind !== "structured" &&
      !entry.secret,
);

/** Whether a setting's value came from one of today's variables, not its derived one. */
function fromOldVariable(key: SettingKey): boolean {
   const source = settings.source(key);
   return (
      source.kind === "env" &&
      (REGISTRY.find((entry) => entry.key === key)?.aliases.env ?? []).includes(
         source.name,
      )
   );
}

/** The leaves a Google or Vertex embedding provider takes from the file or a current name only. */
const OPENAI_COMPATIBLE_LEAVES: readonly string[] = [
   "retrieval.embedding.model",
   "retrieval.embedding.baseUrl",
   "retrieval.embedding.dimensions",
];

/**
 * The `retrieval` block as one object from every source: the file's block,
 * with each leaf a flag or variable gives laid over it, by the one precedence.
 * A leaf that is null in the file is unset, as for every setting. A Google or
 * Vertex embedding provider takes no leaf from `EMBEDDING_MODEL`,
 * `EMBEDDING_API_BASE` or `EMBEDDING_DIMENSIONS` (see
 * {@link googleEmbeddingValue}); those are returned as `ignored`. A section
 * left empty, and a block left empty, are absent, so the example config's
 * block of unset leaves is no block. Undefined when neither the file nor a
 * flag or variable gives any of it.
 */
export function assembleRetrieval(file: unknown): {
   block: unknown;
   ignored: ReadonlySet<string>;
} {
   const ignored = new Set<string>();
   // Not an object: the parser says so, naming the file's value.
   if (file !== undefined && file !== null && !isPlainObject(file)) {
      return { block: file, ignored };
   }
   const block = (file ? structuredClone(file) : {}) as Record<string, unknown>;
   // Every leaf, the keys and file-only leaves included: null is unset for each.
   for (const leaf of REGISTRY.filter((entry) =>
      entry.key.startsWith("retrieval."),
   )) {
      const pathInBlock = leaf.key.split(".").slice(1);
      const parent = nodeAt(block, pathInBlock.slice(0, -1));
      const last = pathInBlock[pathInBlock.length - 1];
      if (parent && parent[last] === null) delete parent[last];
   }
   for (const [section, value] of Object.entries(block)) {
      if (isPlainObject(value) && Object.keys(value).length === 0) {
         delete block[section];
      }
   }
   let overlaid = false;
   // The provider first: it decides which variables the others may come from.
   const ordered = [...RETRIEVAL_LEAVES].sort(
      (a, b) =>
         Number(!a.key.endsWith(".provider")) -
         Number(!b.key.endsWith(".provider")),
   );
   for (const leaf of ordered) {
      const key = leaf.key as SettingKey;
      const kind = settings.source(key).kind;
      if (kind !== "flag" && kind !== "env") continue;
      const pathInBlock = leaf.key.split(".").slice(1);
      if (OPENAI_COMPATIBLE_LEAVES.includes(leaf.key) && fromOldVariable(key)) {
         const provider = nodeAt(block, ["embedding"])?.provider;
         if (provider === "google" || provider === "vertex") {
            ignored.add(leaf.key);
            continue;
         }
      }
      const parent = nodeAt(block, pathInBlock.slice(0, -1), true);
      // A section the file holds as something other than an object is the
      // parser's to refuse, with the file's value.
      if (!parent) continue;
      parent[pathInBlock[pathInBlock.length - 1]] = settings.get(key);
      overlaid = true;
   }
   if (!overlaid && Object.keys(block).length === 0) {
      return { block: undefined, ignored };
   }
   return { block, ignored };
}

/**
 * The validated `retrieval` block in force, assembled by
 * {@link assembleRetrieval}. A failure names, after the parser's message, the
 * source of each field given in the section it cites, so a variable that
 * switched `provider` is found beside the file's other fields.
 */
function retrievalInForce(file: unknown): RetrievalConfig | undefined {
   const { block, ignored } = assembleRetrieval(file);
   try {
      return parseRetrievalConfig(block);
   } catch (error) {
      if (!(error instanceof Error)) throw error;
      const sections = new Set(
         [...error.message.matchAll(/\bretrieval\.([a-zA-Z]+)/g)].map(
            (match) => `retrieval.${match[1]}.`,
         ),
      );
      const cited = RETRIEVAL_LEAVES.filter(
         (leaf) =>
            [...sections].some((section) => leaf.key.startsWith(section)) &&
            settings.isSet(leaf.key as SettingKey),
      );
      if (cited.length === 0) throw error;
      const given = cited.map((leaf) => {
         const from = describeSource(settings.source(leaf.key as SettingKey));
         return ignored.has(leaf.key)
            ? `${leaf.key} from ${from}, which a google or vertex provider does not read`
            : `${leaf.key} from ${from}`;
      });
      // The variables and flags among them that the block reads: they stay
      // set when the file is moved aside.
      const outside = cited
         .filter((leaf) => !ignored.has(leaf.key))
         .map((leaf) => settings.source(leaf.key as SettingKey))
         .filter((source) => source.kind === "env" || source.kind === "flag")
         .map(describeSource);
      throw new RetrievalSettingsError(
         `${error.message} Given: ${given.join("; ")}.`,
         outside,
      );
   }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * The object at `pathInBlock` under `block`; with `create`, made where it is
 * missing. Undefined where something other than an object is in the way.
 */
function nodeAt(
   block: Record<string, unknown>,
   pathInBlock: readonly string[],
   create = false,
): Record<string, unknown> | undefined {
   let node = block;
   for (const part of pathInBlock) {
      const next = node[part];
      if (next === undefined || next === null) {
         if (!create) return undefined;
         node[part] = {};
         node = node[part] as Record<string, unknown>;
         continue;
      }
      if (!isPlainObject(next)) return undefined;
      node = next;
   }
   return node;
}

/**
 * The validated `retrieval` block of publisher.config.json, or undefined when
 * the file has none. Read once at startup; throws, with the fix, on an
 * invalid value.
 */
export const getRetrievalConfig = (
   serverRoot: string,
): RetrievalConfig | undefined => getPublisherConfig(serverRoot).retrieval;

/**
 * Sanitize a raw theme value pulled from JSON. Returns a Theme on success
 * or `undefined` if the input is missing/invalid. Bad shapes log a warning
 * and are dropped rather than failing the whole config; an unthemed config
 * still boots fine.
 */
export function sanitizeTheme(
   raw: unknown,
   context: string,
): Theme | undefined {
   if (raw === undefined || raw === null) return undefined;
   if (typeof raw !== "object" || Array.isArray(raw)) {
      logger.warn(
         `Invalid "theme" in ${context}: expected an object. Ignoring.`,
      );
      return undefined;
   }
   const obj = raw as Record<string, unknown>;
   const theme: Theme = {};

   if ("defaultMode" in obj) {
      const mode = obj.defaultMode;
      if (mode === "light" || mode === "dark" || mode === "auto") {
         theme.defaultMode = mode;
      } else {
         logger.warn(
            `Invalid "theme.defaultMode" in ${context}: expected "light" | "dark" | "auto" (got ${JSON.stringify(mode)}). Ignoring field.`,
         );
      }
   }
   if ("allowUserToggle" in obj) {
      const value = obj.allowUserToggle;
      if (typeof value === "boolean") {
         theme.allowUserToggle = value;
      } else {
         // Don't coerce: Boolean("false") is true.
         logger.warn(
            `Invalid "theme.allowUserToggle" in ${context}: expected a boolean (got ${JSON.stringify(value)}). Ignoring field.`,
         );
      }
   }
   if ("palette" in obj && obj.palette && typeof obj.palette === "object") {
      const palette = obj.palette as Record<string, unknown>;
      const sanitized: NonNullable<Theme["palette"]> = {};
      if (Array.isArray(palette.series)) {
         // An explicit [] is kept: resolveTheme treats it as clearing.
         sanitized.series = palette.series.filter(
            (c): c is string => typeof c === "string",
         );
      }
      for (const key of PER_MODE_COLOR_KEYS) {
         const raw = palette[key];
         if (!raw || typeof raw !== "object" || Array.isArray(raw)) continue;
         const r = raw as Record<string, unknown>;
         const out: { light?: string; dark?: string } = {};
         if (typeof r.light === "string") out.light = r.light;
         if (typeof r.dark === "string") out.dark = r.dark;
         if (Object.keys(out).length > 0) {
            (sanitized as Record<string, unknown>)[key] = out;
         }
      }
      if (Object.keys(sanitized).length > 0) theme.palette = sanitized;
   }
   if ("font" in obj && obj.font && typeof obj.font === "object") {
      const font = obj.font as Record<string, unknown>;
      const sanitized: NonNullable<Theme["font"]> = {};
      if (typeof font.family === "string") sanitized.family = font.family;
      if (typeof font.size === "number" && Number.isFinite(font.size)) {
         sanitized.size = font.size;
      }
      if (Object.keys(sanitized).length > 0) theme.font = sanitized;
   }

   return Object.keys(theme).length > 0 ? theme : undefined;
}

/**
 * Merge an environment-level theme on top of the instance default. Both
 * inputs are already sanitized. The override wins per key at every level;
 * absent keys fall through to the base. Returns `undefined` only when both
 * sides are absent.
 *
 * Per-mode colour objects merge per-mode so an environment that sets
 * only `palette.tile.dark` keeps the instance's `palette.tile.light`.
 */
export function mergeThemes(
   base: Theme | undefined,
   override: Theme | undefined,
): Theme | undefined {
   if (!base) return override;
   if (!override) return base;
   const merged: Theme = { ...base, ...override };
   if (base.palette || override.palette) {
      merged.palette = {
         ...(base.palette ?? {}),
         ...(override.palette ?? {}),
      };
      for (const key of PER_MODE_COLOR_KEYS) {
         const b = base.palette?.[key];
         const o = override.palette?.[key];
         if (b || o) {
            merged.palette[key] = { ...(b ?? {}), ...(o ?? {}) };
         }
      }
   }
   if (base.font || override.font) {
      merged.font = { ...(base.font ?? {}), ...(override.font ?? {}) };
   }
   return merged;
}

/**
 * Whether `frozenConfig` is on. A value that cannot be read (a `${VAR}` that is
 * not set, a file that does not parse) is logged and reads as off.
 */
export const isPublisherConfigFrozen = (): boolean => {
   const current = Settings.current();
   try {
      if (current.fileError) throw current.fileError;
      return current.get("frozenConfig");
   } catch (error) {
      logger.error(
         `Error checking if ${PUBLISHER_CONFIG_NAME} is frozen. Defaulting to false.`,
         { error: error instanceof Error ? error.message : String(error) },
      );
      return false;
   }
};

/**
 * Whether MCP `execute_query` offers `includeHiddenFilesAndSources`, from
 * `mcp.includeHiddenFilesAndSources` in publisher.config.json (default false).
 *
 * The parameter runs what a package's index.malloy hides: an author testing
 * curation needs it, while an answering agent must stay on the curated
 * surface. Off removes it from the tool's schema, so an agent is never offered
 * it. REST's parameter of the same name has its own setting,
 * `rest.includeHiddenFilesAndSources` ({@link isRestIncludeHiddenFilesAndSources}).
 */
export const isMcpIncludeHiddenFilesAndSources = (): boolean => {
   const current = Settings.current();
   if (current.fileError) {
      logger.error(
         `Error reading "mcp" from ${PUBLISHER_CONFIG_NAME}. Defaulting to off.`,
         { error: current.fileError.message },
      );
      return false;
   }
   return current.get("mcp.includeHiddenFilesAndSources");
};

/**
 * Whether the REST API accepts `includeHiddenFilesAndSources=true`
 * (`rest.includeHiddenFilesAndSources`, default false). Off, the routes refuse
 * it with a 400; see `includeHiddenParam`.
 */
export const isRestIncludeHiddenFilesAndSources = (): boolean =>
   settings.get("rest.includeHiddenFilesAndSources");

export const convertConnectionsToApiConnections = (
   connections: Connection[],
): ApiConnection[] => {
   if (!Array.isArray(connections)) {
      return [];
   }

   return connections
      .filter((conn) => {
         if (!conn || typeof conn !== "object") {
            return false;
         }
         if (!conn.name || typeof conn.name !== "string") {
            // Type only: the config carries credentials, and log metadata
            // reaches the transport unredacted (redactSensitive is applied at
            // call sites, not as a winston format).
            logger.warn(
               `Invalid connection: missing or invalid "name" field. Skipping.`,
               { type: typeof conn.type === "string" ? conn.type : undefined },
            );
            return false;
         }
         if (!conn.type || typeof conn.type !== "string") {
            logger.warn(
               `Invalid connection "${conn.name}": missing or invalid "type" field. Skipping.`,
            );
            return false;
         }
         return true;
      })
      .map((conn) => ({
         ...conn,
         name: conn.name,
         type: conn.type as ApiConnection["type"],
         resource: `${API_PREFIX}/connections/${conn.name}`,
      }));
};

/**
 * Refuses a write or a config that carries `syncs`, at the environment or in a
 * connection or destination: dropping it unsaid would look like it was stored.
 */
export function refuseSyncs(carrier: {
   name?: unknown;
   syncs?: unknown;
   connections?: unknown;
   storageDestinations?: unknown;
}): void {
   const entriesOf = (kind: string, list: unknown): [string, unknown][] =>
      Array.isArray(list) ? list.map((entry) => [kind, entry]) : [];
   const found = [
      ...entriesOf("environment", [carrier]),
      ...entriesOf("connection", carrier.connections),
      ...entriesOf("storage destination", carrier.storageDestinations),
   ].find(
      ([, entry]) => (entry as { syncs?: unknown } | null)?.syncs !== undefined,
   );
   if (found) {
      const [kind, entry] = found;
      const { name } = entry as { name?: unknown };
      const label = (of: string, its: unknown) =>
         typeof its === "string" ? `${of} "${its}"` : `the ${of}`;
      const inside =
         entry !== carrier && typeof carrier.name === "string"
            ? ` of ${label("environment", carrier.name)}`
            : "";
      const where = label(kind, name) + inside;
      throw new BadRequestError(
         `\`syncs\` is no longer supported: remove it from ${where}. No sync ever pulled a row.`,
      );
   }
}

export const getProcessedPublisherConfig = (
   serverRoot: string,
): ProcessedPublisherConfig => {
   const rawConfig = getPublisherConfig(serverRoot);

   if (!Array.isArray(rawConfig.environments)) {
      logger.warn(
         `Invalid ${PUBLISHER_CONFIG_NAME}: the "environments" field must be a JSON array. Using empty array.`,
      );
      return { environments: [] };
   }

   const validEnvironments: ProcessedEnvironment[] = [];
   for (const [index, environment] of rawConfig.environments.entries()) {
      if (!environment || typeof environment !== "object") {
         logger.warn(
            `Invalid environment in ${PUBLISHER_CONFIG_NAME}: entry must be an object. Skipping.`,
         );
         continue;
      }

      // Before any skip below, so a `syncs` never goes unnoticed in an entry that is dropped.
      refuseSyncs(environment);

      if (!environment.name || typeof environment.name !== "string") {
         // Index only: the entry carries ${VAR}-substituted credentials, and
         // log metadata reaches the transport unredacted.
         logger.warn(
            `Invalid environment in ${PUBLISHER_CONFIG_NAME}: missing or invalid "name" field. Skipping entry.`,
            { index },
         );
         continue;
      }

      if (!Array.isArray(environment.packages)) {
         logger.warn(
            `Invalid environment "${environment.name}" in ${PUBLISHER_CONFIG_NAME}: missing or invalid "packages" field (must be an array). Skipping entry.`,
         );
         continue;
      }

      const validPackages = environment.packages.filter((pkg) => {
         if (!pkg || typeof pkg !== "object") {
            logger.warn(
               `Invalid package in environment "${environment.name}": package must be an object. Skipping.`,
            );
            return false;
         }
         if (!pkg.name || typeof pkg.name !== "string") {
            logger.warn(
               `Invalid package in environment "${environment.name}": missing or invalid "name" field. Skipping.`,
            );
            return false;
         }
         if (!pkg.location || typeof pkg.location !== "string") {
            logger.warn(
               `Invalid package "${pkg.name}" in environment "${environment.name}": missing or invalid "location" field. Skipping.`,
            );
            return false;
         }
         return true;
      });

      if (validPackages.length === 0) {
         logger.warn(
            `Environment "${environment.name}" has no valid packages. Skipping entry.`,
         );
         continue;
      }

      // The per-environment theme is computed but not applied:
      // addEnvironment() drops it, so only the instance theme reaches viewers.
      const envTheme = sanitizeTheme(
         (environment as { theme?: unknown }).theme,
         `environment "${environment.name}"`,
      );
      const resolvedTheme = mergeThemes(rawConfig.theme, envTheme);

      validEnvironments.push({
         name: environment.name,
         packages: validPackages,
         connections: convertConnectionsToApiConnections(
            environment.connections || [],
         ),
         storageDestinations: Array.isArray(environment.storageDestinations)
            ? (environment.storageDestinations as ApiConnection[])
            : [],
         ...(resolvedTheme ? { theme: resolvedTheme } : {}),
      });
   }

   return {
      ...(rawConfig.theme ? { theme: rawConfig.theme } : {}),
      environments: validEnvironments,
   };
};

/**
 * The instance-wide default theme, which ServerStatus carries so the app shell
 * can apply it before any environment is opened.
 */
export const getInstanceTheme = (serverRoot: string): Theme | undefined => {
   try {
      return getPublisherConfig(serverRoot).theme;
   } catch (error) {
      logger.error(
         `Error reading instance theme from ${PUBLISHER_CONFIG_NAME}`,
         { error: error instanceof Error ? error.message : String(error) },
      );
      return undefined;
   }
};
