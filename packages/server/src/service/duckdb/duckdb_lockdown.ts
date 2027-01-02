// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lockdown every DuckDB instance Publisher creates runs under.
 *
 * Caller SQL reaches DuckDB (a raw `sqlQuery`, on the package sandbox too), and
 * so does model text (`duckdb.sql("…")`, `duckdb.table('…')`). With DuckDB's
 * defaults that SQL could read any file the process can, sign requests with the
 * host's ambient cloud credentials, reach the cloud metadata server, load
 * community extensions and write persistent secrets. Two policies close that,
 * by what an instance legitimately needs:
 *
 * - **No network** ({@link sandboxedDuckDBOptions}, {@link localLockedDuckDBOptions}).
 *   The package sandbox runs under `@malloydata/db-duckdb`'s own
 *   `securityPolicy: "sandboxed"`: no network, no extension install, no
 *   `setupSQL`, a locked configuration, neutralized secrets and a filesystem
 *   confined to the package directory. An environment `duckdb` connection with
 *   only `setupSQL` (which the sandbox refuses) gets the same confinement
 *   spelled as options: an allowlist, external access off, then its
 *   `setupSQL`, then the lock. Windows has no sandboxed policy (Malloy refuses
 *   it off POSIX, and its `"local"` policy refuses every file), so there the
 *   sandbox gets the environment connection's confinement as options instead.
 *
 * - **Networked readers** ({@link networkedDuckDBOptions},
 *   {@link lockDownDuckDBSession}). DuckLake catalogs, attached databases,
 *   storage destinations, MotherDuck and build sessions first do their own
 *   setup (their scoped secret, the ATTACH of their own catalog, their
 *   extensions), so the lock follows that setup: the env-seeded S3 settings
 *   cleared, extensions frozen, `allowed_directories` set to exactly the
 *   connection's data paths and its temp directory (each instance's own:
 *   {@link openTimeLockdownOptions}), external access off (allowlisted
 *   paths still pass), then `lock_configuration`.
 *
 * Every instance also opens with {@link openTimeLockdownOptions}: no host
 * persistent secret is read, and no instance reads another's. The global S3 configuration is an httpfs option, so it cannot be
 * set at open: every httpfs load Publisher makes turns it off and blanks the
 * env-seeded keys at once ({@link clearAmbientS3Settings}), and the sandboxed
 * and local tiers never load httpfs.
 *
 * The lockdown lives in the connection's NORMALIZED options, never in
 * `setupSQL`, because both instance caches key on those options:
 * `@malloydata/db-duckdb`'s share key and Publisher's own file-sharing key
 * (duckdb_instance_sharing.ts, which ignores `setupSQL`). The sandboxed and
 * local tiers carry it as `securityPolicy`/`allowedDirectories`/
 * `lockConfiguration`; a networked instance carries a private temp directory
 * named by a digest of its tier and its setup, so a locked instance is only
 * ever joined by a connection whose setup it already holds, and instances
 * with different allowlists or policies never share. (`setupSQL` stays out of
 * that digest: each connection runs its own, on a locked instance too.)
 */

import { DuckDBConnection as DuckDBConnectionClass } from "@malloydata/db-duckdb";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { AsyncLocalStorage } from "async_hooks";
import { randomBytes } from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   getDuckDBMemoryLimit,
   getDuckDBTempDirectory,
   getExtensionFetchPolicy,
} from "../../config";
import { externalEnv } from "../../settings";
import { BadRequestError, markSessionSetupFailure } from "../../errors";
import { ownRefusal } from "../core/own_refusal";
import { logger } from "../../logger";
import { assertTestSeam } from "../../test_seam";
import {
   attachedSystemSchemaIn,
   attachedSystemSchemaInParts,
   introspectionCallInParse,
   introspectionIn,
   isIntrospectionName,
   isRefusedOnlyAsCall,
} from "./duckdb_introspection";
import {
   selectOfExpression,
   textOfExpression,
   type AuthorSqlExpression,
   type AuthorSqlInventory,
   minusBeforeArgument,
} from "../model/author_sql_inventory";
import { runSQLBounded } from "../core/bounded_sql";
import { Lock } from "../locks";
import type { BoundCatalogScope } from "../connections/connection_type";
import {
   boundCatalogReads,
   extractReadOutOfScopeMessage,
   managedCatalogMessage,
   savedTargetRefusal,
   managedTextFact,
   managedTextRefusal,
} from "../connections/managed_catalog_scope";
import {
   assertSingleSelect,
   containsStatementSeparator,
   countStatements,
   DUCKDB_STATEMENT_SEPARATOR,
   judgeSQL,
   type ParsedSQL,
} from "./single_select";
import { sqlString } from "../core/quoting";
import { hasUrlScheme } from "./duckdb_file_names";
import {
   canonicalJson,
   sha256Hex,
   sha256Stream,
   short,
} from "../address/digest";

/**
 * DuckDB options every Publisher instance opens with (applied in
 * duckdb_instance_sharing.ts's `buildInstanceOptions` patch), so the host's
 * persistent secrets are never loaded and no instance reads another's:
 *
 * - An instance Malloy confines (`restricted`: the sandboxed and local
 *   tiers) opens with persistent secrets off. DuckDB takes that setting only
 *   before its secret manager is first used, and a lock taken with it on
 *   wedges the manager, so it is set at open.
 * - Any other instance keeps them on, because DuckDB's postgres extension
 *   (DuckLake catalogs, attached Postgres) refuses to attach without the
 *   persistent store ("Unknown secret storage found: 'local_file'"), but its
 *   `secret_directory` is a fresh, empty directory of its own
 *   ({@link instanceSecretDirectory}) that no allowlist names. A connection's
 *   setupSQL runs before the lock and may still write a persistent secret
 *   there; no other instance, in this process or a later one, ever reads it,
 *   and the directory is removed when the instance closes
 *   ({@link removeInstanceSecretDirectory}); a process exit leaves it, and
 *   nothing reads it again.
 */
export function openTimeLockdownOptions(
   restricted: boolean,
   networked = false,
): Record<string, string> {
   if (restricted) return { allow_persistent_secrets: "false" };
   const secretDirectory = instanceSecretDirectory();
   if (!networked) return { secret_directory: secretDirectory };
   // A networked instance spills into a directory of its own too, inside its
   // secret directory, which no allowlist names and which goes when the
   // instance closes. Its options' temp directory ({@link
   // networkedDuckDBOptions}) only keys the instance: instances on one key in
   // different isolation scopes, or one after another, never share a spill.
   return {
      secret_directory: secretDirectory,
      temp_directory: path.join(secretDirectory, "spill"),
   };
}

/**
 * Whether `tempDirectory` (a connection's normalized option) is a networked
 * instance's key directory ({@link networkedDuckDBOptions}), so the instance
 * opens with a spill directory of its own ({@link openTimeLockdownOptions}).
 */
export function isNetworkedTempDirectory(tempDirectory: unknown): boolean {
   if (typeof tempDirectory !== "string") return false;
   const name = path.basename(tempDirectory);
   return (
      name.startsWith(LOCKED_TEMP_PREFIX) &&
      !name.startsWith(`${LOCKED_TEMP_PREFIX}local-`) &&
      path.dirname(tempDirectory) === canonicalDirectory(lockdownTempRoot())
   );
}

/** Where each unrestricted instance's own secret directory is created. */
const INSTANCE_SECRETS = "instance-secrets";

/** A new, empty, private directory for one instance's persistent secrets. */
function instanceSecretDirectory(): string {
   const parent = privateTempDirectory(INSTANCE_SECRETS);
   // Named by this process, so a later start can tell a directory a process
   // that has since exited left behind ({@link removeAbandonedInstanceDirectories}).
   return fs.mkdtempSync(
      path.join(parent, `s-${processNamespaceTag()}-${process.pid}-`),
   );
}

let namespaceTag: string | undefined;

/**
 * Names the process-id space this process's id belongs to: its Linux pid
 * namespace where there is one, else the host name. Two servers that share a
 * temp root from different containers carry different tags, so neither
 * judges the other's process ids.
 */
function processNamespaceTag(): string {
   if (namespaceTag === undefined) {
      let space: string;
      try {
         space = fs.readlinkSync("/proc/self/ns/pid");
      } catch {
         space = `host:${os.hostname()}`;
      }
      namespaceTag = digest(space).slice(0, 12);
   }
   return namespaceTag;
}

/** Whether process `pid` is running (or may be: one we may not signal is). */
function processAlive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch (error) {
      return (error as NodeJS.ErrnoException).code !== "ESRCH";
   }
}

/**
 * Delete the instance directories ({@link instanceSecretDirectory}: a
 * persistent secret, and a networked instance's spill) that a process which
 * has exited without closing its instances left behind. Called once at
 * startup, best effort: only a directory named by a process of this
 * process-id space ({@link processNamespaceTag}) that is not running, never
 * this one's, and only one this server's user owns; one log line when any is
 * removed, never a throw. A directory named by no process (an older
 * release's), by another process-id space (another container on a shared
 * temp root), or by an id a running process has since taken is left alone.
 * Windows, with no owner to check, leaves them all.
 */
export function removeAbandonedInstanceDirectories(): void {
   const parent = path.join(lockdownTempRoot(), INSTANCE_SECRETS);
   let names: string[];
   try {
      names = fs.readdirSync(parent);
   } catch {
      return; // Absent: nothing to do.
   }
   const uid = process.getuid?.();
   if (uid === undefined) return;
   const tag = `s-${processNamespaceTag()}-`;
   let removed = 0;
   for (const name of names) {
      if (!name.startsWith(tag)) continue;
      const match = /^(\d+)-/.exec(name.slice(tag.length));
      if (!match) continue;
      const pid = Number(match[1]);
      if (pid === process.pid || processAlive(pid)) continue;
      const dir = path.join(parent, name);
      try {
         const stat = fs.lstatSync(dir);
         if (!stat.isDirectory()) continue;
         if (stat.uid !== uid) continue;
         fs.rmSync(dir, { recursive: true, force: true });
         removed++;
      } catch (error) {
         logger.warn(
            "Could not remove an abandoned DuckDB instance directory",
            {
               path: dir,
               error: error instanceof Error ? error.message : String(error),
            },
         );
      }
   }
   if (removed > 0) {
      logger.info(
         "Removed DuckDB instance directories an exited process left",
         {
            count: removed,
         },
      );
   }
}

/**
 * Remove a directory {@link openTimeLockdownOptions} created, with any secret
 * written into it. Anything else is left alone.
 */
export function removeInstanceSecretDirectory(dir: string): void {
   if (path.dirname(dir) !== privateTempDirectory(INSTANCE_SECRETS)) return;
   try {
      fs.rmSync(dir, { recursive: true, force: true });
   } catch (error) {
      logger.warn("Could not remove a DuckDB instance's secret directory", {
         error: error instanceof Error ? error.message : String(error),
      });
   }
}

/**
 * Delete the one secret directory every unrestricted instance shared before
 * each had its own: a persistent secret a connection's setupSQL wrote may
 * still be in it. Called once at startup, best effort: only that exact path,
 * only a real directory this process's user owns, one log line when the
 * directory exists, never a throw.
 */
export function removeRetiredSharedSecretDirectory(): void {
   const dir = path.join(lockdownTempRoot(), "no-persistent-secrets");
   try {
      let stat: fs.Stats;
      try {
         stat = fs.lstatSync(dir);
      } catch {
         return; // Absent: nothing to do.
      }
      const uid = process.getuid?.();
      if (uid === undefined) {
         logger.warn(
            "Left the retired shared DuckDB secret directory alone: cannot check ownership on Windows; delete it by hand",
            { path: dir },
         );
         return;
      }
      if (!stat.isDirectory() || stat.uid !== uid) {
         logger.warn(
            "Left the retired shared DuckDB secret directory alone: it is not a directory this server's user owns",
            { path: dir },
         );
         return;
      }
      fs.rmSync(dir, { recursive: true, force: true });
      logger.info("Removed the retired shared DuckDB secret directory", {
         path: dir,
      });
   } catch (error) {
      logger.warn(
         "Could not remove the retired shared DuckDB secret directory",
         {
            path: dir,
            error: error instanceof Error ? error.message : String(error),
         },
      );
   }
}

/** The prefix of a networked instance's private temp directory. */
const LOCKED_TEMP_PREFIX = "locked-";

/** Where Publisher's private DuckDB temp directories live. */
export function lockdownTempRoot(): string {
   return path.join(
      getDuckDBTempDirectory() ?? os.tmpdir(),
      "publisher-duckdb",
   );
}

/** Its own NUL framing, kept: it names directories on disk. */
function digest(...parts: string[]): string {
   const hash = sha256Stream();
   for (const part of parts) {
      hash.update(part);
      hash.update("\0");
   }
   return short(hash.hex(), 24);
}

/**
 * A private directory under {@link lockdownTempRoot}, created, and in its
 * canonical spelling (the allowlist compares canonical paths).
 */
function privateTempDirectory(name: string): string {
   const dir = path.join(lockdownTempRoot(), name);
   fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
   return fs.realpathSync.native(dir);
}

function canonicalDirectory(dir: string): string {
   try {
      return fs.realpathSync.native(dir);
   } catch {
      return path.resolve(dir);
   }
}

/**
 * The cwd-anchored allowlist entries a confined connection needs for its
 * RELATIVE reads. DuckDB resolves `duckdb.table('data/x.csv')` through
 * `file_search_path` (the connection's root), but checks the allowlist against
 * the path as written, relative to the process's working directory. So each
 * top-level entry of `root` is allowed as `<cwd>/<entry>`, except a name that
 * already exists under the cwd: allowing it would open a real file or
 * directory outside the root, so a relative read of that name stays refused
 * (an absolute path still reads it). A top-level directory goes in
 * `allowed_directories`; a top-level file in `allowed_paths`, since DuckDB
 * reads a directory entry as a prefix ending in `/`.
 *
 * A package sandbox takes them once, when it is built, for they name its
 * instance too ({@link sandboxedDuckDBOptions}, {@link keepRelativeReads}). An
 * environment connection takes them when its instance opens, from what `root`
 * holds then, and they are no part of its options: an entry added to the
 * directory must not make its next generation look like another instance.
 */
export function relativeReadEntries(root: string): RelativeReads {
   const none = { directories: [], files: [] };
   const cwd = canonicalDirectory(process.cwd());
   const canonicalRoot = canonicalDirectory(root);
   if (cwd === canonicalRoot) return none;
   let names: string[];
   try {
      names = fs.readdirSync(canonicalRoot);
   } catch {
      return none;
   }
   const directories: string[] = [];
   const files: string[] = [];
   for (const name of names) {
      const anchored = path.join(cwd, name);
      try {
         fs.lstatSync(anchored);
         continue; // Exists under the cwd (a dangling link included).
      } catch {
         // Free: allowed below.
      }
      let isFile = false;
      try {
         isFile = fs.statSync(path.join(canonicalRoot, name)).isFile();
      } catch {
         continue;
      }
      (isFile ? files : directories).push(anchored);
   }
   return { directories, files };
}

/** The entries {@link relativeReadEntries} allows. */
export interface RelativeReads {
   readonly directories: readonly string[];
   readonly files: readonly string[];
}

/** A connection that {@link keepRelativeReads} gave its entries. */
interface KeepsRelativeReads {
   publisherRelativeReads?: RelativeReads;
}

/**
 * Open `connection`'s instance with `reads`, the entries its options were named
 * by. Read again at the open, they could differ from the name: a sandbox built
 * before its package's folder was removed, and opened after, would lock an
 * instance that allows nothing, and the same package put back would join it by
 * name and be refused its own files.
 */
export function keepRelativeReads(
   connection: object,
   reads: RelativeReads,
): void {
   (connection as KeepsRelativeReads).publisherRelativeReads = reads;
}

/**
 * The relative-read entries to open `connection`'s instance with: those kept for
 * it, else what `root` holds now. A kept one whose name exists under the cwd by
 * now is left out, as {@link relativeReadEntries} leaves it out.
 */
export function relativeReadsAtOpen(
   connection: object,
   root: string,
): RelativeReads {
   const kept = (connection as KeepsRelativeReads).publisherRelativeReads;
   if (!kept) return relativeReadEntries(root);
   const isFree = (anchored: string): boolean => {
      try {
         fs.lstatSync(anchored);
         return false;
      } catch {
         return true;
      }
   };
   return {
      directories: kept.directories.filter(isFree),
      files: kept.files.filter(isFree),
   };
}

function memoryLimitOption(): { memoryLimit?: string } {
   const memoryLimit = getDuckDBMemoryLimit();
   return memoryLimit === undefined ? {} : { memoryLimit };
}

let warnedNonPosix = false;

/** Whether this host can run Malloy's `sandboxed` policy. */
export function supportsSandboxedPolicy(): boolean {
   return path.sep === "/";
}

/**
 * Options for a DuckDB connection with no network whose data is `root`: the
 * package sandbox. Malloy's `sandboxed` policy on POSIX; on Windows, where
 * `sandboxed` is refused, the same confinement as options
 * ({@link confinedOptions}).
 *
 * Named by `relative` too, the package's top-level entries: a reload that adds
 * one opens a fresh in-memory instance rather than joining one that lacks it.
 */
export function sandboxedDuckDBOptions(
   root: string,
   relative: RelativeReads = relativeReadEntries(root),
): Record<string, unknown> {
   const temp = privateTempDirectory(
      `sandbox-${digest(
         canonicalDirectory(root),
         ...relative.directories,
         "files:",
         ...relative.files,
      )}`,
   );
   const base = {
      workingDirectory: root,
      tempDirectory: temp,
      ...memoryLimitOption(),
   };
   if (!supportsSandboxedPolicy()) {
      // Malloy refuses `sandboxed` off POSIX, and its `local` policy turns
      // external access off with no allowlist, which refuses every file, the
      // package's own included. The same confinement is spelled as options
      // instead, as for an environment connection with setupSQL.
      if (!warnedNonPosix) {
         warnedNonPosix = true;
         logger.info(
            "DuckDB sandboxed policy is POSIX-only: package sandboxes are confined " +
               "to their package through an allowlist and a configuration lock instead",
         );
      }
      return confinedOptions(root, temp);
   }
   return {
      ...base,
      securityPolicy: "sandboxed",
      allowedDirectories: [root, temp],
   };
}

/**
 * Options for an environment `duckdb` connection with no network that runs
 * `setupSQL`, which the sandboxed policy refuses: the same confinement as
 * options Malloy applies before the `setupSQL` (an allowlist of `root` and a
 * private temp directory, external access off, extensions frozen), then
 * `lock_configuration`. The `setupSQL` runs confined: it cannot reach the
 * network or a file outside `root`, nor load an extension not already loaded.
 */
export function localLockedDuckDBOptions(
   root: string,
): Record<string, unknown> {
   return confinedOptions(
      root,
      privateTempDirectory(
         `${LOCKED_TEMP_PREFIX}local-${digest(canonicalDirectory(root))}`,
      ),
   );
}

/**
 * Confinement to `root` (and the private `temp`) spelled as Malloy options,
 * without its `sandboxed` policy: an allowlist, external access off,
 * extensions frozen, then `lock_configuration` once any setupSQL has run.
 */
function confinedOptions(root: string, temp: string): Record<string, unknown> {
   return {
      workingDirectory: root,
      tempDirectory: temp,
      allowedDirectories: [root, temp],
      enableExternalAccess: false,
      lockConfiguration: true,
      autoloadKnownExtensions: false,
      autoinstallKnownExtensions: false,
      allowCommunityExtensions: false,
      allowUnsignedExtensions: false,
      ...memoryLimitOption(),
   };
}

/** The kinds of networked instance, which name its private temp directory. */
export type NetworkedDuckDBKind =
   | "ducklake"
   | "attached"
   | "motherduck"
   | "destination";

/**
 * Options that carry a networked instance's lockdown into both share keys: a
 * private temp directory named by a digest of the instance's kind and its
 * setup (`setupIdentity`: whatever its post-open setup attaches and with which
 * credentials, as a stable string, never logged). Two connections share a
 * locked instance only when the instance already holds the setup each needs.
 */
export function networkedDuckDBOptions(
   kind: NetworkedDuckDBKind,
   setupIdentity: string,
): Record<string, unknown> {
   return {
      tempDirectory: privateTempDirectory(
         `${LOCKED_TEMP_PREFIX}${kind}-${digest(kind, setupIdentity)}`,
      ),
   };
}

/**
 * Whether two Publisher instance keys (duckdb_instance_sharing.ts
 * `instanceKeyOf`) differ only in a networked instance's private temp
 * directory: the same file, opened for a connection whose setup changed.
 */
export function differsOnlyInLockedSetup(keyA: string, keyB: string): boolean {
   // The private temp directory appears as `tempDirectory` and, on the local
   // tier, in `allowedDirectories` (and anything derived under it): each
   // spelling of it is replaced by one placeholder before comparing.
   const strip = (key: string): string | undefined => {
      let parsed: unknown;
      try {
         parsed = JSON.parse(key);
      } catch {
         return undefined;
      }
      let locked = false;
      const lockedRoot = (value: string): boolean => {
         if (!path.isAbsolute(value)) return false;
         for (
            let dir = value;
            dir !== path.dirname(dir);
            dir = path.dirname(dir)
         ) {
            if (path.basename(dir).startsWith(LOCKED_TEMP_PREFIX)) return true;
         }
         return false;
      };
      const replace = (value: unknown): unknown => {
         if (typeof value === "string" && lockedRoot(value)) {
            locked = true;
            return "<locked-setup>";
         }
         return Array.isArray(value) ? value.map(replace) : value;
      };
      const rest = replace(parsed);
      return locked ? JSON.stringify(rest) : undefined;
   };
   const a = strip(keyA);
   return a !== undefined && a === strip(keyB);
}

// --- The post-setup lock -----------------------------------------------------

/**
 * Paths each networked connection's own setup says it reads: directory and
 * URL prefixes ({@link allowForLockdown}) and single local files
 * ({@link allowFileForLockdown}).
 */
const allowedByConnection = new WeakMap<
   object,
   { prefixes: Set<string>; files: Set<string> }
>();

/** What `connection`'s setup has recorded, made on first use. */
function allowedOf(connection: object): {
   prefixes: Set<string>;
   files: Set<string>;
} {
   let allowed = allowedByConnection.get(connection);
   if (!allowed) {
      allowed = { prefixes: new Set(), files: new Set() };
      allowedByConnection.set(connection, allowed);
   }
   return allowed;
}

/**
 * Record that `connection`'s setup reads `prefix` (a data path, a bucket
 * prefix, a directory), so {@link lockDownDuckDBSession} allows it. Called by
 * the attach that creates the scoped secret or the catalog.
 */
export function allowForLockdown(connection: object, prefix: string): void {
   // Allowed by its text, so a `..` in it would admit what it climbs to.
   if (hasUrlScheme(prefix) && remotePathHasDotSegment(prefix)) {
      throw new Error(
         `The storage location ${redactUrlQuery(prefix)} has a '.' or '..' path segment: name its directory without one.`,
      );
   }
   allowedOf(connection).prefixes.add(prefix);
}

/**
 * Record that `connection`'s setup reads the one local file `file`, so
 * {@link lockDownDuckDBSession} allows that file, and nothing beside it, as
 * an `allowed_paths` entry. For a file an extension opens itself after the
 * lock (a CA bundle), never for a directory.
 */
export function allowFileForLockdown(connection: object, file: string): void {
   if (hasUrlScheme(file) || !path.isAbsolute(file)) {
      throw new Error(`Not an absolute local file path: ${file}`);
   }
   allowedOf(connection).files.add(file);
}

/** The system CA bundles the bigquery extension looks for, in its order. */
const SYSTEM_CA_BUNDLES = [
   "/etc/ssl/certs/ca-certificates.crt",
   "/etc/pki/tls/certs/ca-bundle.crt",
   "/etc/ssl/ca-bundle.pem",
   "/etc/ssl/cert.pem",
   "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
   "/etc/openssl/certs/ca-certificates.crt",
   "/var/lib/ca-certificates/ca-bundle.pem",
   "/usr/local/share/certs/ca-root-nss.crt",
   "/usr/local/etc/openssl/cert.pem",
];

/** Whether `file` is a regular file this process can read. */
function isReadableFile(file: string): boolean {
   try {
      if (!fs.statSync(file).isFile()) return false;
      fs.accessSync(file, fs.constants.R_OK);
      return true;
   } catch {
      return false;
   }
}

/**
 * The host's CA bundle: an absolute `SSL_CERT_FILE`, then the first of
 * {@link SYSTEM_CA_BUNDLES}; undefined when none is a readable file.
 */
export function hostCaBundlePath(
   sslCertFile: string | undefined = externalEnv("SSL_CERT_FILE"),
   readable: (file: string) => boolean = isReadableFile,
): string | undefined {
   return [sslCertFile, ...SYSTEM_CA_BUNDLES].find(
      (file): file is string =>
         !!file && path.isAbsolute(file) && readable(file),
   );
}

let warnedNoCaBundle = false;

/** Test seam: warn again on the next lock that finds no CA bundle. */
export function resetNoCaBundleWarningForTesting(): void {
   assertTestSeam("resetNoCaBundleWarningForTesting");
   warnedNoCaBundle = false;
}

/**
 * Point httpfs at one CA bundle, the file the connection's setup named or
 * else the host's, and allow that one file through the lock. httpfs opens
 * its bundle on the first HTTPS request, under the instance's file policy,
 * and by itself tries five fixed paths and never `SSL_CERT_FILE`.
 */
async function pinHttpfsCaBundle(connection: DuckDBConnection): Promise<void> {
   // Not current_setting(), which fails where httpfs is not loaded.
   const [row] = rowsOf(
      await runInternalSQL(
         connection,
         "SELECT value FROM duckdb_settings() WHERE name = 'ca_cert_file'",
      ),
   );
   if (!row) return;
   const bundle = row.value
      ? path.resolve(String(row.value))
      : hostCaBundlePath();
   if (bundle === undefined) {
      if (!warnedNoCaBundle) {
         warnedNoCaBundle = true;
         logger.warn(
            "No CA bundle found for DuckDB's httpfs extension: reads of cloud storage over HTTPS under the lockdown will fail with \"Cannot read a CA certificate bundle\". Set SSL_CERT_FILE to the host's CA bundle.",
         );
      }
      return;
   }
   // GLOBAL: every connection on the instance reads through the one lock.
   await connection.runSQL(`SET GLOBAL ca_cert_file=${duckdbLiteral(bundle)}`);
   allowFileForLockdown(connection, bundle);
}

/** `url` without its query and fragment, which may carry a credential. */
function redactUrlQuery(url: string): string {
   return url.replace(/[?#].*$/, "");
}

/** The prefixes recorded for `connection` ({@link allowForLockdown}). */
export function allowedForLockdown(connection: object): string[] {
   return [...(allowedByConnection.get(connection)?.prefixes ?? [])];
}

/** The single files recorded for `connection` ({@link allowFileForLockdown}). */
export function allowedFilesForLockdown(connection: object): string[] {
   return [...(allowedByConnection.get(connection)?.files ?? [])];
}

/** A DuckDB string literal. */
function duckdbLiteral(value: string): string {
   return sqlString(value, "duckdb");
}

function rowsOf(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown })?.rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

async function setting(
   connection: DuckDBConnection,
   name: string,
): Promise<unknown> {
   const rows = rowsOf(
      await runInternalSQL(
         connection,
         `SELECT current_setting(${duckdbLiteral(name)}) AS v`,
      ),
   );
   return rows[0]?.v;
}

function isTrue(value: unknown): boolean {
   return value === true || value === "true";
}

function isFalse(value: unknown): boolean {
   return value === false || value === "false";
}

/**
 * Native instances whose configuration is locked; a lock is never lifted.
 * Keyed on the instance, not the connection: a later connection joining a
 * locked instance (its share key equal, so its setup already held there)
 * must neither re-run its setup nor issue a `SET`.
 */
const lockedInstances = new WeakSet<object>();

/** The native instance `connection` is on, once it is opened or joined. */
export function duckDBInstanceOf(connection: unknown): object | undefined {
   const shareKey = (connection as { shareKey?: string }).shareKey;
   if (!shareKey) return undefined;
   return DuckDBConnectionClass.activeDBs[shareKey]?.instance as
      | object
      | undefined;
}

/** A number per native instance, for logs: two lines naming one are one instance. */
const instanceIds = new WeakMap<object, number>();
let lastInstanceId = 0;

/** {@link duckDBInstanceOf}'s number for logs (or that of an explicit `instance`, such as a dead one); undefined before it opens. */
export function duckDBInstanceId(
   connection: unknown,
   instance: object | undefined = duckDBInstanceOf(connection),
): number | undefined {
   if (!instance) return undefined;
   let id = instanceIds.get(instance);
   if (id === undefined) {
      id = ++lastInstanceId;
      instanceIds.set(instance, id);
   }
   return id;
}

/**
 * Whether anything besides `connection` and `ours` (a destination's session
 * pool, whose members all hold one instance) holds `connection`'s instance:
 * a draining generation's connection, or an open still joining it.
 */
export function duckDBInstanceHasHoldersOutside(
   connection: unknown,
   ours: readonly unknown[],
): boolean {
   const shareKey = (connection as { shareKey?: string }).shareKey;
   if (!shareKey) return false;
   const mine = new Set<unknown>([connection, ...ours]);
   const own = new Set(
      [...mine].map(
         (holder) => (holder as { connection?: unknown }).connection,
      ),
   );
   const holders = DuckDBConnectionClass.activeDBs[shareKey]?.connections as
      | object[]
      | undefined;
   return (holders ?? []).some(
      (holder) =>
         !own.has(holder) && !mine.has(instancePinOwners.get(holder)?.deref()),
   );
}

/**
 * The connection each placeholder in an instance's connection list holds
 * it open for: while that connection's open joins it, or a closed one's call
 * still runs (duckdb_instance_sharing.ts).
 */
const instancePinOwners = new WeakMap<object, WeakRef<object>>();

/** Record that `pin` holds an instance open for `owner`'s joining open. */
export function recordInstancePin(pin: object, owner: object): void {
   // Weak: a pin outlives a stream its reader dropped, and must not keep that connection alive.
   instancePinOwners.set(pin, new WeakRef(owner));
}

/** Record that `connection`'s instance is locked. */
export function markInstanceLocked(connection: unknown): void {
   const instance = duckDBInstanceOf(connection);
   if (instance) lockedInstances.add(instance);
}

/** Whether the native `instance` is known to be locked (a lock Publisher applied or recorded). */
export function isNativeInstanceLocked(instance: object): boolean {
   return lockedInstances.has(instance);
}

/** Record that the native `instance` is locked. By the instance a connection's own handle is on, not its share key. */
export function lockNativeInstance(instance: object): void {
   lockedInstances.add(instance);
}

/**
 * Refuse `connection` unless its own handle reads external file access as
 * disabled, confirmed after its setup so a connection whose setup did not
 * take is never served. Read as an internal statement, so a locked instance
 * admits it. The message carries no path.
 */
export async function assertExternalAccessOff(
   connection: unknown,
): Promise<void> {
   // Read straight on the handle (runDuckDBQuery), not through runSQL: it is
   // called from inside the connection's own setup, and runSQL would
   // await that very setup. Marked internal so the locked instance admits the
   // current_setting read.
   const sql = "SELECT current_setting('enable_external_access') AS v";
   const result = await runAsInternalStatement(sql, () =>
      (
         connection as { runDuckDBQuery(sql: string): Promise<unknown> }
      ).runDuckDBQuery(sql),
   );
   const value = (result as { rows?: { v?: unknown }[] }).rows?.[0]?.v;
   // Fail closed: refuse unless the handle's own read says external file
   // access is off. A missing, null or unreadable answer is refused too.
   if (!isFalse(value)) {
      logger.error(
         "A confined DuckDB connection did not read external file access as disabled after setup; refusing the connection",
      );
      throw new Error(
         "DuckDB connection setup left external file access enabled",
      );
   }
}

/** Whether `connection`'s instance is known to be locked. */
export function isInstanceLocked(connection: unknown): boolean {
   const instance = duckDBInstanceOf(connection);
   return instance !== undefined && lockedInstances.has(instance);
}

/**
 * Whether Publisher must leave `connection`'s configuration alone: Malloy
 * locks it from its options ({@link isLockedByOptions}), or its instance is
 * already locked (a later generation joining a locked instance, whose setup
 * that instance already holds).
 */
export function isConfigurationFrozen(connection: unknown): boolean {
   return isLockedByOptions(connection) || isInstanceLocked(connection);
}

/**
 * Whether Malloy itself locks `connection` (the sandboxed and local tiers),
 * so Publisher must not issue a `SET` on it: its options already carry the
 * limits Publisher would otherwise set.
 */
export function isLockedByOptions(connection: unknown): boolean {
   const normalized = (connection as { normalized?: Record<string, unknown> })
      .normalized;
   return normalized?.lockConfiguration === true;
}

async function loadedExtensions(
   connection: DuckDBConnection,
): Promise<Set<string>> {
   // duckdb_extensions() lists install paths, so caller and author SQL may
   // not read it: Publisher's own read runs as an internal statement.
   const rows = rowsOf(
      await runInternalSQL(
         connection,
         "SELECT extension_name FROM duckdb_extensions() WHERE loaded",
      ),
   );
   return new Set(rows.map((row) => String(row.extension_name)));
}

/**
 * Blank the S3 settings httpfs seeds from the AWS_* environment. The global S3
 * configuration is off (so nothing is signed with them), but the values would
 * still read back through `current_setting`. Run after any httpfs load and
 * before a lock; a no-op while httpfs is not loaded.
 */
export async function clearAmbientS3Settings(
   connection: DuckDBConnection,
   { httpfsLoaded = false }: { httpfsLoaded?: boolean } = {},
): Promise<void> {
   if (!httpfsLoaded && !(await loadedExtensions(connection)).has("httpfs")) {
      return;
   }
   // GLOBAL: the instance's value, which every connection on it reads.
   await connection.runSQL("SET GLOBAL enable_global_s3_configuration=false");
   for (const name of [
      "s3_access_key_id",
      "s3_secret_access_key",
      "s3_session_token",
   ]) {
      await connection.runSQL(`SET GLOBAL ${name}=''`);
   }
}

/**
 * Load `excel` while extensions can still load, so `.xlsx` reads keep working
 * once autoload and external access are off (fetching it first under
 * EXTENSION_FETCH_POLICY=on-demand, as autoload would have). Best effort: a
 * host without the extension reads no `.xlsx` either way.
 */
export async function preloadExcel(
   run: (sql: string) => Promise<unknown>,
): Promise<void> {
   try {
      try {
         await run("LOAD excel");
      } catch (error) {
         if (getExtensionFetchPolicy() !== "on-demand") throw error;
         await run("INSTALL excel");
         await run("LOAD excel");
      }
   } catch (error) {
      logger.debug("DuckDB excel extension not preloaded", {
         error: error instanceof Error ? error.message : String(error),
      });
   }
}

/** A directory or URL prefix as an allowlist entry: one trailing slash. */
function asAllowEntry(prefix: string): string {
   if (hasUrlScheme(prefix)) {
      return prefix.endsWith("/") ? prefix : `${prefix}/`;
   }
   return canonicalDirectory(prefix);
}

/**
 * Lock a networked instance once its own setup is done: what its setup
 * reads stays reachable, nothing else does.
 *
 * In order: the env-seeded S3 settings blanked; `excel` preloaded; extension
 * auto-install and auto-load off (persistent secrets are off from open);
 * httpfs pointed at one CA bundle, that file allowed ({@link pinHttpfsCaBundle});
 * `allowed_directories` set to the recorded prefixes ({@link allowForLockdown}),
 * `allow`, and the instance's own temp directory; external access off; then
 * `lock_configuration` (unless `lockConfiguration: false`, for a server-owned
 * session whose own steps still set DuckDB options and which runs no caller or
 * author SQL in DuckDB). Idempotent: an instance already locked is verified
 * and left alone. Throws (fails closed) when a step is refused.
 *
 * Calls on one instance run one at a time, so a lookup that arrives while
 * another is locking the instance waits for it and then finds it locked,
 * rather than setting an option the first has just locked.
 */
export async function lockDownDuckDBSession(
   connection: DuckDBConnection,
   options: Parameters<typeof lockDownOnce>[1] = {},
): Promise<void> {
   await runExclusiveOnDuckDBInstance(connection, () =>
      lockDownOnce(connection, options),
   );
}

/**
 * Run `step` with no other exclusive step (a lockdown, a DuckLake attach) on
 * `connection`'s instance. A setup that must not straddle the lock (an ATTACH
 * and the storage secret that follows it) runs here, so the lock lands before
 * or after it, never between its statements. Keyed on the instance once the
 * connection is open; on the connection itself before.
 */
export async function runExclusiveOnDuckDBInstance<T>(
   connection: DuckDBConnection,
   step: () => Promise<T>,
): Promise<T> {
   return runExclusiveOnKey(duckDBInstanceOf(connection) ?? connection, step);
}

/**
 * {@link runExclusiveOnDuckDBInstance} for a native `instance` reached
 * without a connection of Publisher's (a memory squeeze on a fresh native
 * connection): it waits for, and holds off, a lockdown of that instance.
 */
export function runExclusiveOnNativeInstance<T>(
   instance: object,
   step: () => Promise<T>,
): Promise<T> {
   return runExclusiveOnKey(instance, step);
}

async function runExclusiveOnKey<T>(
   key: object,
   step: () => Promise<T>,
): Promise<T> {
   // Re-entrant: a step already holding this lane (a DuckLake attach whose
   // session setup sets the instance's limit) runs a nested step at once,
   // where waiting for itself would deadlock.
   const held = exclusiveLanesHeld.getStore() ?? [];
   if (held.some((lane) => lane.active && lane.key === key)) return step();
   return instanceLocksOf(key).lane.run(async () => {
      // Active only while the step runs: work it started without awaiting,
      // which inherits this context, must queue once the lane is released.
      const lane = { key, active: true };
      try {
         return await exclusiveLanesHeld.run([...held, lane], step);
      } finally {
         lane.active = false;
      }
   });
}

/** The lanes the current async chain holds, so a nested step on one runs in it. */
const exclusiveLanesHeld = new AsyncLocalStorage<
   readonly { key: object; active: boolean }[]
>();

/**
 * Each instance's locks, keyed by its id: its exclusive lane
 * (`duckdbInstance`, rank 93), and the one its connections' setups take in
 * turn when Malloy locks it (`duckdbSetup`, rank 94).
 */
const instanceLocks = new WeakMap<object, { lane: Lock; setup: Lock }>();

function instanceLocksOf(key: object): { lane: Lock; setup: Lock } {
   let locks = instanceLocks.get(key);
   if (!locks) {
      const id = String(duckDBInstanceId(undefined, key));
      locks = {
         lane: new Lock("duckdbInstance", id),
         setup: new Lock("duckdbSetup", id),
      };
      instanceLocks.set(key, locks);
   }
   return locks;
}

/** `instance`'s setup lock: held while one connection sets it up and locks it (duckdb_instance_sharing.ts). */
export function duckDBSetupLockOf(instance: object): Lock {
   return instanceLocksOf(instance).setup;
}

/** One {@link lockDownDuckDBSession}, with no other on its instance. */
async function lockDownOnce(
   connection: DuckDBConnection,
   {
      allow = [],
      paths = [],
      lockConfiguration = true,
      motherDuck,
      beforeLock,
   }: {
      /** Directories and URL prefixes, beyond those its setup recorded. */
      allow?: string[];
      /**
       * Single files (its own database file and WAL), as `allowed_paths`,
       * beyond those its setup recorded ({@link allowFileForLockdown}).
       */
      paths?: string[];
      lockConfiguration?: boolean;
      /**
       * The connection's name when it is a MotherDuck connection, whose
       * lockdown is untested: any step that fails, and a catalog read after
       * the lock, fail the connection with {@link MotherDuckLockdownError}
       * naming the step, rather than leave it half-locked or failing its
       * queries unexplained.
       */
      motherDuck?: string;
      /**
       * Setup only an unlocked instance accepts (a storage destination's read
       * log, storage_read.ts), run once, just before the configuration lock.
       * Not run on an instance found already locked.
       */
      beforeLock?: () => Promise<void>;
   } = {},
): Promise<void> {
   const step = async <T>(name: string, run: () => Promise<T>): Promise<T> => {
      try {
         return await run();
      } catch (error) {
         if (motherDuck === undefined) throw error;
         throw new MotherDuckLockdownError(motherDuck, name, error);
      }
   };
   if (isInstanceLocked(connection)) return;
   if (
      isTrue(
         await step("read lock_configuration", () =>
            setting(connection, "lock_configuration"),
         ),
      )
   ) {
      if (isTrue(await setting(connection, "enable_external_access"))) {
         throw new Error(
            "DuckDB instance is locked with external access on; refusing to use it",
         );
      }
      markInstanceLocked(connection);
      return;
   }
   if (
      !isTrue(
         await step("read enable_external_access", () =>
            setting(connection, "enable_external_access"),
         ),
      )
   ) {
      // External access is already off: the allowlist is fixed. Only the
      // configuration lock is left to take.
      if (lockConfiguration) {
         await beforeLock?.();
         await step("pin session defaults", () =>
            pinSessionDefaultsGlobally(connection),
         );
         await step("lock_configuration", () =>
            connection.runSQL("SET lock_configuration=true"),
         );
         markInstanceLocked(connection);
      }
      return;
   }
   await step("clear ambient S3 settings", () =>
      clearAmbientS3Settings(connection),
   );
   await preloadExcel(async (sql) => {
      await connection.runSQL(sql);
   });
   // The instance's own spill directory, which DuckDB admits by itself
   // when external access goes off: each instance has one of its own
   // ({@link openTimeLockdownOptions}), so no other instance's is reachable.
   const temp = await step("read temp_directory", () =>
      setting(connection, "temp_directory"),
   );
   const entries = new Set<string>();
   for (const prefix of [...allowedForLockdown(connection), ...allow]) {
      if (prefix) entries.add(asAllowEntry(prefix));
   }
   if (typeof temp === "string" && temp !== "") {
      entries.add(asAllowEntry(temp));
   }
   // Persistent secrets need nothing here: the instance opened with a secret
   // directory of its own that no allowlist names (openTimeLockdownOptions),
   // and DuckDB refuses to change secret settings once a secret exists.
   await step("extension auto-install and auto-load off", async () => {
      await connection.runSQL("SET autoinstall_known_extensions=false");
      await connection.runSQL("SET autoload_known_extensions=false");
   });
   // Start the secret manager while it can still read its directory: started
   // first after external access is off, it fails, and every later secret
   // lookup (a renewal, a scoped read) with it.
   await step("secret manager start", () =>
      runSQLBounded(connection, "SELECT count(*) FROM duckdb_secrets()"),
   );
   // With no URL allowed, httpfs has nothing to request.
   if ([...entries].some(hasUrlScheme)) {
      await step("CA bundle", () => pinHttpfsCaBundle(connection));
   }
   const files = [
      ...new Set([...paths, ...allowedFilesForLockdown(connection)]),
   ];
   await step("allowlist", async () => {
      await connection.runSQL(
         `SET allowed_directories=[${[...entries].map(duckdbLiteral).join(",")}]`,
      );
      if (files.length > 0) {
         await connection.runSQL(
            `SET allowed_paths=[${files.map(duckdbLiteral).join(",")}]`,
         );
      }
   });
   await step("enable_external_access=false", () =>
      connection.runSQL("SET enable_external_access=false"),
   );
   if (lockConfiguration) {
      await beforeLock?.();
      await step("pin session defaults", () =>
         pinSessionDefaultsGlobally(connection),
      );
      await step("lock_configuration", () =>
         connection.runSQL("SET lock_configuration=true"),
      );
      markInstanceLocked(connection);
   }
   if (motherDuck !== undefined) {
      // A read of the MotherDuck catalog once locked: a lock that cut the
      // connection off from MotherDuck fails here, by name, not on the first
      // query.
      await step("a catalog read after the lock", () =>
         runSQLBounded(
            connection,
            "SELECT count(*) FROM information_schema.schemata",
         ),
      );
   }
}

/**
 * A MotherDuck connection whose lockdown failed at `step`. MotherDuck under
 * the lockdown is untested (it needs a real account), so a failure names
 * MotherDuck and the step instead of serving a half-locked connection.
 */
export class MotherDuckLockdownError extends Error {
   constructor(connectionName: string, step: string, cause: unknown) {
      super(
         `MotherDuck connection '${connectionName}' could not be locked down ` +
            `(step: ${step}): ${cause instanceof Error ? cause.message : String(cause)}. ` +
            `Publisher does not serve a DuckDB connection it cannot lock; ` +
            `MotherDuck under the DuckDB lockdown is untested.`,
         { cause },
      );
      this.name = "MotherDuckLockdownError";
   }
}

/**
 * Make this session's `TimeZone` (Malloy's UTC) and `file_search_path` the
 * instance's defaults before a lock. Both are per-session settings, and a
 * connection that later joins the locked instance can no longer set them: it
 * inherits the instance's global value instead.
 */
async function pinSessionDefaultsGlobally(
   connection: DuckDBConnection,
): Promise<void> {
   await connection.runSQL("SET GLOBAL TimeZone='UTC'");
   const searchPath = await setting(connection, "file_search_path");
   if (typeof searchPath === "string" && searchPath !== "") {
      await connection.runSQL(
         `SET GLOBAL file_search_path=${duckdbLiteral(searchPath)}`,
      );
   }
}

/** Allowlist entries for reads through an attached `s3` or `gcs` secret. */
export function cloudStorageAllowPrefixes(type: string): string[] {
   switch (type) {
      case "s3":
         return ["s3://", "s3a://", "s3n://"];
      case "gcs":
         return ["gs://", "gcs://"];
      default:
         return [];
   }
}

/**
 * The directory of an Azure attachment's configured URL (a SAS URL's or a
 * service principal's file URL, its glob or file name and query dropped): the
 * prefix its reads stay under.
 */
export function azureAllowPrefix(url: string | undefined): string | undefined {
   if (!url) return undefined;
   const query = url.indexOf("?");
   let base = query >= 0 ? url.slice(0, query) : url;
   const lastSlash = base.lastIndexOf("/");
   const last = base.slice(lastSlash + 1);
   if (last.includes("*") || /\.[A-Za-z0-9]+$/.test(last)) {
      base = base.slice(0, lastSlash);
   }
   base = base.replace(/\/\*\*$/, "").replace(/\/+$/, "");
   return base.includes("://") ? `${base}/` : undefined;
}

/** A stable identity string for a setup description (sorted keys). */
export function setupIdentity(value: unknown): string {
   return canonicalJson(value);
}

// --- The statement gate on a locked instance ---------------------------------

/** Words that may stand between CREATE/DROP and SECRET. */
const SECRET_MODIFIERS = new Set([
   "or",
   "replace",
   "persistent",
   "temporary",
   "temp",
   "if",
   "not",
   "exists",
]);

/** Why a locked instance refuses a statement. */
export class DuckDBStatementRefusedError extends Error {
   constructor(reason: string) {
      super(
         `This DuckDB connection is locked down and refuses ${reason}. ` +
            `Publisher's DuckDB connections do not expose logging, profiling, ` +
            `SQL run from text, secret management, or catalog and settings ` +
            `introspection to SQL.`,
      );
      this.name = "DuckDBStatementRefusedError";
   }
}

/**
 * One lexical token of DuckDB SQL, with where it starts in the text. Comments
 * are kept, as text the gate re-reads. A `quoted` word was written `"…"`.
 */
type Token = { start: number } & (
   | { kind: "word"; value: string; quoted?: true }
   | { kind: "string"; value: string }
   | { kind: "comment"; value: string }
   | { kind: "punct"; value: string }
);

/**
 * Whitespace as DuckDB reads it, as the inside of a regular-expression
 * character class: tab, line feed, form feed, carriage return and space,
 * U+00A0, U+2000–U+200B, U+202F, U+205F, U+2060, U+3000 and U+FEFF; and a
 * vertical tab, which DuckDB skips before a statement and refuses inside
 * one. Not JavaScript's `\s`: DuckDB reads U+1680, U+2028 and U+2029 as
 * identifier characters. Checked against DuckDB (duckdb_lockdown.spec.ts).
 */
const DUCKDB_SPACE_CHARS =
   "\\t\\n\\v\\f\\r \\u00a0\\u2000-\\u200b\\u202f\\u205f\\u2060\\u3000\\ufeff";

const DUCKDB_SPACE = new RegExp(`[${DUCKDB_SPACE_CHARS}]`);

/** Whether `c` starts a DuckDB identifier: a letter, `_`, or non-ASCII other than whitespace. */
function isIdentStart(c: string): boolean {
   return /[A-Za-z_]/.test(c) || (c >= "\u0080" && !DUCKDB_SPACE.test(c));
}

/** Whether `c` continues a DuckDB identifier: as {@link isIdentStart}, or a digit or `$`. */
function isIdentChar(c: string): boolean {
   return /[0-9$]/.test(c) || isIdentStart(c);
}

/**
 * The `--` comment (ended by `\n` or `\r`) or nested block comment starting at
 * `i`, with its text and the index just past it; undefined when none starts
 * there. An unterminated block comment runs to the end.
 */
function commentAt(
   sql: string,
   i: number,
): { value: string; end: number } | undefined {
   const n = sql.length;
   if (sql[i] === "-" && sql[i + 1] === "-") {
      let end = i + 2;
      while (end < n && sql[end] !== "\n" && sql[end] !== "\r") end++;
      return { value: sql.slice(i + 2, end), end };
   }
   if (sql[i] === "/" && sql[i + 1] === "*") {
      let depth = 1;
      let end = i + 2;
      while (end < n && depth > 0) {
         if (sql[end] === "/" && sql[end + 1] === "*") {
            depth++;
            end += 2;
         } else if (sql[end] === "*" && sql[end + 1] === "/") {
            depth--;
            end += 2;
         } else {
            end++;
         }
      }
      return { value: sql.slice(i + 2, end), end };
   }
   return undefined;
}

/**
 * The first bare word of `sql` (lowercased) past leading whitespace and
 * comments, or undefined when it starts with anything else. Linear in the
 * text, and reads comments as the tokenizer does.
 */
export function firstDuckDBWord(sql: string): string | undefined {
   let i = 0;
   while (i < sql.length) {
      const comment = commentAt(sql, i);
      if (comment) {
         i = comment.end;
      } else if (DUCKDB_SPACE.test(sql[i])) {
         i++;
      } else {
         break;
      }
   }
   if (i >= sql.length || !isIdentStart(sql[i])) return undefined;
   let end = i + 1;
   while (end < sql.length && isIdentChar(sql[end])) end++;
   return sql.slice(i, end).toLowerCase();
}

/** The single-character escapes of an `E'…'` string, as DuckDB decodes them. */
const E_STRING_ESCAPES: Readonly<Record<string, string>> = {
   b: "\b",
   f: "\f",
   n: "\n",
   r: "\r",
   t: "\t",
};

/**
 * The character an `E'…'` string's backslash escape at `i` stands for, and
 * where the text after it starts, decoded as DuckDB decodes it: `\xHH` (one
 * or two hex digits), `\NNN` (one to three octal digits), `\b \f \n \r
 * \t`, and any other character standing for itself.
 */
function eStringEscapeAt(
   sql: string,
   i: number,
): { char: string; end: number } {
   const hex = /^x([0-9a-fA-F]{1,2})/.exec(sql.slice(i + 1, i + 4));
   if (hex) {
      return {
         char: String.fromCharCode(parseInt(hex[1], 16)),
         end: i + 2 + hex[1].length,
      };
   }
   const octal = /^[0-7]{1,3}/.exec(sql.slice(i + 1, i + 4));
   if (octal) {
      return {
         char: String.fromCharCode(parseInt(octal[0], 8)),
         end: i + 1 + octal[0].length,
      };
   }
   const next = sql[i + 1];
   return { char: E_STRING_ESCAPES[next] ?? next, end: i + 2 };
}

/**
 * DuckDB's lexical grammar, as far as the gate needs it: `--` comments (ended
 * by `\n` or `\r`, as DuckDB's scanner ends them) and nested block comments,
 * string literals (`'…'` with `''`, `E'…'` with backslash escapes,
 * `$tag$…$tag$` with any identifier characters in the tag, digits and
 * non-ASCII included), quoted identifiers (`"…"` with `""`) and bare words,
 * lowercased (DuckDB resolves both without regard to case), and everything
 * else one character of punctuation. Comments and strings are returned with
 * their text, which the gate re-reads as code: a construct this lexer reads
 * differently from DuckDB hides nothing.
 */
export function tokenizeDuckDBSQL(sql: string): Token[] {
   const tokens: Token[] = [];
   let i = 0;
   const n = sql.length;
   while (i < n) {
      const start = i;
      const c = sql[i];
      const comment = commentAt(sql, i);
      if (DUCKDB_SPACE.test(c)) {
         i++;
      } else if (comment) {
         tokens.push({ kind: "comment", value: comment.value, start });
         i = comment.end;
      } else if (
         c === "'" ||
         ((c === "e" || c === "E") && sql[i + 1] === "'")
      ) {
         const escapes = c !== "'";
         i += escapes ? 2 : 1;
         let value = "";
         while (i < n) {
            if (escapes && sql[i] === "\\" && i + 1 < n) {
               const escape = eStringEscapeAt(sql, i);
               value += escape.char;
               i = escape.end;
            } else if (sql[i] === "'" && sql[i + 1] === "'") {
               value += "'";
               i += 2;
            } else if (sql[i] === "'") {
               i++;
               break;
            } else {
               value += sql[i++];
            }
         }
         tokens.push({ kind: "string", value, start });
      } else if (c === "$" && dollarTagAt(sql, i) !== undefined) {
         const tag = dollarTagAt(sql, i)!;
         const end = sql.indexOf(tag, i + tag.length);
         const stop = end < 0 ? n : end;
         tokens.push({
            kind: "string",
            value: sql.slice(i + tag.length, stop),
            start,
         });
         i = end < 0 ? n : end + tag.length;
      } else if (c === '"') {
         i++;
         let value = "";
         while (i < n) {
            if (sql[i] === '"' && sql[i + 1] === '"') {
               value += '"';
               i += 2;
            } else if (sql[i] === '"') {
               i++;
               break;
            } else {
               value += sql[i++];
            }
         }
         tokens.push({
            kind: "word",
            value: value.toLowerCase(),
            start,
            quoted: true,
         });
      } else if (isIdentStart(c)) {
         let j = i + 1;
         while (j < n && isIdentChar(sql[j])) j++;
         tokens.push({
            kind: "word",
            value: sql.slice(i, j).toLowerCase(),
            start,
         });
         i = j;
      } else {
         tokens.push({ kind: "punct", value: c, start });
         i++;
      }
   }
   return tokens;
}

/**
 * The `$tag$` opening a dollar-quoted string at `i`, if one does: never with
 * a leading digit, since DuckDB reads `$1` as a parameter.
 */
function dollarTagAt(sql: string, i: number): string | undefined {
   let j = i + 1;
   if (/[0-9]/.test(sql[j] ?? "")) return undefined;
   // DuckDB's tag characters: any non-ASCII one, its spaces included; never `$`.
   while (j < sql.length && /[A-Za-z0-9_\u0080-\uffff]/.test(sql[j])) j++;
   return sql[j] === "$" ? sql.slice(i, j + 1) : undefined;
}

/**
 * Every word in `text`, read with no regard to comments, quotes or strings:
 * the lexer-independent view, so a refused name is found however the text
 * around it is quoted.
 */
function rawWords(text: string): string[] {
   return text.toLowerCase().match(RAW_WORD) ?? [];
}

/** A word for {@link rawWords}: split at whitespace as JavaScript or DuckDB reads it, JavaScript's `\s` too, to be conservative. */
const RAW_WORD = new RegExp(
   `(?:(?![\\s${DUCKDB_SPACE_CHARS}])[a-z0-9_$\\u0080-\\uffff])+`,
   "g",
);

/** A CREATE or DROP of a secret starting at `words[w]`, as `CREATE SECRET`/`DROP SECRET`. */
function secretStatementAt(words: string[], w: number): string | undefined {
   const verb = words[w];
   if (verb !== "create" && verb !== "drop") return undefined;
   let u = w + 1;
   while (u < words.length && SECRET_MODIFIERS.has(words[u])) u++;
   return words[u] === "secret" ? `${verb.toUpperCase()} SECRET` : undefined;
}

/**
 * Why `sql` must not run on a locked instance, read lexically, or undefined.
 * Two layers, both fail-closed: the raw words of the whole text (a refused
 * name anywhere, `IMPORT DATABASE`, a CREATE or DROP of a secret, an attached
 * database's Postgres system schema), and the tokens (a call of `query`, a
 * secret statement with comments between its words, and an attached
 * database's Postgres system schema with comments around its dot), where
 * comment and string text is re-read the same way, to any depth.
 */
/**
 * Whether `value` holds a URL (`az://`, `https://`, `s3://`, any scheme)
 * whose path has a `.` or `..` segment, percent-encoded or not. DuckDB's
 * `allowed_directories` and a secret's SCOPE compare the path as written,
 * while the object store resolves the segments, so `…/dir/../other/` would
 * pass a prefix check for `…/dir/` and read `…/other/`.
 */
export function remotePathHasDotSegment(value: string): boolean {
   // One pass, linear in the text. Each URL is read to the end of the text,
   // not to the next space or quote: a string token's value is the whole
   // literal (its doubled quotes unescaped), and a store reads a space or a
   // quote as part of a name. A path that has begun therefore stays open, with
   // any later URL inside it. Only HTTP gives `?` and `#` their meaning, and
   // they end its path; elsewhere they are part of a name.
   let schemeStart = -1; // the first letter of the scheme characters before `i`
   let hostStart = -1; // of the last URL seen, which `urlIsHttp` describes
   let urlIsHttp = false;
   let hostIsHttp = false;
   let inHost = false;
   let inHttpPath = false;
   let inOtherPath = false;
   for (let i = 0; i < value.length; i++) {
      if (i === hostStart) {
         inHost = true;
         hostIsHttp = urlIsHttp;
      }
      const c = value[i];
      if (/[a-z]/i.test(c)) {
         if (schemeStart < 0) schemeStart = i;
         continue;
      }
      if (/[0-9+.-]/.test(c)) continue;
      if (c === ":" && schemeStart >= 0 && value.startsWith("//", i + 1)) {
         hostStart = i + 3;
         urlIsHttp =
            i - schemeStart <= 5 &&
            /^https?$/i.test(value.slice(schemeStart, i));
      }
      schemeStart = -1;
      if (/[/\\?#]/.test(c)) {
         if (c === "?" || c === "#") inHttpPath = false;
         else if (inHost && hostIsHttp) inHttpPath = true;
         if (inHost && !hostIsHttp) inOtherPath = true;
         inHost = false;
      }
      if (!inHttpPath && !inOtherPath) continue;
      const separator = pathSeparatorLength(value, i);
      if (separator === 0) continue;
      const after = afterDotSegment(value, i + separator);
      if (after === undefined) continue;
      if (after === value.length || pathSeparatorLength(value, after) > 0) {
         return true;
      }
      if (inHttpPath && /[?#]/.test(value[after])) return true;
   }
   return false;
}

/** The length of the `/` or `\\` at `i`, percent-encoded or not; 0 when there is none. */
function pathSeparatorLength(value: string, i: number): number {
   if (value[i] === "/" || value[i] === "\\") return 1;
   return /^%(2f|5c)$/i.test(value.slice(i, i + 3)) ? 3 : 0;
}

/** Where the one or two dots at `i`, percent-encoded or not, end; undefined when there are none, or more. */
function afterDotSegment(value: string, i: number): number | undefined {
   let dots = 0;
   for (;;) {
      if (value[i] === ".") i += 1;
      else if (/^%2e$/i.test(value.slice(i, i + 3))) i += 3;
      else return dots === 1 || dots === 2 ? i : undefined;
      if (++dots > 2) return undefined;
   }
}

export function refusedOnLockedInstance(
   sql: string,
   callsParsed = false,
   depth = 0,
): string | undefined {
   const words = rawWords(sql);
   for (let w = 0; w < words.length; w++) {
      if (isIntrospectionName(words[w])) {
         return `'${words[w]}'`;
      }
      if (words[w] === "import" && words[w + 1] === "database") {
         return "IMPORT DATABASE";
      }
      const secret = secretStatementAt(words, w);
      if (secret) return secret;
   }
   const rawSchema = attachedSystemSchemaIn(sql);
   if (rawSchema) return `'${rawSchema}'`;
   const tokens = tokenizeDuckDBSQL(sql);
   const codeSchema = attachedSystemSchemaInParts(
      tokens
         .filter((token) => token.kind !== "comment")
         .map((token) =>
            token.kind === "word"
               ? { kind: "word" as const, value: token.value }
               : token.kind === "punct" && token.value === "."
                 ? { kind: "dot" as const, value: "." }
                 : { kind: "other" as const, value: token.value },
         ),
   );
   if (codeSchema) return `'${codeSchema}'`;
   const codeWords: string[] = [];
   let previous: Token | undefined; // the last token before `token` that is no comment
   let current: Token | undefined;
   for (let t = 0; t < tokens.length; t++) {
      const token = tokens[t];
      if (token.kind !== "comment") {
         previous = current;
         current = token;
      }
      if (
         (token.kind === "string" || token.kind === "word") &&
         remotePathHasDotSegment(token.value)
      ) {
         return "a remote path with a '.' or '..' segment, which could read outside the directory it names";
      }
      if (token.kind === "string" || token.kind === "comment") {
         if (depth < 8) {
            const inner = refusedOnLockedInstance(
               token.value,
               callsParsed,
               depth + 1,
            );
            if (inner) return inner;
         } else {
            return "SQL nested too deeply to read";
         }
         continue;
      }
      if (token.kind !== "word") continue;
      codeWords.push(token.value);
      if (!callsParsed && isRefusedOnlyAsCall(token.value)) {
         let n = t + 1;
         while (tokens[n]?.kind === "comment") n++;
         const next = tokens[n];
         if (
            (next?.kind === "punct" && next.value === "(") ||
            (previous?.kind === "word" &&
               (previous.value === "pragma" || previous.value === "call"))
         ) {
            return `'${token.value}'`;
         }
      }
   }
   for (let w = 0; w < codeWords.length; w++) {
      const secret = secretStatementAt(codeWords, w);
      if (secret) return secret;
      if (codeWords[w] === "import" && codeWords[w + 1] === "database") {
         return "IMPORT DATABASE";
      }
   }
   return undefined;
}

/**
 * Why DuckDB's own parser says `sql` must not run, or undefined. The parser
 * serializes SELECT statements only (`json_serialize_sql`, single_select.ts):
 * for those, every function and table it names, and the catalog and schema
 * of every table it reads, is checked; SQL it fails to
 * parse is refused (DuckDB would refuse it too); other statement kinds are
 * left to {@link refusedOnLockedInstance}, which reads every statement. A
 * build's SELECT is given to {@link assertStatementAllowed} first.
 */
function refusedByParser(parsed: ParsedSQL): string | undefined {
   if (parsed.error) {
      return /^parser/i.test(parsed.errorType ?? "")
         ? "SQL DuckDB's parser rejects"
         : undefined;
   }
   const name = introspectionCallInParse(parsed.statements);
   return name && `'${name}'`;
}

/**
 * The one statement Publisher itself may run past the gate, set only for the
 * span of the call that issues it (a storage secret's renewal). An
 * AsyncLocalStorage value belongs to the async chain that set it, so a caller
 * query in flight on the same instance, on its own chain, never sees it; and
 * it admits that exact text only, so nothing else on the renewal's own chain
 * passes either.
 */
const internalStatement = new AsyncLocalStorage<string>();

/**
 * Whether `sql` is the statement Publisher marked internal on this async
 * chain ({@link runAsInternalStatement}): that exact text, or that text after
 * the one `-- key="value"` line Malloy prepends for query metadata.
 */
function isInternalStatement(sql: string): boolean {
   const marked = internalStatement.getStore();
   if (marked === undefined) return false;
   if (sql === marked) return true;
   if (!sql.endsWith(marked)) return false;
   return /^-- [^\r\n]*\n$/.test(sql.slice(0, sql.length - marked.length));
}

/** Run `fn`, which issues exactly `sql`, with that statement admitted by the gate. */
export function runAsInternalStatement<T>(
   sql: string,
   fn: () => Promise<T>,
): Promise<T> {
   return internalStatement.run(sql, fn);
}

/**
 * Run Publisher's own `sql` on `connection`, admitted by the gate on a locked
 * instance: a read of the instance's own catalog (which databases are
 * attached, a DuckLake catalog's recorded settings) that caller and author SQL
 * may not make. Its rows are read whole, up to `maxRows`, or refused
 * ({@link runSQLBounded}).
 */
export function runInternalSQL<R>(
   connection: {
      runSQL(sql: string, options: { rowLimit: number }): Promise<R>;
   },
   sql: string,
   options?: { maxRows?: number },
): Promise<R> {
   return runAsInternalStatement(sql, () =>
      runSQLBounded(connection, sql, options),
   );
}

/**
 * Run Publisher's own statement `sql` (a `CREATE SECRET`, a commit message)
 * on `connection`, admitted by the gate on a locked instance. Its rows, if
 * any, are not read.
 */
export async function runInternalStatement(
   connection: { runSQL(sql: string): Promise<unknown> },
   sql: string,
): Promise<void> {
   await runAsInternalStatement(sql, async () => {
      await connection.runSQL(sql);
   });
}

/**
 * The span of a connection's own setup (Malloy's baseline and the operator's
 * setupSQL), which runs before any caller statement and may issue several
 * statements at once. Like {@link internalStatement}, it belongs to the setup's
 * own async chain: the caller statement that triggered the setup runs after
 * it, on the caller's chain, outside it.
 */
const operatorSetup = new AsyncLocalStorage<boolean>();

/**
 * Run a connection's own setup (`fn`) as operator setup. A failure in it is
 * marked as the session's, never a caller statement's (#2664).
 */
export function runAsOperatorSetup<T>(fn: () => Promise<T>): Promise<T> {
   return operatorSetup.run(true, fn).catch((err: unknown) => {
      throw markSessionSetupFailure(err);
   });
}

/** Malloy's own statement separator (its DuckDB dialect's `hackSplitComment`). */
const MALLOY_SPLIT = DUCKDB_STATEMENT_SEPARATOR;

/**
 * Refuse a Malloy-shaped SQL text (`runSQL`, `runSQLStream`) on a locked
 * instance unless every part Malloy splits off before the last is a macro
 * Malloy itself defines (`DROP MACRO` / `CREATE MACRO`), and the last part
 * (the query) is one the statement gate ({@link assertStatementAllowed})
 * admits: author or caller text that spells the separator can neither slip a
 * statement of its own in front of the query nor after it. Every check runs
 * before any part does, so a refused text runs nothing.
 */
async function assertMalloyParts(
   connection: unknown,
   sql: string,
): Promise<void> {
   if (!isConfigurationFrozen(connection) || operatorSetup.getStore()) return;
   if (!containsStatementSeparator(sql)) return;
   const parts = sql.split(MALLOY_SPLIT);
   await assertStatementAllowed(connection, parts[parts.length - 1]);
   for (const part of parts.slice(0, -1)) {
      const words = tokenizeDuckDBSQL(part)
         .filter((token) => token.kind === "word")
         .map((token) => token.value);
      const macro =
         (words[0] === "drop" && words[1] === "macro") ||
         (words[0] === "create" &&
            (words[1] === "macro" ||
               (words[1] === "or" &&
                  words[2] === "replace" &&
                  words[3] === "macro")));
      if (!macro) {
         throw ownRefusal(
            new DuckDBStatementRefusedError(
               "a statement placed before the query",
            ),
         );
      }
   }
}

const MAX_ADMITTED_STATEMENTS = 5_000;

/**
 * The texts {@link assertStatementAllowed} has admitted, as SHA-256 digests,
 * least recently used first: a dashboard sends the same SQL again and again,
 * and parsing it can cost more than a small query. DuckDB's parse of a text
 * depends on the text alone, so a text admitted on one is admitted always. No
 * SQL is kept, and nothing is remembered of a refusal or without a parse.
 */
class AdmittedStatements {
   private readonly digests = new Set<string>();

   /** Of the UTF-16 the text is held as: in UTF-8, two lone surrogates read as one text. */
   static digest(sql: string): string {
      return sha256Hex(Buffer.from(sql, "utf16le"));
   }

   has(digest: string): boolean {
      if (!this.digests.has(digest)) return false;
      this.add(digest);
      return true;
   }

   add(digest: string): void {
      this.digests.delete(digest);
      this.digests.add(digest);
      if (this.digests.size > MAX_ADMITTED_STATEMENTS) {
         this.digests.delete(this.digests.values().next().value!);
      }
   }
}
const admitted = new AdmittedStatements();

/** A connection with a check of its own for each statement it runs, its setupSQL included. */
export interface CheckedConnection {
   /** Throws to refuse the statement. */
   checkStatement?: (sql: string) => void;
}

/**
 * Refuse `sql` on `connection` unless it may run: by the connection's own
 * check, if it has one ({@link CheckedConnection}), and on a locked instance the
 * statements {@link refusedOnLockedInstance} or DuckDB's own parser
 * ({@link refusedByParser}) names are refused before they reach DuckDB. An
 * instance not locked (still in its own setup, or a server-owned build
 * session) runs only Publisher's SQL and is not gated. Author SQL inside a
 * model is held to one SELECT when the package loads
 * ({@link authorSqlRefusals}), and a caller's raw SQL at its route, so a
 * statement here may be several (Publisher's own build scripts are). Rejects
 * with a 503 when the parser has no memory left to judge `sql`; a statement
 * Publisher marked its own is not parsed, so never for one.
 */
export async function assertStatementAllowed(
   connection: unknown,
   sql: string,
): Promise<void> {
   (connection as CheckedConnection | undefined)?.checkStatement?.(sql);
   if (!isConfigurationFrozen(connection)) return;
   const digest = AdmittedStatements.digest(sql);
   if (admitted.has(digest)) return;
   if (isInternalStatement(sql)) return;
   const parsed = await judgeSQL(sql);
   const reason =
      refusedOnLockedInstance(sql, parsed.statements !== undefined) ??
      refusedByParser(parsed);
   if (reason) throw ownRefusal(new DuckDBStatementRefusedError(reason));
   // One statement per call for anything not Publisher's own (its setup, or a
   // script it marked by exact text): SQL a caller or an author shaped, a
   // build's CTAS of the author's query included, cannot end the statement
   // it is in and start another.
   if (!operatorSetup.getStore()) {
      // The parse above already read one SELECT. Only a NUL can make the count
      // differ from it, since the count reads the text up to the NUL.
      const count =
         parsed.statements?.length === 1 && !sql.includes("\0")
            ? 1
            : await countStatements(sql);
      if (count !== 1) {
         throw new DuckDBStatementRefusedError(
            count === undefined
               ? "SQL DuckDB's parser rejects"
               : `${count} statements in one call`,
         );
      }
      // Only what DuckDB judged: "not implemented" is its answer for a kind of
      // statement it does not serialize, and any other error is no answer.
      if (!parsed.error || parsed.errorType === "not implemented") {
         admitted.add(digest);
      }
   }
}

/**
 * Why author SQL in a compiled model would not run read-only on a DuckDB
 * connection, one line per refusal, judged from its `inventory`
 * (author_sql_inventory.ts): a `.sql()` source that is not one SELECT,
 * or a raw SQL expression (`sql_number()` and its siblings) that is not one
 * expression of one SELECT, so it cannot end the query Malloy builds around
 * it and start another statement. Decided by DuckDB's parser, for sources of
 * the DuckDB dialect only. Author SQL and `.table()`
 * paths that name an introspection function, a DuckLake metadata catalog or
 * an attached database's Postgres system schema (duckdb_introspection.ts) are
 * refused here too, at load, because a build session runs author SQL before
 * any lock would refuse it. Rejects with a 503 when the parser has no memory
 * left to judge one ({@link judgeSQL}).
 */
export async function authorSqlRefusals(
   modelPath: string,
   inventory: AuthorSqlInventory,
   options: {
      /**
       * The schemas author SQL on the connection of that name may name when
       * it is configured `managed`, undefined when it is not
       * (managed_catalog_scope.ts).
       */
      managedSchemas?: (
         connectionName: string,
      ) => Promise<ReadonlySet<string> | undefined>;
      /**
       * What SQL on the connection of that name may name when it is a
       * package's extract-bound connection (extracts/extract_binding.ts),
       * undefined when it is not. Its `.table()` paths are held to it here;
       * a `.sql()` source is held to it by the connection as it compiles,
       * and a `sql_*` expression as each statement runs.
       */
      extractScope?: (
         connectionName: string,
      ) => Promise<BoundCatalogScope | undefined>;
      /**
       * The schemas of the managed connection of that name that storage
       * destinations write into (connection_type.ts `publisherSchemasOf`):
       * model text on a managed connection no package extracts into reads
       * none of them, and no table at a version.
       */
      publisherSchemas?: (
         connectionName: string,
      ) => Promise<ReadonlySet<string>>;
      /** Told of each expression {@link toleratedExpression} lets load. */
      warn?: (warning: AuthorSqlWarning) => void;
      /** Looked at before each text is judged: rejects with its reason. */
      signal?: AbortSignal;
   } = {},
): Promise<string[]> {
   const { sqlSources, tablePaths, expressions, byConnection } = inventory;
   const refusals = (inventory.invalidCasts ?? []).map(
      (message) => `${modelPath}: ${message}.`,
   );
   const bound = new Map<string, BoundCatalogScope | undefined>();
   if (options.extractScope) {
      for (const { connection } of byConnection) {
         if (!bound.has(connection)) {
            bound.set(connection, await options.extractScope(connection));
         }
      }
   }
   for (const { connection, what, sql } of byConnection) {
      options.signal?.throwIfAborted();
      const scope = bound.get(connection);
      if (!scope) continue;
      const saved = await savedTargetRefusal(
         connection,
         what,
         sql,
         scope.targets,
      );
      if (saved.refused) refusals.push(`${modelPath}: ${saved.refused}`);
      if (saved.refused || saved.isTarget) continue;
      if (what !== "A .table() source") continue;
      const read = await boundCatalogReads(sql, scope);
      if ("refused" in read) {
         refusals.push(
            `${modelPath}: ${
               read.outOfScope
                  ? extractReadOutOfScopeMessage(what, connection, read.refused)
                  : managedCatalogMessage(what, connection, read.refused)
            }`,
         );
      }
   }
   if (options.managedSchemas) {
      const managed = new Map<string, ReadonlySet<string> | undefined>();
      for (const { connection, what, sql } of byConnection) {
         options.signal?.throwIfAborted();
         // An extract-bound connection's SQL is held above, to its own scope.
         if (bound.get(connection)) continue;
         if (!managed.has(connection)) {
            managed.set(connection, await options.managedSchemas(connection));
         }
         const schemas = managed.get(connection);
         if (!schemas) continue;
         const refusal = managedTextRefusal(
            await managedTextFact(connection, what, sql),
            {
               schemas,
               publisherSchemas:
                  (await options.publisherSchemas?.(connection)) ?? new Set(),
            },
         );
         if (refusal) refusals.push(`${modelPath}: ${refusal}`);
      }
   }
   const refuse = (what: string, sql: string, fix = "") => {
      const shown = sql.length > 120 ? `${sql.slice(0, 117)}...` : sql;
      refusals.push(
         `${modelPath}: ${what} on a DuckDB connection must read as one SELECT ` +
            `(raw SQL on a locked-down DuckDB connection runs only as a single ` +
            `SELECT), and this one does not: ${shown}${fix && `.${fix}`}`,
      );
   };
   const introspection = (what: string, name: string, fix = "") => {
      refusals.push(
         `${modelPath}: ${what} on a DuckDB connection names '${name}', which ` +
            `author SQL may not use: Publisher's DuckDB connections do not ` +
            `expose catalog and settings introspection, logging, profiling, ` +
            `SQL run from text, or an attached database beyond its tables, ` +
            `to SQL.${fix}`,
      );
   };
   const separator = (what: string, fix = "") => {
      refusals.push(
         `${modelPath}: ${what} on a DuckDB connection contains the DuckDB ` +
            `connector's statement separator comment, which the connector ` +
            `splits into separate statements wherever it appears (in a ` +
            `comment or a string literal too), so author SQL may not spell it.${fix}`,
      );
   };
   const held = async (connection: string) =>
      (await options.managedSchemas?.(connection)) !== undefined ||
      (await options.extractScope?.(connection)) !== undefined;
   for (const expression of expressions) {
      options.signal?.throwIfAborted();
      const { fragments, argCount, given } = expression;
      const what =
         given === undefined
            ? "a raw SQL expression"
            : `the default of given '${given}'`;
      const fix =
         given === undefined
            ? ""
            : ` A given's default is read as DuckDB SQL in every file that ` +
              `reads a DuckDB source. If it is written for another database, ` +
              `move the given to a file that reads no DuckDB source, itself ` +
              `or through an import.`;
      const shown = textOfExpression(fragments, argCount, " ? ");
      const tolerated = await toleratedExpression(expression, held);
      if (tolerated) {
         options.warn?.(tolerated);
         continue;
      }
      if (containsStatementSeparator(fragments.join(""))) {
         separator(what, fix);
         continue;
      }
      const name = introspectionIn(
         fragments.join(" "),
         (await judgeSQL(selectOfExpression(fragments, argCount))).statements,
      );
      if (name) {
         introspection(what, name, fix);
      } else if (
         !(await expressionReadsArgumentsAsValues(fragments, argCount))
      ) {
         refuse(what, `SELECT ${shown}`, fix);
      }
   }
   for (const sql of sqlSources) {
      options.signal?.throwIfAborted();
      if (containsStatementSeparator(sql)) {
         separator("a .sql() source");
         continue;
      }
      const name = introspectionIn(sql, (await judgeSQL(sql)).statements);
      if (name) introspection("a .sql() source", name);
      else if (!(await isOneSelect(sql))) refuse("a .sql() source", sql);
   }
   for (const tablePath of tablePaths) {
      options.signal?.throwIfAborted();
      if (containsStatementSeparator(tablePath)) {
         separator("a .table() source");
         continue;
      }
      // Malloy reads a DuckDB table path as written, after FROM.
      const name = introspectionIn(
         tablePath,
         (await judgeSQL(`SELECT * FROM ${tablePath}`)).statements,
      );
      if (name) introspection("a .table() source", name);
   }
   return refusals;
}

/** A raw SQL expression that loads with a warning ({@link toleratedExpression}). */
export interface AuthorSqlWarning {
   code: "raw-sql-minus-before-argument";
   message: string;
   at?: NonNullable<AuthorSqlExpression["inQuery"]>["at"];
}

/**
 * The warning for a raw SQL expression in a model-level query that has a `-`
 * directly before an argument, or undefined when it is judged as one in a
 * source is. The minus must be all that is wrong with it, and no connection it
 * runs on `held` to a managed scope. It reads as one expression because Malloy
 * writes a negative argument in brackets, so no value makes the minus a
 * comment (pinned in author_sql_places.spec.ts).
 */
async function toleratedExpression(
   expression: AuthorSqlExpression,
   held: (connection: string) => Promise<boolean>,
): Promise<AuthorSqlWarning | undefined> {
   const { fragments, argCount, inQuery } = expression;
   if (!inQuery || !minusBeforeArgument(expression)) return undefined;
   if (
      containsStatementSeparator(fragments.join("")) ||
      introspectionIn(
         fragments.join(" "),
         (await judgeSQL(selectOfExpression(fragments, argCount))).statements,
      ) ||
      !(await expressionReadsArgumentsAsValues(fragments, argCount, "read"))
   ) {
      return undefined;
   }
   for (const connection of inQuery.connections) {
      if (await held(connection)) return undefined;
   }
   const text = textOfExpression(fragments, argCount, " ? ").trim();
   const shown = text.length > 120 ? `${text.slice(0, 117)}...` : text;
   return {
      code: "raw-sql-minus-before-argument",
      at: inQuery.at,
      message:
         `a raw SQL expression in a query has a minus directly before an ` +
         `argument: ${shown}. In a dimension it would not load. Fix: put a ` +
         `space after the minus, or the argument in brackets.`,
   };
}

/** Whether DuckDB's parser reads `sql` as exactly one SELECT. */
async function isOneSelect(sql: string): Promise<boolean> {
   const parsed = await judgeSQL(sql);
   return !parsed.error && parsed.statements?.length === 1;
}

/**
 * Whether a raw SQL expression reads each of its arguments as a value. Each
 * argument stands as a column reference named with a fresh random nonce (so
 * no fragment can spell one), placed where Malloy places it (between, or
 * after, the fragments), with no space added around it. DuckDB's parser must
 * read the whole as exactly one SELECT, with every placeholder exactly once
 * as a column reference: an argument a fragment leaves inside a string, a
 * dollar quote or a comment, or after a `-` that a negative value would turn
 * into a comment, fails, since its value could end the statement at run time.
 */
async function expressionReadsArgumentsAsValues(
   fragments: string[],
   argCount: number,
   minusBeforeArgument: "refused" | "read" = "refused",
): Promise<boolean> {
   const nonce = randomBytes(8).toString("hex");
   if (fragments.some((fragment) => fragment.includes(nonce))) return false;
   const placeholder = (index: number) => `__arg_${nonce}_${index}__`;
   let text = "";
   for (let index = 0; index < Math.max(fragments.length, argCount); index++) {
      const fragment = index < fragments.length ? fragments[index] : "";
      if (
         index < argCount &&
         minusBeforeArgument === "refused" &&
         /-$/.test(fragment)
      ) {
         return false;
      }
      text += fragment;
      if (index < argCount) text += placeholder(index);
   }
   const parsed = await judgeSQL(`SELECT ${text}`);
   if (parsed.error || parsed.statements?.length !== 1) return false;
   // Malloy writes more SQL after the text on its last line, another raw SQL
   // expression's too, so the text may not end inside a comment.
   if (!(await isOneSelect(`SELECT (${text})`))) return false;
   const counts = new Map<string, number>();
   const walk = (node: unknown): void => {
      if (node === null || typeof node !== "object") return;
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      const record = node as Record<string, unknown>;
      if (
         record.class === "COLUMN_REF" &&
         Array.isArray(record.column_names) &&
         record.column_names.length === 1 &&
         typeof record.column_names[0] === "string"
      ) {
         const name = record.column_names[0];
         counts.set(name, (counts.get(name) ?? 0) + 1);
      }
      Object.values(record).forEach(walk);
   };
   walk(parsed.statements);
   for (let index = 0; index < argCount; index++) {
      if (counts.get(placeholder(index)) !== 1) return false;
   }
   // The nonce anywhere else in the parse (an alias, a string) is a fragment
   // shaping around the placeholder: refused.
   const mentions = JSON.stringify(parsed.statements).split(nonce).length - 1;
   return mentions === argCount;
}

let statementGateInstalled = false;

/**
 * Hold every statement a Publisher DuckDB connection runs to
 * {@link assertStatementAllowed}: `runDuckDBQuery` (which `runSQL` and
 * `runRawSQL` reach) and `runSQLStream`, the two ways SQL reaches the native
 * connection. Installed after the statement gate and hard close
 * (connection.ts), so the check runs first, on the issuing call's own async
 * chain, before anything is queued.
 */
export function installDuckDBStatementLockdown(): void {
   if (statementGateInstalled) return;
   statementGateInstalled = true;
   const proto = DuckDBConnectionClass.prototype as unknown as {
      runDuckDBQuery(sql: string): Promise<unknown>;
      runSQLStream(
         sql: string,
         options?: unknown,
      ): AsyncIterableIterator<unknown>;
   };
   const runDuckDBQuery = proto.runDuckDBQuery;
   const runSQLStream = proto.runSQLStream;
   if (
      typeof runDuckDBQuery !== "function" ||
      typeof runSQLStream !== "function"
   ) {
      // Fail closed: a reshaped db-duckdb must not leave locked instances
      // ungated without anyone noticing.
      throw new Error(
         "@malloydata/db-duckdb's internals changed shape: the DuckDB statement lockdown cannot be installed",
      );
   }
   // runSQL and fetchSelectSchema are DuckDBCommon's (the prototype's own
   // prototype): replaced there, so DuckDBConnection's own members stay as
   // duckdb_hard_close.ts audits them.
   const withMore = Object.getPrototypeOf(proto) as {
      runSQL(sql: string, options?: unknown): Promise<unknown>;
      fetchSelectSchema(sqlRef: { selectStr: string }): Promise<unknown>;
   };
   const runSQL = withMore.runSQL;
   const fetchSelectSchema = withMore.fetchSelectSchema;
   if (
      typeof runSQL !== "function" ||
      typeof fetchSelectSchema !== "function"
   ) {
      throw new Error(
         "@malloydata/db-duckdb's internals changed shape: the DuckDB statement lockdown cannot be installed",
      );
   }
   withMore.runSQL = async function (
      this: unknown,
      sql: string,
      options?: unknown,
   ) {
      await assertMalloyParts(this, sql);
      return runSQL.call(this, sql, options);
   };
   // A `.sql()` source on a locked instance is one SELECT (CTEs included),
   // decided by DuckDB's parser as for raw SQL (single_select.ts). Its schema
   // is read here when the model compiles, so a refused source fails the
   // model before any query runs it.
   withMore.fetchSelectSchema = async function (
      this: unknown,
      sqlRef: { selectStr: string },
   ) {
      if (isConfigurationFrozen(this)) {
         await assertSingleSelect(
            (this as { name?: string }).name ?? "duckdb",
            sqlRef.selectStr,
            "locked-down DuckDB connection",
         ).catch((error) => {
            // Not where the parser had no memory to judge it.
            throw error instanceof BadRequestError ? ownRefusal(error) : error;
         });
      }
      return fetchSelectSchema.call(this, sqlRef);
   };
   proto.runDuckDBQuery = async function (this: unknown, sql: string) {
      await assertStatementAllowed(this, sql);
      return runDuckDBQuery.call(this, sql);
   };
   proto.runSQLStream = async function* (
      this: unknown,
      sql: string,
      options?: unknown,
   ): AsyncIterableIterator<unknown> {
      await assertMalloyParts(this, sql);
      // The last part is what Malloy streams (the parts before it run through
      // runDuckDBQuery, which checks each one).
      const parts = sql.split(MALLOY_SPLIT);
      await assertStatementAllowed(this, parts[parts.length - 1]);
      yield* runSQLStream.call(this, sql, options);
   };
}
