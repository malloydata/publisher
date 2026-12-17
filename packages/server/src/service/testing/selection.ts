// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * CI selection (T6): what a run selects beyond names, tags and paths.
 *
 * Every test has a content address: a hash of its declaration, the text of
 * every model file it reaches through `import`, its golden file, its fixture
 * set's files and the runner's version. Two runs that see the same address
 * would see the same answer, so:
 *
 *  - `changed` selects the tests whose address differs from their last
 *    green result, and the tests with none: dbt's `state:modified+`, with no
 *    production manifest and no warehouse.
 *  - `last-failed` selects the tests whose last result did not pass.
 *  - `--check-tests-shard i/n` runs the i-th of n slices, split by address,
 *    so a test lands in the same slice on every machine while unchanged.
 *
 * The state file holds each test's last address and outcome. A run writes
 * the tests it ran and keeps every other entry.
 */

import crypto from "crypto";
import fs from "fs";
import os from "os";
import path from "path";
import { SERVER_VERSION } from "../../version";
import { goldenPath } from "./execute";
import type { TestDeclaration } from "./test_note";

/** The selectors this module answers; every other one is a name, tag or path. */
export const CHANGED = "changed";
export const LAST_FAILED = "last-failed";

/** One test's last outcome, under its key. */
export interface StateEntry {
   address: string;
   status: string;
   ranAt: string;
}

export interface TestState {
   version: 1;
   tests: Record<string, StateEntry>;
}

/**
 * A test's key in the state: the run's mode, and its environment, package
 * and name. A fixture result and a data result of one test are kept apart, so
 * a fixture pass never hides the last data failure from `last-failed`.
 */
export function stateKey(
   on: "fixtures" | "data",
   environment: string,
   pkg: string,
   name: string,
) {
   return JSON.stringify([on, environment, pkg, name]);
}

const IMPORT = /^\s*import\s+(?:\{[^}]*\}\s*from\s+)?["']([^"']+)["']/gm;

/**
 * Malloy text with its comments blanked (`/* … *\/`, `//`, `--`), strings
 * kept, so an import written with a comment inside it is still found.
 */
function withoutComments(text: string): string {
   return text.replace(
      /("(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*')|\/\*[\s\S]*?\*\/|(?:\/\/|--)[^\n]*/g,
      (all, quoted: string | undefined) => quoted ?? all.replace(/[^\n]/g, " "),
   );
}

/** Every file `file` reaches through `import`, itself included, by path. */
function reachedFiles(file: string, seen = new Set<string>()): Set<string> {
   if (seen.has(file)) return seen;
   seen.add(file);
   let text: string;
   try {
      text = fs.readFileSync(file, "utf8");
   } catch {
      return seen;
   }
   for (const match of withoutComments(text).matchAll(IMPORT)) {
      const target = match[1];
      // A URL import (`https://…`) is not a file of the package.
      if (/^[a-z][a-z0-9+.-]*:\/\//i.test(target)) continue;
      reachedFiles(path.resolve(path.dirname(file), target), seen);
   }
   return seen;
}

function filesUnder(dir: string): string[] {
   const out: string[] = [];
   let entries: fs.Dirent[];
   try {
      entries = fs.readdirSync(dir, { withFileTypes: true });
   } catch {
      return out;
   }
   for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...filesUnder(full));
      else out.push(full);
   }
   return out;
}

/** A declaration as it bears on the answer: everything but where it is written. */
function declarationText(test: TestDeclaration): string {
   const { at: _at, ...rest } = test;
   return JSON.stringify(rest);
}

/**
 * A test's content address. `fixtureDir` is its fixture set's directory, on
 * a fixture run.
 */
export function contentAddress(args: {
   test: TestDeclaration;
   packageDir: string;
   modelPath: string;
   fixtureDir?: string;
   /** The `publisher.json` givens a data run reads, which decide its verdict too. */
   givens?: Record<string, unknown>;
   /**
    * A data run's connection settings: a test whose code is unchanged but
    * whose connection now reads another database is a changed test. New
    * rows in the same database are not seen (docs/testing.md).
    */
   connections?: string;
}): string {
   const hash = crypto.createHash("sha256");
   const add = (label: string, body: string | Buffer) => {
      const bytes = typeof body === "string" ? Buffer.from(body) : body;
      hash.update(`${label}\0${bytes.length}\0`);
      hash.update(bytes);
      hash.update("\0");
   };
   add("runner", SERVER_VERSION);
   add("test", declarationText(args.test));
   if (args.givens && Object.keys(args.givens).length > 0) {
      add(
         "givens",
         JSON.stringify(
            Object.keys(args.givens)
               .sort()
               .map((k) => [k, args.givens![k]]),
         ),
      );
   }
   if (args.connections !== undefined) add("connections", args.connections);
   const files = [
      ...reachedFiles(path.resolve(args.packageDir, args.modelPath)),
   ];
   const check = args.test.check;
   if (check.kind === "query" && check.expect.kind === "file") {
      // Only a golden inside the package is read; the run reports any other.
      const golden = goldenPath(args.packageDir, check.expect.file);
      if (golden !== undefined) files.push(golden);
   }
   if (args.fixtureDir) files.push(...filesUnder(args.fixtureDir));
   // Bytes, not decoded text: two binary fixtures (Parquet) that differ only
   // in bytes UTF-8 cannot decode would otherwise hash alike.
   for (const file of [...new Set(files)].sort()) {
      let body: Buffer;
      try {
         body = fs.readFileSync(file);
      } catch {
         body = Buffer.from("\0missing");
      }
      add(path.relative(args.packageDir, file), body);
   }
   return hash.digest("hex");
}

/** Whether a test's last result was a pass: what `changed` may skip. */
function green(entry: StateEntry | undefined): boolean {
   return entry?.status === "passed" || entry?.status === "xfailed";
}

/** Whether `selector` (`changed`, `last-failed`) selects a test at `address`. */
export function selectsByState(
   selector: string,
   address: string,
   entry: StateEntry | undefined,
): boolean | undefined {
   if (selector === CHANGED) return !green(entry) || entry!.address !== address;
   if (selector === LAST_FAILED)
      return entry !== undefined && !green(entry) && entry.status !== "skipped";
   return undefined;
}

/** `i/n`, read; throws with the form when it is not. */
export function parseShard(text: string): { index: number; count: number } {
   const match = /^(\d+)\/(\d+)$/.exec(text.trim());
   const index = match ? Number(match[1]) : NaN;
   const count = match ? Number(match[2]) : NaN;
   if (
      !match ||
      !Number.isSafeInteger(index) ||
      !Number.isSafeInteger(count) ||
      count < 1 ||
      index < 1 ||
      index > count
   ) {
      throw new Error(
         `--check-tests-shard takes i/n with 1 <= i <= n (for example 2/4); got "${text}"`,
      );
   }
   return { index, count };
}

/** Whether the test at `address` is in the shard. */
export function inShard(
   address: string,
   shard: { index: number; count: number },
): boolean {
   return parseInt(address.slice(0, 12), 16) % shard.count === shard.index - 1;
}

/** Where the state lives when no path is given: under the temp directory, per config. */
export function defaultStatePath(configPath: string): string {
   const id = crypto
      .createHash("sha256")
      .update(path.resolve(configPath))
      .digest("hex")
      .slice(0, 16);
   return path.join(os.tmpdir(), "publisher-tests", `${id}.json`);
}

export function readState(file: string): TestState {
   try {
      const raw = JSON.parse(fs.readFileSync(file, "utf8")) as TestState;
      if (raw?.version === 1 && raw.tests && typeof raw.tests === "object") {
         return raw;
      }
   } catch {
      // No state yet, or one this runner cannot read: every test is new.
   }
   return { version: 1, tests: {} };
}

/** How long a writer waits for another's lock before it gives up. */
const LOCK_WAIT_MS = 10_000;
/** A lock older than this was left by a writer that died: it is taken over. */
const LOCK_STALE_MS = 60_000;

function sleepSync(ms: number): void {
   Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function errorCode(error: unknown): string | undefined {
   return (error as NodeJS.ErrnoException).code;
}

/**
 * Take over a stale lock, the one observed and no other: it is renamed
 * aside (one writer's rename wins), and when what was renamed is not the
 * lock that was judged stale (another writer took the stale one over and
 * made its own), that live lock is put back. True when the stale lock is
 * gone, by this writer or another.
 */
function takeOverStale(lock: string, staleToken: string): boolean {
   const aside = `${lock}.${process.pid}.${crypto.randomBytes(6).toString("hex")}`;
   try {
      fs.renameSync(lock, aside);
   } catch (error) {
      if (errorCode(error) === "ENOENT") return true;
      throw error;
   }
   if (fs.readFileSync(aside, "utf8") === staleToken) {
      fs.rmSync(aside, { force: true });
      return true;
   }
   // A live lock: restore it unless a writer has made another since.
   try {
      fs.linkSync(aside, lock);
   } catch (error) {
      if (errorCode(error) !== "EEXIST") throw error;
   }
   fs.rmSync(aside, { force: true });
   return true;
}

/** Run `fn` holding `file`'s lock, so two shards' writes do not interleave. */
function withLock<T>(file: string, fn: () => T): T {
   const lock = `${file}.lock`;
   const token = `${process.pid}.${crypto.randomBytes(8).toString("hex")}`;
   const deadline = Date.now() + LOCK_WAIT_MS;
   for (;;) {
      try {
         fs.writeFileSync(lock, token, { flag: "wx" });
         break;
      } catch (error) {
         if (errorCode(error) !== "EEXIST") throw error;
      }
      let stale: string | undefined;
      try {
         if (Date.now() - fs.statSync(lock).mtimeMs > LOCK_STALE_MS) {
            stale = fs.readFileSync(lock, "utf8");
         }
      } catch (error) {
         // Gone between the open and the stat: try again at once.
         if (errorCode(error) !== "ENOENT") throw error;
         continue;
      }
      if (stale !== undefined && takeOverStale(lock, stale)) continue;
      if (Date.now() > deadline) {
         throw new Error(`another run holds ${lock}`);
      }
      sleepSync(25);
   }
   try {
      return fn();
   } finally {
      // Ours only: a lock another writer took over after this one went
      // stale is theirs.
      try {
         if (fs.readFileSync(lock, "utf8") === token) {
            fs.rmSync(lock, { force: true });
         }
      } catch {
         // already gone
      }
   }
}

/**
 * Record what a run learned: `updates` over the state as it is on disk now,
 * not as the run read it, so shards that run at once each keep their own
 * results and every entry neither ran.
 */
export function writeState(
   file: string,
   updates: Record<string, StateEntry>,
): void {
   fs.mkdirSync(path.dirname(file), { recursive: true });
   withLock(file, () => {
      const current = readState(file);
      const next: TestState = {
         version: 1,
         tests: { ...current.tests, ...updates },
      };
      const tmp = `${file}.${process.pid}.tmp`;
      fs.writeFileSync(tmp, `${JSON.stringify(next, null, 2)}\n`);
      fs.renameSync(tmp, file);
   });
}
