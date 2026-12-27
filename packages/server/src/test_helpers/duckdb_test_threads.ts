// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml): keep the DuckDB instances a serial
 * `bun test ./src` opens from exhausting the process's threads.
 *
 * DuckDB starts a pool of about one thread per core for each instance. Specs
 * across a serial run used to leave hundreds of instances open (about 650
 * measured locally, ~12,000 threads at 18 cores), and the process ran out of
 * threads: DuckDB's "thread constructor failed: Resource temporarily
 * unavailable" escapes native code as Bun's "panic: A C++ exception occurred",
 * which killed macOS CI runs mid-suite. Two measures:
 *
 * 1. Each instance a test opens without its own `threads` setting gets two
 *    threads (override with PUBLISHER_TEST_DUCKDB_THREADS), and without its
 *    own `async_threads` as many async I/O threads as it has threads: DuckDB
 *    2.0 otherwise starts four per CPU for each instance (72 at 18 cores).
 *    Production caps instances too, at PUBLISHER_DUCKDB_THREADS
 *    (duckdb_instance_sharing.ts); this lower cap applies first.
 * 2. After each test, an instance whose directory a spec has already removed
 *    is closed, and so is an in-memory one of a spec file that has ended
 *    (memory_database_per_spec.ts). Most leaked instances are the per-package `duckdb` sandboxes
 *    of environments a spec built in a temp directory, removed on teardown,
 *    and never closed; nothing can use them once the directory is gone. Bun
 *    runs a preload's `afterAll` once per run, not once per file, so the
 *    directory is the signal that a spec is done with an instance. This
 *    bounds open instances (about 650 at the end of a run became 5) more than
 *    threads: a closed instance keeps its pool until its node-api connections
 *    are collected (db-duckdb's note in `detachInstance`), so the cap in (1)
 *    is what keeps the run alive.
 *
 *    Closing waits for every `init()` still in flight. A connection starts
 *    `init()` in its constructor, and nothing awaits it until the first query,
 *    so a spec that stubs `runSQL` closes connections whose `DuckDBInstance`
 *    is still being created or connected to. db-duckdb's `close()` does not
 *    wait for it either, so the instance lands in `activeDBs` after the close.
 *    Closing that instance while a `connect()` on it is running natively frees
 *    the database under the connect: Bun segfaults (SIGSEGV, SIGILL after
 *    Bun's panic, exit 3 on Windows), at a random point after the spec. That
 *    took down the unit suite on all three CI platforms, right after
 *    extension_fetch_policy.spec.ts, which stubs `runSQL` and reopens one
 *    directory test after test.
 *
 * Production never loads this.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { resetLivenessStateForTests } from "./liveness_state";
import { isOfEndedSpec } from "./memory_database_per_spec";
import { resetDuckDBDeathForTests } from "../service/duckdb/duckdb_hard_close";

// A test run is a test process whatever the shell exported: `bun test`
// supplies NODE_ENV=test only when it is unset, and every test seam
// (test_seam.ts), including the reset below, throws without it.
process.env.NODE_ENV = "test";

const cap = process.env.PUBLISHER_TEST_DUCKDB_THREADS ?? "2";

type ActiveDB = (typeof DuckDBConnection.activeDBs)[string];
type Internals = {
   shareKey: string;
   normalized?: { databasePath?: string; workingDirectory?: string };
   init(): Promise<void>;
   buildInstanceOptions(opts?: unknown): Record<string, string>;
};
const proto = DuckDBConnection.prototype as unknown as Internals;

const buildInstanceOptions = proto.buildInstanceOptions;
proto.buildInstanceOptions = function (
   this: Internals,
   opts?: unknown,
): Record<string, string> {
   const options = buildInstanceOptions.call(this, opts);
   if (options["threads"] === undefined) options["threads"] = cap;
   if (options["async_threads"] === undefined) {
      options["async_threads"] = options["threads"];
   }
   return options;
};

/** The directory each open instance belongs to: its file's, or its root. */
const directoryOf = new WeakMap<ActiveDB, string>();
/** Every `init()` that has not settled: each may be creating or connecting. */
const pendingInits = new Set<Promise<void>>();
const init = proto.init;
proto.init = function (this: Internals): Promise<void> {
   const { databasePath, workingDirectory } = this.normalized ?? {};
   const directory =
      databasePath &&
      databasePath !== ":memory:" &&
      path.isAbsolute(databasePath)
         ? path.dirname(databasePath)
         : workingDirectory;
   const pending = init.call(this).then(() => {
      const activeDB = DuckDBConnection.activeDBs[this.shareKey];
      if (activeDB && directory && !directoryOf.has(activeDB)) {
         directoryOf.set(activeDB, directory);
      }
   });
   const settled = () => pendingInits.delete(pending);
   pendingInits.add(pending);
   pending.then(settled, settled);
   return pending;
};

afterEach(async () => {
   resetDuckDBDeathForTests();
   resetLivenessStateForTests();
   while (pendingInits.size > 0) await Promise.allSettled([...pendingInits]);
   for (const [key, activeDB] of Object.entries(DuckDBConnection.activeDBs)) {
      const directory = directoryOf.get(activeDB);
      const removed = directory !== undefined && !fs.existsSync(directory);
      if (!removed && !isOfEndedSpec(key)) continue;
      try {
         activeDB.instance.closeSync();
      } catch {
         // Best effort: nothing can reach the instance either way.
      }
      delete DuckDBConnection.activeDBs[key];
   }
});
