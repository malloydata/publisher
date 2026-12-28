// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml): an in-memory DuckDB belongs to one spec
 * file.
 *
 * db-duckdb pools connections with equal settings into one instance for as
 * long as any of them is open. `bun test ./src` is one process, so every
 * `new DuckDBConnection(name, ":memory:")` was one database: a spec that never
 * closed its connection left its tables to each later spec, whose
 * `CREATE TABLE t` then failed, or which read another spec's columns,
 * depending on the order of the files.
 *
 * Here the pool's key also names the running spec file, for an in-memory
 * database opened in the process's own directory. Connections of one spec
 * still share, as the driver has it. One with a directory of its own, such as
 * a package's sandbox, has that directory in its key already. What a spec
 * leaves open is closed after the next file's first test
 * (duckdb_test_threads.ts).
 *
 * The key is changed where the driver builds it, before
 * duckdb_instance_sharing.ts reads it. Production never loads this, and there
 * a package's or environment's connection names its scope in the key.
 */

import { createRequire } from "module";
import * as path from "path";

type Config = { databasePath?: string; workingDirectory?: string };

const load = createRequire(import.meta.url);
// The driver calls the builder through its module's exports.
const configModule = load(
   path.join(
      path.dirname(load.resolve("@malloydata/db-duckdb")),
      "duckdb_config.js",
   ),
) as { buildDuckDBShareKey: (config: Config) => string };

/** Whether `key` is the pool's key of a spec file's in-memory database, and that file is not the running one. */
export const isOfEndedSpec = (key: string): boolean =>
   key.includes(":spec:") && !key.includes(`:spec:${Bun.main}`);

const buildShareKey = configModule.buildDuckDBShareKey;
configModule.buildDuckDBShareKey = (config) => {
   const key = buildShareKey(config);
   const inProcessDirectory =
      config.workingDirectory === undefined ||
      path.resolve(config.workingDirectory) === process.cwd();
   return config.databasePath === ":memory:" && inProcessDirectory
      ? `${key}:spec:${Bun.main}`
      : key;
};
