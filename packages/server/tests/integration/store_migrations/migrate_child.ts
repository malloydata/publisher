#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A second process for store_upgrade.integration.spec.ts: opens the store at
// argv[2], migrates it, prints one `MIGRATED <json>` line and exits.
// With argv[3] = "hold-at-<id>", migration <id> applies its statements and
// then prints `HELD <id>` and never returns, inside its transaction, so the
// parent can SIGKILL the process at that point.

import { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { MIGRATIONS } from "../../../src/storage/migrations/index";
import type { Migration } from "../../../src/storage/migrations/migration";
import { migrate } from "../../../src/storage/migrations/runner";

const [dbPath, mode] = process.argv.slice(2);
const hold = /^hold-at-(\d+)$/.exec(mode ?? "");
const migrations: Migration[] = MIGRATIONS.map((m) =>
   hold && m.id === Number(hold[1])
      ? {
           ...m,
           run: async (tx, applyStatements) => {
              if (m.run) await m.run(tx, applyStatements);
              else await applyStatements();
              process.stdout.write(`HELD ${m.id}\n`);
              await new Promise(() => undefined);
           },
        }
      : m,
);

const db = new DuckDBConnection(dbPath);
await db.initialize();
const result = await migrate(db, migrations);
await db.close();
process.stdout.write(`MIGRATED ${JSON.stringify(result)}\n`);
