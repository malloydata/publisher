#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Writes schema_history.json: for every release whose declared publisher.db
// schema differs from the release before it, the DDL that release's boot ran
// (its CREATE TABLE and CREATE INDEX statements, as written in its
// storage/duckdb/schema.ts) and the shape that DDL builds in an empty DuckDB.
// The migration specs build each era's store from the DDL and compare shapes.
//
//   bun tests/fixtures/stores/generate_schema_history.ts   # from packages/server
//
// Needs the repository's release tags (`git fetch --tags`). Releases from
// 0.18.10 on carry the migration ledger and are not read: their schema is
// what src/storage/migrations declares.

import { DuckDBInstance } from "@duckdb/node-api";
import { execFileSync } from "child_process";
import { writeFileSync } from "fs";
import path from "path";
import { shapeKeys } from "./schema_history";

const SCHEMA = "packages/server/src/storage/duckdb/schema.ts";
const LAST_BEFORE_LEDGER = "v0.18.10";

function git(...args: string[]): string {
   return execFileSync("git", args, {
      encoding: "utf8",
      maxBuffer: 64 * 1024 * 1024,
      stdio: ["ignore", "pipe", "ignore"],
   });
}

function semver(tag: string): number[] {
   return tag.replace(/^v/, "").split(".").map(Number);
}

function compare(a: string, b: string): number {
   const [x, y] = [semver(a), semver(b)];
   for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] - y[i];
   return 0;
}

/** The CREATE TABLE and CREATE INDEX statements a release's schema.ts runs. */
function statementsOf(source: string): string[] {
   // Expand `for (const table of ["a", "b"]) { … ${table} … }`.
   const expanded = source.replace(
      /for \(const table of \[([^\]]*)\]\) \{([\s\S]*?CREATE TABLE IF NOT EXISTS \$\{table\}[\s\S]*?`\);)\s*\}/g,
      (_m, list: string, body: string) =>
         list
            .split(",")
            .map((s) => s.trim().replace(/"/g, ""))
            .filter(Boolean)
            .map((t) => body.replace(/\$\{table\}/g, t))
            .join("\n"),
   );
   const tables = [
      ...expanded.matchAll(/`\s*(CREATE TABLE IF NOT EXISTS[\s\S]*?)`/g),
   ].map((m) =>
      m[1]
         .replace(/\n\s*--[^\n]*/g, "")
         .replace(/\s+/g, " ")
         .trim(),
   );
   const indexes = [
      ...expanded.matchAll(/"(CREATE (?:UNIQUE )?INDEX IF NOT EXISTS [^"]+)"/g),
   ].map((m) => m[1]);
   return [...tables, ...indexes];
}

/** Run `ddl` in a fresh database, parents before children. */
export async function shapeOf(ddl: string[]): Promise<Record<string, string>> {
   const instance = await DuckDBInstance.create(":memory:");
   const connection = await instance.connect();
   try {
      let pending = ddl.slice();
      for (let round = 0; pending.length > 0; round++) {
         const failed: string[] = [];
         for (const statement of pending) {
            try {
               await connection.run(statement);
            } catch (err) {
               if (round > 5) throw err;
               failed.push(statement);
            }
         }
         pending = failed;
      }
      return await shapeKeys((q) =>
         connection
            .runAndReadAll(q)
            .then((r) => r.getRowObjectsJS() as Record<string, unknown>[]),
      );
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

if (import.meta.main) {
   const root = git("rev-parse", "--show-toplevel").trim();
   const tags = git("tag", "--list", "v*")
      .split("\n")
      .filter((t) => /^v\d+\.\d+\.\d+$/.test(t))
      .filter((t) => compare(t, LAST_BEFORE_LEDGER) <= 0)
      .sort(compare);
   const eras: Array<{
      release: string;
      ddl: string[];
      shape: Record<string, string>;
   }> = [];
   let previous = "";
   for (const tag of tags) {
      let source: string;
      try {
         source = git("-C", root, "show", `${tag}:${SCHEMA}`);
      } catch {
         continue; // before publisher.db existed
      }
      const ddl = statementsOf(source);
      const shape = await shapeOf(ddl);
      const key = JSON.stringify(shape);
      if (key !== previous) {
         eras.push({ release: tag.replace(/^v/, ""), ddl, shape });
         previous = key;
      }
   }
   const out = path.join(import.meta.dir, "schema_history.json");
   writeFileSync(out, `${JSON.stringify({ eras }, null, 1)}\n`);
   console.log(
      `${eras.length} schema eras: ${eras.map((e) => e.release).join(", ")}`,
   );
}
