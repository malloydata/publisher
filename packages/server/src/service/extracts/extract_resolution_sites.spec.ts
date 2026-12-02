// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every place the server resolves a connection by name, enumerated, and
 * each one's answer for a package that declares extracts: it never hands
 * back the managed database's own `main.<target>` as the extract.
 *
 * The scan finds every `getMalloyConnection(` and `lookupConnection(` call in
 * the server's source (specs and test helpers aside) and holds each file to
 * a reviewed count and the reason its calls are safe. A new call site fails
 * here until someone decides which of these it is:
 *
 * - `package`: resolves through the package's own config, whose binder
 *   answers a declaring package's connection with its bound connection
 *   (extract_binding.ts): a target compiles to the extract's table, and
 *   every statement passes the bound connection's check.
 * - `load`: the load pool's compile connections, the same binder per job
 *   (`compileConnections`), or the worker's proxy to them.
 * - `served-copy`: a served copy's destination by alias, else the package's
 *   own config; its same-catalog move refuses a declared target's name
 *   (extract_target_denial.ts).
 * - `destination`: a storage destination's own tables, never a `.table()`
 *   path an author wrote; the bound connection's own destination lookup is
 *   under its per-statement check.
 * - `environment`: the environment's own connections, with no package
 *   identity: they read the database as it is, under no package's name, and
 *   never as any package's extract.
 * - `route`: the connection routes; at package scope the route policy
 *   (extract_route_policy.ts) refuses raw SQL on a bound connection and a
 *   declared target's table, checked below method by method.
 *
 * `storage=` builds read their source through the environment's API
 * connection, not a Malloy lookup, so they are checked separately: the
 * refusal runs before the source connection is resolved.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = path.resolve(import.meta.dir, "../..");

type Kind =
   | "package"
   | "load"
   | "served-copy"
   | "destination"
   | "environment"
   | "route"
   | "test-support";

/** Each file's resolution calls: how many, and why each is safe. */
const SITES: Record<string, { count: number; kind: Kind[] }> = {
   "controller/connection.controller.ts": { count: 12, kind: ["route"] },
   "package_load/package_load_pool.ts": { count: 5, kind: ["load"] },
   "package_load/package_load_worker.ts": { count: 1, kind: ["load"] },
   "service/connection.ts": { count: 4, kind: ["environment"] },
   "service/environment.ts": {
      count: 3,
      kind: ["environment", "destination"],
   },
   "service/entities/index_reach_record.ts": { count: 1, kind: ["package"] },
   "service/entities/test_support.ts": { count: 1, kind: ["test-support"] },
   "service/extracts/extract_binding.ts": { count: 1, kind: ["destination"] },
   "service/materialization/binding_lifecycle.ts": {
      count: 1,
      kind: ["destination"],
   },
   "service/materialization/plan/build_plan_compile.ts": {
      count: 2,
      kind: ["package"],
   },
   "service/materialization/plan/build_plan.ts": {
      count: 1,
      kind: ["package"],
   },
   "service/materialization/run/materialization_service.ts": {
      count: 2,
      kind: ["package"],
   },
   // The environment's lookup only when no package is loaded, to drop a
   // stored table by its recorded name.
   "service/materialization/run/reclaimer.ts": {
      count: 2,
      kind: ["package", "environment"],
   },
   "service/materialization/serve/served_copy_config.ts": {
      count: 2,
      kind: ["served-copy"],
   },
   "service/model.ts": { count: 1, kind: ["package"] },
   "service/package.ts": { count: 12, kind: ["package"] },
   "service/same_catalog_destination.ts": {
      count: 2,
      kind: ["served-copy"],
   },
   "service/same_catalog_tables.ts": { count: 2, kind: ["served-copy"] },
};

const CALL = /\.(getMalloyConnection|lookupConnection)\(/g;

function sourceFiles(dir: string): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         if (entry.name === "test_helpers" || entry.name === "node_modules") {
            continue;
         }
         out.push(...sourceFiles(full));
      } else if (
         entry.name.endsWith(".ts") &&
         !entry.name.endsWith(".spec.ts") &&
         !entry.name.endsWith(".d.ts")
      ) {
         out.push(full);
      }
   }
   return out;
}

/** Calls on lines that are code, not a comment. */
function callsIn(text: string): number {
   let n = 0;
   for (const line of text.split("\n")) {
      const trimmed = line.trim();
      if (trimmed.startsWith("*") || trimmed.startsWith("//")) continue;
      n += [...line.matchAll(CALL)].length;
   }
   return n;
}

describe("every connection-resolution site, for a package that declares extracts", () => {
   it("is enumerated, counted and classified", () => {
      const found: Record<string, number> = {};
      for (const file of sourceFiles(SRC)) {
         const n = callsIn(fs.readFileSync(file, "utf8"));
         if (n > 0) found[path.relative(SRC, file)] = n;
      }
      expect(found).toEqual(
         Object.fromEntries(
            Object.entries(SITES).map(([file, site]) => [file, site.count]),
         ),
      );
   });

   it("holds every package-scoped connection route to the route policy", () => {
      const text = fs.readFileSync(
         path.join(SRC, "controller/connection.controller.ts"),
         "utf8",
      );
      // Each public method that takes a package, and what holds it.
      const methods = [
         ...text.matchAll(/\n {3}public async (\w+)\(([^)]*)\)/g),
      ].filter(([, , params]) => params.includes("packageName"));
      const bodyOf = (name: string) => {
         const start = text.indexOf(`public async ${name}(`);
         const next = text.indexOf("\n   public async ", start + 1);
         const body = text.slice(start, next < 0 ? undefined : next);
         // A method that hands its work to a private one is held by it.
         const delegate = /this\.(run\w+|readTable)\(/.exec(body)?.[1];
         if (!delegate) return body;
         const at = text.indexOf(`private async ${delegate}(`);
         const end = text.indexOf("\n   p", at + 1);
         return body + text.slice(at, end < 0 ? undefined : end);
      };
      const held: Record<string, string> = {};
      for (const [, name] of methods) {
         const body = bodyOf(name);
         held[name] = body.includes("assertNoPackageExtractRawSql")
            ? "raw SQL refused"
            : body.includes("withoutDeclaredTargets")
              ? "targets left out"
              : body.includes("assertNotDeclaredTarget")
                ? "target read refused"
                : "unheld";
      }
      expect(held).toEqual({
         // Schema names only: no table, no row.
         listSchemas: "unheld",
         listTables: "targets left out",
         getConnectionSqlSource: "raw SQL refused",
         getTable: "target read refused",
         getTableStats: "target read refused",
         getConnectionQueryData: "raw SQL refused",
         getConnectionTemporaryTable: "raw SQL refused",
      });
   });

   it("refuses a storage= build over a bound connection before its source connection is resolved", () => {
      const text = fs.readFileSync(
         path.join(
            SRC,
            "service/materialization/run/storage_build_strategy.ts",
         ),
         "utf8",
      );
      const build = text.slice(
         text.indexOf("async build(params: StorageBuildRequest)"),
      );
      const refusal = build.indexOf(
         "await refuseStorageOverExtractBinding(environment, persistSource)",
      );
      const resolution = build.indexOf("storageSourceConnection(");
      expect(refusal).toBeGreaterThan(0);
      expect(resolution).toBeGreaterThan(refusal);
      // The one place a storage= build resolves its source connection.
      expect([...text.matchAll(/storageSourceConnection\(/g)].length).toBe(2);
   });
});
