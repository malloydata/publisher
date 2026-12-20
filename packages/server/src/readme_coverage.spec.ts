// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

/**
 * Every code directory under src/ carries a README.md with the same five
 * sections, in order, so a reader landing anywhere finds the same map.
 */

const SRC = __dirname;

const HEADINGS = [
   "## Purpose",
   "## Interface",
   "## Domain model",
   "## Architecture",
   "## Where to start reading",
];

/** Data and fixtures, never code a reader navigates. */
const SKIPPED_NAMES = new Set([
   "__fixtures__",
   "__snapshots__",
   "test_fixtures",
   "testdata",
   "vendor",
   "node_modules",
]);

/**
 * TEMPORARY. service/ READMEs are being rewritten to the five sections in a
 * separate pull request (branch docs/server-readmes-service). Until it
 * merges, these directories may lack a README or carry one in the older
 * shape. Empty this list once that pull request is on main; the spec then
 * holds every directory to the rule.
 */
const ALLOWLIST = new Set([
   "service/address",
   "service/admin",
   "service/compile",
   "service/connections",
   "service/connections/types",
   "service/core",
   "service/core/annotations",
   "service/deprecated",
   "service/duckdb",
   "service/entities",
   "service/environment",
   "service/environment/binding",
   "service/extracts",
   "service/governance",
   "service/inputs",
   "service/locks",
   "service/logs",
   "service/materialization",
   "service/materialization/domain",
   "service/materialization/plan",
   "service/materialization/reads",
   "service/materialization/run",
   "service/materialization/run/passthrough",
   "service/materialization/run/sql",
   "service/materialization/serve",
   "service/materialization/serve/collation",
   "service/materialization/text",
   "service/model",
   "service/model/ir",
   "service/package",
   "service/package/load",
   "service/package_sources",
   "service/query",
   "service/reports",
   "service/server_root",
   "service/sessions",
   "service/skills",
   "service/syncs",
   "service/versions",
]);

function isProductionTs(name: string): boolean {
   return (
      name.endsWith(".ts") &&
      !name.endsWith(".spec.ts") &&
      !name.endsWith(".d.ts")
   );
}

/** Directories (relative to src/, "" for src itself) holding a non-test .ts file. */
function codeDirectories(): string[] {
   const found: string[] = [];
   const walk = (rel: string): void => {
      const entries = fs.readdirSync(path.join(SRC, rel), {
         withFileTypes: true,
      });
      if (entries.some((e) => e.isFile() && isProductionTs(e.name))) {
         found.push(rel);
      }
      for (const e of entries) {
         if (e.isDirectory() && !SKIPPED_NAMES.has(e.name)) {
            walk(rel === "" ? e.name : `${rel}/${e.name}`);
         }
      }
   };
   walk("");
   return found.sort();
}

/** What is wrong with `rel`'s README, or undefined when it conforms. */
function readmeProblem(rel: string): string | undefined {
   const file = path.join(SRC, rel, "README.md");
   if (!fs.existsSync(file)) return "no README.md";
   const lines = fs.readFileSync(file, "utf8").split("\n");
   const seen = lines
      .map((l) => l.trimEnd())
      .filter((l) => /^## /.test(l))
      .filter((l) => HEADINGS.includes(l));
   if (JSON.stringify(seen) !== JSON.stringify(HEADINGS)) {
      return `headings ${JSON.stringify(seen)}, want ${JSON.stringify(HEADINGS)}`;
   }
   return undefined;
}

describe("README coverage", () => {
   const dirs = codeDirectories();

   it("finds the code directories", () => {
      expect(dirs).toContain("");
      expect(dirs).toContain("boot");
      expect(dirs).not.toContain("testdata");
   });

   it("gives every code directory a README with the five sections in order", () => {
      const problems = dirs
         .filter((d) => !ALLOWLIST.has(d))
         .map((d) => [d === "" ? "src" : `src/${d}`, readmeProblem(d)])
         .filter(([, problem]) => problem !== undefined)
         .map(([d, problem]) => `${d}: ${problem}`);
      expect(problems).toEqual([]);
   });

   it("allowlists only directories that exist", () => {
      expect([...ALLOWLIST].filter((d) => !dirs.includes(d))).toEqual([]);
   });
});
