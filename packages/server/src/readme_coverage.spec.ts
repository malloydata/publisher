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
 * Skipped by path. logs-package/public is the logs app's static assets, and
 * its kit/ is a verbatim copy of the malloy-html-data-apps skill's kit that
 * kit_copy_test.py keeps identical, so it cannot carry a file of its own;
 * logs-package/README.md describes both.
 */
const SKIPPED_PATHS = new Set(["logs-package/public"]);

/**
 * TEMPORARY. service/ READMEs are being rewritten to the five sections in a
 * separate pull request (branch docs/server-readmes-service). Until it
 * merges, these directories may lack a README or carry one in the older
 * shape. An entry whose README already conforms fails the last test, so the
 * list shrinks as those READMEs land and is empty once that pull request is
 * on main.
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

/** Source a reader navigates: TypeScript (specs included), JavaScript, Malloy. */
function isCode(name: string): boolean {
   return (
      (name.endsWith(".ts") && !name.endsWith(".d.ts")) ||
      name.endsWith(".js") ||
      name.endsWith(".mjs") ||
      name.endsWith(".malloy")
   );
}

/** Directories (relative to src/, "" for src itself) holding a code file. */
function codeDirectories(): string[] {
   const found: string[] = [];
   const walk = (rel: string): void => {
      const entries = fs.readdirSync(path.join(SRC, rel), {
         withFileTypes: true,
      });
      if (entries.some((e) => e.isFile() && isCode(e.name))) {
         found.push(rel);
      }
      for (const e of entries) {
         const child = rel === "" ? e.name : `${rel}/${e.name}`;
         if (
            e.isDirectory() &&
            !SKIPPED_NAMES.has(e.name) &&
            !SKIPPED_PATHS.has(child)
         ) {
            walk(child);
         }
      }
   };
   walk("");
   return found.sort();
}

/** Fenced code blocks removed, so a heading quoted in one does not count. */
function withoutFences(text: string): string {
   return text.replace(/^(```|~~~)[^\n]*\n[\s\S]*?^\1[^\n]*$/gm, "");
}

/** What is wrong with `rel`'s README, or undefined when it conforms. */
function readmeProblem(rel: string): string | undefined {
   const dir = path.join(SRC, rel);
   // readdir, not existsSync: macOS matches README.md to Readme.md, Linux CI does not.
   if (!fs.readdirSync(dir).includes("README.md")) return "no README.md";
   const lines = withoutFences(
      fs.readFileSync(path.join(dir, "README.md"), "utf8"),
   ).split("\n");
   const at = lines
      .map((l, i) => [l.trimEnd(), i] as const)
      .filter(([l]) => /^## /.test(l));
   const seen = at.map(([l]) => l).filter((l) => HEADINGS.includes(l));
   if (JSON.stringify(seen) !== JSON.stringify(HEADINGS)) {
      return `headings ${JSON.stringify(seen)}, want ${JSON.stringify(HEADINGS)}`;
   }
   for (let k = 0; k < at.length; k++) {
      const [heading, from] = at[k];
      const to = k + 1 < at.length ? at[k + 1][1] : lines.length;
      if (lines.slice(from + 1, to).every((l) => l.trim() === "")) {
         return `"${heading}" is empty`;
      }
   }
   return undefined;
}

describe("README coverage", () => {
   const dirs = codeDirectories();

   it("finds the code directories", () => {
      expect(dirs).toContain("");
      expect(dirs).toContain("boot");
      expect(dirs).toContain("malloy_behaviour");
      expect(dirs).toContain("runtime");
      expect(dirs).toContain("logs-package");
      expect(dirs).not.toContain("service/package/load/test_fixtures");
      expect(dirs).not.toContain("logs-package/public/kit");
   });

   it("gives every code directory a README with the five sections in order", () => {
      const problems = dirs
         .filter((d) => !ALLOWLIST.has(d))
         .map((d) => [d === "" ? "src" : `src/${d}`, readmeProblem(d)])
         .filter(([, problem]) => problem !== undefined)
         .map(([d, problem]) => `${d}: ${problem}`);
      expect(problems).toEqual([]);
   });

   it("allowlists only directories that exist and still need it", () => {
      const stale = [...ALLOWLIST].filter(
         (d) => !dirs.includes(d) || readmeProblem(d) === undefined,
      );
      expect(stale).toEqual([]);
   });
});
