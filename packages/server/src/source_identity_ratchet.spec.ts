// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The source identity ratchet. A sourceID (`name@url`) is read, built and
 * compared only through `service/core/source_identity.ts`; every other place that
 * splits a string on `@` or builds one around an `@` is counted here, per
 * file, and the counts may only shrink.
 *
 * A site is one of, in the server's non-test sources outside the owner:
 * - `x.split("@")`, `x.indexOf("@")` or `x.lastIndexOf("@")`;
 * - a template literal with an `@` right after a substitution: `${a}@${b}`
 *   or `${a}@`. (A leading `@${b}` is a Malloy time literal far more often
 *   than a sourceID suffix, so it is not counted.)
 *
 * It reads the code with the TypeScript parser, so comments and prose do not
 * count. It cannot tell a sourceID from another `name@version` key, so the
 * listed files include keys that are not sourceIDs (a package version, a
 * connection string); those stay listed.
 *
 * A new site, or one more in a listed file, fails: read a sourceID with
 * `parseSourceID` and build one with `mkSourceID`. A count that drops is
 * lowered below in the same change, so it cannot grow back.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SRC = __dirname;
const OWNER = "service/core/source_identity.ts";

/**
 * The sites in each file today. A file not listed has none. None of these is
 * a sourceID: they are version and lock keys, connection strings and URLs, a
 * measure key and a field-path key.
 */
const ALLOWED: Record<string, number> = {
   // A published version as a refusal names it (`package@version`).
   "errors.ts": 1,
   "retrieval/search/engine.ts": 1,
   "service/connections/connection.ts": 1,
   // One fewer: its per-version maps' keys moved onto VersionSlot (SD-P3).
   "service/environment/environment.ts": 2,
   "service/governance/filter_binding_guard.ts": 1,
   "service/materialization/plan/rollup_plan.ts": 1,
   "service/materialization/run/materialization_scheduler.ts": 1,
   "service/materialization/run/reclaimer.ts": 3,
   // A version slot's lock key (`package@version`), not a sourceID: moved
   // here from version_service.ts's two lock-map keys (SD-Q14); and the
   // unversioned slot's (`package@`, SD-P3).
   "service/connections/postgres_conninfo.ts": 2,
   "service/environment/package_node.ts": 2,
   "service/versions/version_cache.ts": 4,
   "service/versions/version_service.ts": 8,
   "settings/reference.ts": 1,
   "storage/duckdb/MaterializationRepository.ts": 1,
};

function sources(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         return entry.name === "node_modules" ||
            entry.name === "test_helpers" ||
            entry.name === "__tests__"
            ? []
            : sources(full);
      }
      return /\.tsx?$/.test(entry.name) &&
         !/\.(spec|test)\.tsx?$/.test(entry.name) &&
         !entry.name.endsWith(".d.ts")
         ? [full]
         : [];
   });
}

const SPLITTERS = new Set(["split", "indexOf", "lastIndexOf"]);

function sitesIn(sf: ts.SourceFile): number {
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (
         ts.isCallExpression(node) &&
         ts.isPropertyAccessExpression(node.expression) &&
         SPLITTERS.has(node.expression.name.text) &&
         node.arguments.length >= 1 &&
         ts.isStringLiteralLike(node.arguments[0]) &&
         node.arguments[0].text === "@"
      ) {
         n++;
      }
      if (ts.isTemplateExpression(node)) {
         // An `@` right after a substitution: `${a}@${b}`, `${a}@`.
         if (node.templateSpans.some((s) => s.literal.text.startsWith("@")))
            n++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

function scan(): Record<string, number> {
   const counts: Record<string, number> = {};
   for (const file of sources(SRC)) {
      const rel = path.relative(SRC, file).split(path.sep).join("/");
      if (rel === OWNER) continue;
      const sf = ts.createSourceFile(
         file,
         fs.readFileSync(file, "utf8"),
         ts.ScriptTarget.Latest,
         true,
         file.endsWith(".tsx") ? ts.ScriptKind.TSX : ts.ScriptKind.TS,
      );
      const n = sitesIn(sf);
      if (n > 0) counts[rel] = n;
   }
   return counts;
}

describe("source identity ratchet", () => {
   const counts = scan();

   it("adds no sourceID split or build outside source_identity.ts", () => {
      const grew = Object.entries(counts)
         .filter(([file, n]) => n > (ALLOWED[file] ?? 0))
         .map(
            ([file, n]) =>
               `${file}: ${n} (allowed ${ALLOWED[file] ?? 0}). Read a ` +
               `sourceID with parseSourceID and build one with mkSourceID ` +
               `(service/core/source_identity.ts).`,
         );
      expect(grew).toEqual([]);
   });

   it("lowers a count that dropped, so it cannot grow back", () => {
      const shrank = Object.entries(ALLOWED)
         .filter(([file, n]) => (counts[file] ?? 0) < n)
         .map(
            ([file]) =>
               `Lower its entry in ALLOWED (source_identity_ratchet.spec.ts) ` +
               `to ${counts[file] ?? 0}, or delete it at 0: ${file}`,
         );
      expect(shrank).toEqual([]);
   });

   it("counts the shapes it names", () => {
      const sf = ts.createSourceFile(
         "x.ts",
         [
            'a.split("@");',
            'a.indexOf("@");',
            "`${a}@${b}`;",
            "`${a}@`;",
            "`@${b}`;",
            "`${a}${b}@${c}`;",
            "`x${a}@y`;",
            "// `${a}@${b}` in a comment",
            'const s = "${a}@${b}";',
            "`a@b${c}`;",
            'a.includes("@");',
         ].join("\n"),
         ts.ScriptTarget.Latest,
         true,
      );
      expect(sitesIn(sf)).toBe(6);
   });
});
