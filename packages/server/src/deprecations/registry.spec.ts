// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The register's own rules: ids and counter labels unique, dates and slips
 * well formed, every counted label recorded by some seam, every docs path
 * real, and every comment in src that promises a removal naming the entry
 * it is about (`deprecation:<id>`).
 */
import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { entryProblems } from "./expiry";
import { guardRefusal } from "./deprecation_notes";
import { RETIRED_SETTINGS } from "../settings/registry/retired";
import { DEPRECATIONS } from "./registry";
import type { Deprecation } from "./types";

const ENTRIES = DEPRECATIONS as readonly Deprecation[];
const SERVER = path.resolve(import.meta.dir, "../..");
const REPO = path.resolve(SERVER, "../..");
const today = new Date().toISOString().slice(0, 10);

/** The register's own files, which name every label without recording one. */
const REGISTER_FILES = new Set(
   ["expiry", "reference", "registry", "types"].map(
      (f) => `src/deprecations/${f}.ts`,
   ),
);

/** The server's production sources, from src, as [path, text]. */
function productionSources(): Array<[string, string]> {
   return execFileSync("git", ["ls-files", "-z", "--", "src/*.ts"], {
      cwd: SERVER,
      encoding: "utf8",
   })
      .split("\0")
      .filter(
         (f) =>
            f !== "" &&
            !f.endsWith(".spec.ts") &&
            !f.startsWith("src/test_helpers/") &&
            !REGISTER_FILES.has(f) &&
            f !== "src/api.ts" &&
            f !== "src/api_v1.ts",
      )
      .filter((f) => fs.existsSync(path.join(SERVER, f)))
      .map((f) => [f, fs.readFileSync(path.join(SERVER, f), "utf8")]);
}

/**
 * Comment text that promises a removal by a release. Matched on comment lines
 * only, so a message string that says the same is not a comment to annotate.
 */
const REMOVAL_PROMISE =
   /for one (minor|release)|a later release removes|removed no earlier than|removable once/i;

const isCommentLine = (line: string) => /^\s*(\/\/|\/\*\*?|\*)/.test(line);

/**
 * Comment lines promising a removal whose comment block names no entry: a
 * `deprecation:<id>` line anywhere in the same run of comment lines.
 */
function unannotatedPromises(
   sources: ReadonlyArray<[string, string]>,
   ids: ReadonlySet<string>,
): string[] {
   const found: string[] = [];
   for (const [file, text] of sources) {
      const lines = text.split("\n");
      lines.forEach((line, i) => {
         if (!isCommentLine(line) || !REMOVAL_PROMISE.test(line)) return;
         let start = i;
         while (start > 0 && isCommentLine(lines[start - 1])) start--;
         let end = i;
         while (end + 1 < lines.length && isCommentLine(lines[end + 1])) end++;
         const block = lines.slice(start, end + 1).join("\n");
         const named = [...block.matchAll(/deprecation:([a-z0-9-]+)/g)].map(
            (m) => m[1],
         );
         if (!named.some((id) => ids.has(id))) {
            found.push(`${file}:${i + 1}: ${line.trim()}`);
         }
      });
   }
   return found;
}

/** The register's helpers that take a feature label as an argument. */
const RECORDING_CALL =
   "(?:recordDeprecatedUsage|noteDeprecated|markDeprecated|deprecatedResponse|setDeprecationHeaders)\\(";

/**
 * The counted labels no seam in `sources` records. A label is recorded when
 * it is a literal inside a call to one of the register's helpers (within the
 * call's arguments, before a `;`), or a literal in a file that counts from a
 * table (`recordDeprecatedUsage(<expression>`) of labels. A `config:<name>`
 * label is recorded by the startup's `config:${name}` count, and a use
 * counted from package warnings needs each of its warning codes in `src`.
 */
function unrecordedLabels(
   entries: readonly Deprecation[],
   sources: ReadonlyArray<[string, string]>,
): string[] {
   const missing: string[] = [];
   const escape = (t: string) => t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   const configCounted = sources.some(([, t]) =>
      t.includes("recordDeprecatedUsage(`config:${"),
   );
   for (const entry of entries) {
      for (const use of entry.uses) {
         if (use.feature.startsWith("config:")) {
            if (!configCounted) missing.push(`${entry.id}: ${use.feature}`);
            continue;
         }
         if (use.findingCodes !== undefined) {
            for (const code of use.findingCodes) {
               if (!sources.some(([, t]) => t.includes(`"${code}"`))) {
                  missing.push(`${entry.id}: ${use.feature} (${code})`);
               }
            }
            continue;
         }
         const literal = `"${escape(use.feature)}"`;
         const inCall = new RegExp(`${RECORDING_CALL}[^;]{0,240}?${literal}`);
         // A known, accepted hole: in a table-driven file (manifest_keys.ts,
         // lints.ts) any "label" literal passes, not only one in the table.
         const fromTable = new RegExp(`recordDeprecatedUsage\\((?!")[A-Za-z_]`);
         const recorded = sources.some(
            ([, t]) =>
               inCall.test(t) ||
               (fromTable.test(t) && new RegExp(literal).test(t)),
         );
         if (!recorded) missing.push(`${entry.id}: ${use.feature}`);
      }
   }
   return missing;
}

/** Whether `oldForm` names `name` in code: inside backticks, as a whole word. */
function namesForm(oldForm: string, name: string): boolean {
   const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(`\`[^\`]*\\b${escaped}\\b[^\`]*\``).test(oldForm);
}

/** The names of the properties an OpenAPI document marks `deprecated: true`. */
function deprecatedProperties(node: unknown): string[] {
   if (node === null || typeof node !== "object") return [];
   const found: string[] = [];
   for (const [key, value] of Object.entries(node)) {
      if (key === "properties" && value !== null && typeof value === "object") {
         for (const [name, property] of Object.entries(value)) {
            if ((property as { deprecated?: unknown })?.deprecated === true) {
               found.push(name);
            }
         }
      }
      found.push(...deprecatedProperties(value));
   }
   return [...new Set(found)].sort();
}

describe("the deprecation register", () => {
   it("gives each entry a unique id and each counted use a unique label", () => {
      const ids = ENTRIES.map((e) => e.id);
      expect(new Set(ids).size).toBe(ids.length);
      const features = ENTRIES.flatMap((e) => e.uses.map((u) => u.feature));
      expect(new Set(features).size).toBe(features.length);
      for (const id of ids) expect(id).toMatch(/^[a-z0-9]+(-[a-z0-9]+)*$/);
   });

   it("holds every entry to its date and slip rules", () => {
      expect(ENTRIES.flatMap((e) => entryProblems(e, today))).toEqual([]);
   });

   it("names a migration doc that exists", () => {
      for (const entry of ENTRIES) {
         expect(fs.existsSync(path.join(REPO, entry.docs)), entry.id).toBe(
            true,
         );
      }
   });

   it("has every counted label recorded by a seam in src", () => {
      const sources = productionSources();
      expect(unrecordedLabels(ENTRIES, sources)).toEqual([]);
   });

   it("has every comment that promises a removal name its entry", () => {
      const ids = new Set(ENTRIES.map((e) => e.id));
      expect(unannotatedPromises(productionSources(), ids)).toEqual([]);
   });

   it("names every property the API spec marks deprecated", () => {
      const spec = Bun.YAML.parse(
         fs.readFileSync(path.join(REPO, "api-doc.yaml"), "utf8"),
      ) as { components: { schemas: Record<string, unknown> } };
      // The register is of old forms the server still reads. These are fields
      // a package list stopped sending in 0.30.0, kept in the schema so that a
      // client reading one is told where it went.
      delete spec.components.schemas.PackageListEntry;
      const unnamed = deprecatedProperties(spec).filter(
         (name) => !ENTRIES.some((e) => namesForm(e.oldForm, name)),
      );
      expect(unnamed).toEqual([]);
   });

   it("names every retired setting that is still to be refused", () => {
      const unnamed = RETIRED_SETTINGS.filter((r) =>
         /refused in a later release/.test(r.now),
      )
         .map((r) => r.key)
         .filter((key) => !ENTRIES.some((e) => namesForm(e.oldForm, key)));
      expect(unnamed).toEqual([]);
   });

   describe("the rules, on a broken entry", () => {
      const base: Deprecation = {
         id: "fixture",
         kind: "deprecation",
         surface: "api-field",
         oldForm: "x",
         replacement: "y",
         stage: "accepted",
         deprecatedIn: "0.27.0",
         removeIn: "0.28.0",
         uses: [],
         uncountedBecause: "fixture",
         docs: "docs/deprecations.md",
      };
      const problems = (over: Partial<Deprecation>) =>
         entryProblems({ ...base, ...over }, "2026-12-17");

      it("passes a well-formed entry", () => {
         expect(problems({})).toEqual([]);
      });

      it("refuses a removal at a patch, or at or before the deprecation", () => {
         expect(problems({ removeIn: "0.28.1" })).toHaveLength(1);
         expect(problems({ removeIn: "0.26.0" })).toHaveLength(1);
         // No window at all: deprecated in the release that removes it.
         expect(problems({ removeIn: "0.27.0" })).toHaveLength(1);
      });

      it("refuses an uncounted entry that does not say why", () => {
         expect(problems({ uncountedBecause: undefined })).toHaveLength(1);
      });

      it("caps a new entry with nothing to wait on at two minors", () => {
         expect(problems({ removeIn: "0.29.0" })).toEqual([]);
         expect(problems({ removeIn: "0.30.0" })).toHaveLength(1);
         // Past a major, too; only 1.0.0 is exempt.
         expect(problems({ removeIn: "1.1.0" })).toHaveLength(1);
         expect(problems({ removeIn: "1.0.0" })).toEqual([]);
         expect(
            problems({
               removeIn: "0.30.0",
               waitsOn: { party: "service", note: "n" },
            }),
         ).toEqual([]);
      });

      it("refuses a slip that does not match removeIn, is in the future, or is a third", () => {
         const slip = {
            from: "0.27.0",
            to: "0.28.0",
            date: "2026-12-17",
            reason: "r",
            approvedBy: "k",
         } as const;
         const waits = (slips: Array<typeof slip | object>) => ({
            waitsOn: {
               party: "service" as const,
               note: "n",
               slips: slips as never,
            },
         });
         expect(problems(waits([slip]))).toEqual([]);
         expect(
            problems({ ...waits([slip]), removeIn: "0.29.0" }),
         ).toHaveLength(1);
         expect(
            problems(waits([{ ...slip, date: "2026-12-18" }])),
         ).toHaveLength(1);
         expect(problems(waits([slip, slip, slip]))).toHaveLength(1);
         // A date that is not a real day, which a string compare would pass.
         for (const date of ["2026-02-30", "2026-13-01", "2026-1-05"]) {
            expect([date, problems(waits([{ ...slip, date }]))]).toEqual([
               date,
               [expect.stringContaining("is not a YYYY-MM-DD day")],
            ]);
         }
      });

      it("finds a counted label no seam records, and passes one a helper records", () => {
         const use = (feature: string) => ({
            ...base,
            uses: [{ feature, countedAt: "x" }],
         });
         const sources: Array<[string, string]> = [
            ["a.ts", 'noteDeprecated("seen_label", { count: 0 });'],
            ["b.ts", 'const message = "a_quoted_string_only";'],
         ];
         expect(unrecordedLabels([use("seen_label")], sources)).toEqual([]);
         expect(
            unrecordedLabels([use("a_quoted_string_only")], sources),
         ).toHaveLength(1);
      });

      it("finds a removal promise with no entry named, and passes one that names it", () => {
         const ids = new Set(["fixture"]);
         expect(
            unannotatedPromises(
               [
                  [
                     "a.ts",
                     "// Kept for one release, then refused.\nconst x = 1;",
                  ],
               ],
               ids,
            ),
         ).toHaveLength(1);
         expect(
            unannotatedPromises(
               [
                  [
                     "a.ts",
                     "// Kept for one release, then refused.\n// More about it.\n// deprecation:fixture\nconst x = 1;",
                  ],
               ],
               ids,
            ),
         ).toEqual([]);
         expect(
            unannotatedPromises(
               [["a.ts", 'const m = "read for one release";']],
               ids,
            ),
         ).toEqual([]);
      });
   });
});

describe("a guard's generic refusal", () => {
   it("is read from the guard's register row", () => {
      expect(guardRefusal("preaggregate-annotation")).toBe(
         'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), or remove a `#@ -preaggregate` line',
      );
   });

   it("is refused for a row that is not a guard", () => {
      expect(() => guardRefusal("filter-annotation")).toThrow(
         "The register has no guard filter-annotation",
      );
   });
});
