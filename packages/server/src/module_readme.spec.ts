// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { MODULE_PUBLIC } from "../module_public.mjs";

/**
 * Every module has a README.md: each code directory, at any depth, under
 * `service/` (the domain modules, docs/design/server-structure.md) and each
 * other directory the domain rules R1 and R4 recognise (`isDomainFile`:
 * `usecases/`), and each
 * module `module_public.mjs` declares (`boot/`, `routes/`, `controller/`,
 * `mcp/`, `retrieval/`, `storage/`, `settings/`, `deprecations/`). It has the shape of
 * docs/design/module-readme-template.md: the five sections Purpose,
 * Interface, Domain model, Architecture and Where to start reading, as its
 * only `##` headings, in that order. Its Interface section holds one
 * `**Public files:**` paragraph naming exactly the files outside code may
 * import: the module's entries in `module_public.mjs` (R21), or, for the two
 * modules whose own rules declare them, R18's and R10's.
 */

const SRC = path.resolve(__dirname);
const SECTIONS = [
   "Purpose",
   "Interface",
   "Domain model",
   "Architecture",
   "Where to start reading",
];
// Test data and fixtures, not code a module owns.
const NOT_CODE = new Set([
   "__fixtures__",
   "__snapshots__",
   "test_fixtures",
   "testdata",
]);

// eslint.config.mjs is plain JavaScript; require keeps tsc from asking for
// its declarations.
type LintConfig = {
   SD_ENVIRONMENT_PUBLIC: Set<string>;
   isDomainFile: (f: string) => boolean;
};
// eslint-disable-next-line @typescript-eslint/no-require-imports
const config = require("../eslint.config.mjs") as LintConfig;
const { SD_ENVIRONMENT_PUBLIC, isDomainFile } = config;

/**
 * Module directories that have no README, each with why. Empty today; an
 * entry here is a decision a reviewer sees.
 */
const NO_README: Record<string, string> = {};

/**
 * The two modules that declare their surface in their own rules rather than
 * module_public.mjs: service/environment/ (R18, SD_ENVIRONMENT_PUBLIC) and
 * service/materialization/ (R10: index.ts and domain/).
 */
const RULE_DECLARED: Record<string, string[]> = {
   "service/environment": [...SD_ENVIRONMENT_PUBLIC]
      .filter((m) => m !== "service/environment")
      .map((m) => m.slice("service/environment/".length)),
   "service/materialization": ["index", "domain/"],
};
const DECLARED: Record<string, string[] | "open"> = {
   ...(MODULE_PUBLIC as Record<string, string[] | "open">),
   ...RULE_DECLARED,
};

/**
 * The src-relative directories that need a README under `root`: each one under
 * `service/` and the other domain directories (R1 and R4's `isDomainFile`:
 * `usecases/`) that holds a non-spec .ts file, at any depth, and each declared
 * module as one directory, its subdirectories being parts.
 */
export function codeDirectories(root: string = SRC): string[] {
   const out: string[] = [];
   const walk = (rel: string) => {
      const entries = fs.readdirSync(path.join(root, rel), {
         withFileTypes: true,
      });
      if (
         entries.some(
            (e) =>
               e.isFile() &&
               e.name.endsWith(".ts") &&
               !e.name.endsWith(".spec.ts"),
         )
      )
         out.push(rel);
      for (const e of entries)
         if (e.isDirectory() && !NOT_CODE.has(e.name)) walk(`${rel}/${e.name}`);
   };
   const domains = fs
      .readdirSync(root, { withFileTypes: true })
      .filter((e) => e.isDirectory() && isDomainFile(`${e.name}/x.ts`))
      .map((e) => e.name);
   for (const dir of domains) walk(dir);
   for (const dir of Object.keys(MODULE_PUBLIC))
      if (!out.includes(dir)) out.push(dir);
   return out.filter((d) => !Object.hasOwn(NO_README, d)).sort();
}

/** A module entry as the file it names, relative to the module: `load/x` -> `load/x.ts`, `types` -> `types/index.ts`. */
function entryFile(mod: string, entry: string): string {
   if (entry.endsWith("/")) return entry;
   for (const candidate of [`${entry}.ts`, `${entry}/index.ts`])
      if (fs.existsSync(path.join(SRC, mod, candidate))) return candidate;
   return `${entry}.ts`;
}

type Public =
   | { kind: "every"; undeclared?: true }
   | { kind: "files"; files: string[] };

/** What outside code may import from `dir`, relative to `dir`. */
export function expectedPublic(dir: string): Public {
   const mod = Object.keys(DECLARED)
      .sort((a, b) => b.length - a.length)
      .find((m) => dir === m || dir.startsWith(`${m}/`));
   // A directory no rule declares a surface for: every file is reachable.
   if (mod === undefined) return { kind: "every", undeclared: true };
   const entries = DECLARED[mod];
   if (entries === "open") return { kind: "every" };
   const prefix = dir === mod ? "" : `${dir.slice(mod.length + 1)}/`;
   const files = entries.map((e) => entryFile(mod, e));
   // A directory entry (`domain/`) that holds this directory opens all of it.
   if (
      prefix !== "" &&
      files.some((f) => f.endsWith("/") && prefix.startsWith(f))
   )
      return { kind: "every" };
   return {
      kind: "files",
      files: files
         .filter((f) => f.startsWith(prefix))
         .map((f) => f.slice(prefix.length))
         .sort(),
   };
}

/** The `**Public files:**` paragraph the template asks for, for `expected`. */
export function publicLine(expected: Public): string {
   if (expected.kind === "every")
      return expected.undeclared
         ? "**Public files:** every file; no rule declares this module's surface."
         : "**Public files:** every file (an open library).";
   if (expected.files.length === 0)
      return "**Public files:** none; outside code enters through the parent module's public files.";
   const ticked = expected.files.map((f) => `\`${f}\``);
   const list =
      ticked.length === 1
         ? ticked[0]
         : `${ticked.slice(0, -1).join(", ")} and ${ticked[ticked.length - 1]}`;
   return `**Public files:** ${list}.`;
}

/** The `##` headings of a README, in order. */
function headings(text: string): string[] {
   return text
      .split(/\r?\n/)
      .filter((l) => l.startsWith("## "))
      .map((l) => l.slice(3).trim());
}

/** The Interface section's `**Public files:**` paragraphs, as parsed. */
export function readPublic(text: string): Public[] {
   const lines = text.split(/\r?\n/);
   const start = lines.findIndex((l) => l.trim() === "## Interface");
   if (start < 0) return [];
   const end = lines.findIndex((l, i) => i > start && l.startsWith("## "));
   const section = lines.slice(start + 1, end < 0 ? undefined : end).join("\n");
   const found: Public[] = [];
   for (const para of section.split(/\n\s*\n/)) {
      const body = para.trim();
      if (!body.startsWith("**Public files:**")) continue;
      const rest = body.slice("**Public files:**".length).trim();
      if (/^every file\b/.test(rest)) found.push({ kind: "every" });
      else if (/^none\b/.test(rest)) found.push({ kind: "files", files: [] });
      else
         found.push({
            kind: "files",
            files: [...rest.matchAll(/`([^`]+)`/g)].map((m) => m[1]).sort(),
         });
   }
   return found;
}

/** What is wrong with one README, as lines a person can act on; empty when it is right. */
export function readmeProblems(dir: string, text: string | null): string[] {
   const where = `src/${dir}/README.md`;
   if (text === null)
      return [
         `${where}: missing (template: docs/design/module-readme-template.md)`,
      ];
   const problems: string[] = [];
   const got = headings(text);
   if (JSON.stringify(got) !== JSON.stringify(SECTIONS))
      problems.push(
         `${where}: sections are ${JSON.stringify(got)}, want ${JSON.stringify(SECTIONS)}`,
      );
   const expected = expectedPublic(dir);
   const found = readPublic(text);
   if (found.length !== 1) {
      problems.push(
         `${where}: Interface needs one paragraph "${publicLine(expected)}" (found ${found.length})`,
      );
      return problems;
   }
   const actual = found[0];
   if (expected.kind === "every" || actual.kind === "every") {
      if (expected.kind !== actual.kind)
         problems.push(
            `${where}: Interface's public files are wrong; write "${publicLine(expected)}"`,
         );
      return problems;
   }
   const missing = expected.files.filter((f) => !actual.files.includes(f));
   const extra = actual.files.filter((f) => !expected.files.includes(f));
   if (missing.length > 0 || extra.length > 0)
      problems.push(
         `${where}: Interface's public files differ from module_public.mjs:` +
            (missing.length ? ` missing ${missing.join(", ")};` : "") +
            (extra.length ? ` not public ${extra.join(", ")};` : "") +
            ` write "${publicLine(expected)}"`,
      );
   return problems;
}

describe("module READMEs", () => {
   const dirs = codeDirectories();

   it("finds the service modules", () => {
      expect(dirs).toContain("service/package");
      expect(dirs).toContain("service/materialization/run");
      expect(dirs.some((d) => d.includes("test_fixtures"))).toBe(false);
      for (const d of ["usecases", "retrieval", "storage", "settings", "boot"])
         expect(dirs).toContain(d);
   });

   it("each module directory has the five sections and its public files", () => {
      const problems = dirs.flatMap((dir) => {
         const file = path.join(SRC, dir, "README.md");
         return readmeProblems(
            dir,
            fs.existsSync(file) ? fs.readFileSync(file, "utf8") : null,
         );
      });
      expect(problems).toEqual([]);
   });

   // A file that moves leaves its README's links behind, and nothing else
   // reads them.
   it("each relative link in a module README names a file that exists", () => {
      const broken: string[] = [];
      for (const dir of dirs) {
         const file = path.join(SRC, dir, "README.md");
         if (!fs.existsSync(file)) continue;
         const text = fs.readFileSync(file, "utf8");
         for (const m of text.matchAll(/\]\(([^)\s]+)\)/g)) {
            const target = m[1].replace(/#.*$/, "");
            if (target === "" || /^[a-z][a-z0-9+.-]*:/i.test(target)) continue;
            if (!fs.existsSync(path.join(SRC, dir, target)))
               broken.push(`src/${dir}/README.md -> ${m[1]}`);
         }
      }
      expect(broken).toEqual([]);
   });
});

describe("the README check", () => {
   it("walks a domain directory's subdirectories, and a declared module's not", () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "module-readme-"));
      try {
         for (const f of [
            "usecases/run.ts",
            "usecases/query/helpers.ts",
            "usecases/query/helpers.spec.ts",
            "service/package/load/x.ts",
            "storage/duckdb/x.ts",
         ]) {
            fs.mkdirSync(path.join(root, path.dirname(f)), { recursive: true });
            fs.writeFileSync(path.join(root, f), "");
         }
         const dirs = codeDirectories(root);
         expect(dirs).toContain("usecases");
         expect(dirs).toContain("usecases/query");
         expect(dirs).toContain("service/package/load");
         expect(dirs).toContain("storage");
         expect(dirs).not.toContain("storage/duckdb");
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   const good = (line: string) =>
      [
         "# x",
         "## Purpose",
         "p",
         "## Interface",
         line,
         "",
         "- more",
         "## Domain model",
         "## Architecture",
         "## Where to start reading",
      ].join("\n");

   it("reads the public files of a declared module", () => {
      expect(expectedPublic("service/package")).toEqual({
         kind: "files",
         files: [
            "load/package_load_pool.ts",
            "load/package_load_worker.ts",
            "load_package.ts",
            "model.ts",
            "package.ts",
            "package_load_gates.ts",
            "stored_address_files.ts",
            "stored_address_port.ts",
            "transient_retry.ts",
            "version_listing.ts",
            "version_to_serve.ts",
         ],
      });
      expect(expectedPublic("service/package/load")).toEqual({
         kind: "files",
         files: ["package_load_pool.ts", "package_load_worker.ts"],
      });
      expect(expectedPublic("service/connections/types")).toEqual({
         kind: "files",
         files: ["index.ts"],
      });
      expect(expectedPublic("service/core")).toEqual({ kind: "every" });
      expect(expectedPublic("service/materialization/domain")).toEqual({
         kind: "every",
      });
      expect(expectedPublic("service/materialization/run")).toEqual({
         kind: "files",
         files: [],
      });
   });

   it("passes a README that lists them and names the difference otherwise", () => {
      expect(
         readmeProblems(
            "service/package",
            good(
               "**Public files:** `package.ts`, `model.ts`, `load_package.ts`, `package_load_gates.ts`, `stored_address_files.ts`, `stored_address_port.ts`, `transient_retry.ts`, `version_listing.ts`, `version_to_serve.ts`, `load/package_load_worker.ts` and `load/package_load_pool.ts`.",
            ),
         ),
      ).toEqual([]);
      const wrong = readmeProblems(
         "service/package",
         good("**Public files:** `package.ts` and `package_patch.ts`."),
      );
      expect(wrong).toHaveLength(1);
      expect(wrong[0]).toContain(
         "missing load/package_load_pool.ts, load/package_load_worker.ts, load_package.ts, model.ts, package_load_gates.ts, stored_address_files.ts, stored_address_port.ts, transient_retry.ts, version_listing.ts, version_to_serve.ts;",
      );
      expect(wrong[0]).toContain("not public package_patch.ts;");
   });

   it("fails a missing README, a missing paragraph and sections out of order", () => {
      expect(readmeProblems("service/package", null)[0]).toContain("missing");
      expect(readmeProblems("service/core", good("no line"))[0]).toContain(
         "needs one paragraph",
      );
      const swapped = good("**Public files:** every file (an open library).")
         .replace("## Domain model", "## TMP")
         .replace("## Architecture", "## Domain model")
         .replace("## TMP", "## Architecture");
      expect(readmeProblems("service/core", swapped)[0]).toContain(
         "sections are",
      );
   });
});
