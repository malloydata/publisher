#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Flags code that works on Linux and macOS and breaks on Windows, before the
// Windows suites find it (docs/release-process.md, "Windows hazards"):
//
//   path-slash     a path made by path.relative or path.join, compared with a
//                  string holding "/" (startsWith, endsWith, includes,
//                  indexOf, ===, split) with no normalization in between: on
//                  Windows it holds "\". The #2918 break.
//   split-newline  `.split("\n")` on file or process output: a CRLF file or a
//                  Windows process leaves "\r" on every line. Split on /\r?\n/.
//   tmp            a hard-coded "/tmp" handed to the filesystem or a process:
//                  use os.tmpdir(). One that is only data is left alone.
//
//   node scripts/ci/windows-hazards.mjs [--all]
//
// It reads packages/*/src and the packages' specs. A hit that is safe stays
// in ALLOWED with its reason, keyed by file, rule and the line's text, so a
// moved line keeps its entry and a changed one is checked again. `--all`
// prints the allowed hits too. Exit 1 on a hit not allowed. The drift tier
// runs it (windows-hazards.spec.ts).

import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../..",
);

/** Hits that are safe, each with why: `{ file, rule, text, reason }`. */
export const ALLOWED = [
  {
    file: "packages/server/src/errors_filesystem_write.spec.ts",
    rule: "tmp",
    text: 'cause: errnoError("EACCES", "mkdir", "/tmp/packages/tiny"),',
    reason: "a path inside a fabricated errno error; nothing is created",
  },
  {
    file: "packages/server/src/errors_filesystem_write.spec.ts",
    rule: "tmp",
    text: '{ cause: errnoError("EACCES", "mkdir", "/tmp/packages/tiny") },',
    reason: "a path inside a fabricated errno error; nothing is created",
  },
  {
    file: "packages/server/src/service/core/annotations/motly_route_tag.spec.ts",
    rule: "split-newline",
    text: '.split("\\n")',
    reason:
      "code-owned file; splits a Malloy string built in the spec, never read from disk",
  },
  {
    file: "packages/server/src/service/core/overlay_key.spec.ts",
    rule: "tmp",
    text: 'const root = path.resolve("/tmp/pkg");',
    reason: "a key computed from a resolved path; nothing is created",
  },
  {
    file: "packages/server/src/service/entities/model_text.ts",
    rule: "split-newline",
    text: 'const lines = text.split("\\n");',
    reason:
      "lines looked up by number; a CRLF file keeps its numbering and only the text keeps a trailing \\r",
  },
  {
    file: "packages/server/src/service/entities/source_extraction.spec.ts",
    rule: "tmp",
    text: 'const TMP_URL = `${pathToFileURL(path.resolve("/tmp")).href}/`;',
    reason: "a file URL prefix the spec compares; nothing is created",
  },
  {
    file: "packages/server/src/service/materialization/layer_rules.spec.ts",
    rule: "path-slash",
    text: '(f) => srcRel(f) !== "service/materialization/stored_column_types.ts",',
    reason: 'srcRel normalizes to "/"',
  },
  {
    file: "packages/server/src/service/materialization/layer_rules.spec.ts",
    rule: "path-slash",
    text: 'if (srcRel(file) === "service/materialization/domain/vocabulary.ts")',
    reason: 'srcRel normalizes to "/"',
  },
  {
    file: "packages/server/src/test_helpers/link_text.ts",
    rule: "path-slash",
    text: 'verbatim = fs.readlinkSync(path.join(dir, "l")) === "q/../t";',
    reason: "compares a symlink's target text, which is the point of the probe",
  },
  {
    file: "packages/server/tests/integration/image/runtime_externals.integration.spec.ts",
    rule: "path-slash",
    text: '!name.startsWith("@malloy-publisher/") &&',
    reason: "an npm package name, not a path",
  },
];

const CODE = /\.(?:[cm]?[jt]sx?)$/;
const SKIP_DIRS = new Set([
  "node_modules",
  "dist",
  "build",
  "coverage",
  ".turbo",
]);

/** Whether a repo-relative path is in scope: under packages/<p>/src, or a spec under packages/. */
export function inScope(rel) {
  const p = rel.split(path.sep).join("/");
  if (!p.startsWith("packages/") || !CODE.test(p)) return false;
  return /^packages\/[^/]+\/src\//.test(p) || /\.spec\.[cm]?[jt]sx?$/.test(p);
}

/** The repo-relative files in scope, with "/" separators. */
export function scopeFiles(root = ROOT) {
  const out = [];
  const walk = (dir) => {
    for (const e of readdirSync(dir, { withFileTypes: true })) {
      if (e.isDirectory()) {
        if (!SKIP_DIRS.has(e.name) && !e.name.startsWith("."))
          walk(path.join(dir, e.name));
      } else {
        const rel = path
          .relative(root, path.join(dir, e.name))
          .split(path.sep)
          .join("/");
        if (inScope(rel)) out.push(rel);
      }
    }
  };
  walk(path.join(root, "packages"));
  return out.sort();
}

// A string literal holding "/" used as a comparison or a split.
const SLASH_COMPARE =
  /(?:\.(?:startsWith|endsWith|includes|indexOf|lastIndexOf|split)\(\s*|[!=]==\s*)(["'`])[^"'`]*\/[^"'`]*\1/;
// What turns a platform path into a "/" path, or compares on the platform's terms.
const NORMALIZED =
  /path\.sep|path\.posix|posix\.|\\\\|replaceAll\(\s*["'`]\\|toPosix|toSlash|slash\(|normalizePath|pathToFileURL|fileURLToPath/;
// A "/" path split into segments and spread into path.join: the safe direction.
const SPREAD_SPLIT = /\.\.\.\s*[\w$.()[\]]+\.split\(\s*(["'`])\/\1\s*\)/g;
const MAKES_PATH = /path\.(?:relative|join)\(/;
const SPLIT_NL = /\.split\(\s*(["'`])\\n\1\s*\)/;
const OUTPUT =
  /readFileSync|readFile\(|\.stdout|\.stderr|execSync|execFileSync|spawnSync|\bexec\(|toString\(\)|\.text\(\)/;
const TMP = /(["'`])\/tmp(?:\/[^"'`]*)?\1|`\/tmp\//;

const FS_USE =
  /\bfs\.|fsp\.|mkdtemp|mkdir|writeFile|readFile|rmSync|\brm\(|existsSync|statSync|path\.(?:join|resolve)\(|\bcwd:|spawn|execFile|tmpdir/;

const stripComment = (line) => line.replace(/^\s*(?:\/\/|\*|\/\*).*$/, "");

/** The hits in one file's text: `{ rule, line, text }`. */
export function scan(text) {
  const lines = text.split(/\r?\n/);
  const hits = [];
  const add = (rule, i) =>
    hits.push({ rule, line: i + 1, text: lines[i].trim() });
  // Names assigned straight from path.relative/path.join with no normalization.
  const pathVars = new Set();
  for (let i = 0; i < lines.length; i++) {
    const line = stripComment(lines[i]);
    if (!line.trim()) continue;
    const assigned = line.match(
      /(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*path\.(?:relative|join)\(/,
    );
    if (
      assigned &&
      !NORMALIZED.test(
        line.slice(line.indexOf("=") + 1).replace(MAKES_PATH, ""),
      )
    ) {
      pathVars.add(assigned[1]);
    }
    // path-slash: a chain that makes a path, then compares it within the next lines.
    if (MAKES_PATH.test(line)) {
      const window = [line];
      for (let j = i + 1; j < Math.min(lines.length, i + 4); j++)
        window.push(stripComment(lines[j]));
      // The rest of the chain: stop at the first line that ends a statement.
      const chain = [];
      for (const w of window) {
        chain.push(w);
        if (/;\s*$/.test(w)) break;
      }
      const joined = chain.join("\n");
      const after = joined.slice(joined.search(MAKES_PATH));
      const rest = after.replace(MAKES_PATH, "").replace(SPREAD_SPLIT, "");
      if (SLASH_COMPARE.test(rest) && !NORMALIZED.test(rest)) {
        const at = chain.findIndex((w) => SLASH_COMPARE.test(w));
        add("path-slash", i + Math.max(0, at));
      }
    } else {
      for (const v of pathVars) {
        const use = new RegExp(
          `\\b${v.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\s*(?:\\.(?:startsWith|endsWith|includes|indexOf|lastIndexOf|split)\\(|[!=]==)`,
        );
        if (
          use.test(line) &&
          SLASH_COMPARE.test(line) &&
          !NORMALIZED.test(line)
        ) {
          add("path-slash", i);
          break;
        }
      }
    }
    // split-newline: on file or process output read here or in the lines above.
    // A line that already deals with "\r" (a CRLF replace first) is fine.
    if (SPLIT_NL.test(line) && !line.includes("\\r")) {
      const context = lines.slice(Math.max(0, i - 3), i + 1).join("\n");
      if (OUTPUT.test(context)) add("split-newline", i);
    }
    // A "/tmp" as data (a fixture location, an error message) touches no disk;
    // one handed to the filesystem or a process does.
    if (TMP.test(line) && FS_USE.test(line)) add("tmp", i);
  }
  return hits;
}

const keyOf = (h) => `${h.file}\u0000${h.rule}\u0000${h.text}`;

/** Every hit in the tree, each marked `allowed` with its reason when ALLOWED lists it. */
export function check({ root = ROOT, allowed = ALLOWED } = {}) {
  const allow = new Map(allowed.map((a) => [keyOf(a), a.reason]));
  const out = [];
  for (const file of scopeFiles(root)) {
    for (const h of scan(readFileSync(path.join(root, file), "utf8"))) {
      const hit = { file, ...h };
      out.push({ ...hit, allowed: allow.get(keyOf(hit)) ?? null });
    }
  }
  return out;
}

/** ALLOWED entries that match no hit any more. */
export function staleAllowed(hits, allowed = ALLOWED) {
  const seen = new Set(hits.map(keyOf));
  return allowed.filter((a) => !seen.has(keyOf(a)));
}

export const HOW = {
  "path-slash":
    'normalize first: .split(path.sep).join("/"), or compare with path.sep',
  "split-newline": "split on /\\r?\\n/",
  tmp: "use os.tmpdir()",
};

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const all = process.argv.includes("--all");
  const hits = check();
  const bad = hits.filter((h) => !h.allowed);
  for (const h of all ? hits : bad) {
    console.log(
      `${h.file}:${h.line}: ${h.rule}: ${h.text}` +
        (h.allowed ? `  (allowed: ${h.allowed})` : `  (${HOW[h.rule]})`),
    );
  }
  const stale = staleAllowed(hits);
  for (const a of stale)
    console.log(`stale ALLOWED entry: ${a.file} ${a.rule}: ${a.text}`);
  process.exit(bad.length || stale.length ? 1 : 0);
}
