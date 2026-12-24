#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Flags code that works on Linux and macOS and breaks on Windows, before the
// Windows suites find it (docs/release-process.md, "Windows hazards"):
//
//   path-slash     a path made by path.relative, path.join, path.resolve,
//                  path.dirname or fileURLToPath, compared with a string
//                  holding "/" (startsWith, endsWith, includes, indexOf, ===,
//                  split) with no normalization in between: on Windows it
//                  holds "\". The #2918 break.
//   split-newline  `.split("\n")` on file or process output: a CRLF file or a
//                  Windows process leaves "\r" on every line. Split on /\r?\n/.
//                  Output is a read in the three lines above the split, a
//                  name assigned from one anywhere above it, or a call to a
//                  helper in the file that returns one.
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
  /path\.sep|path\.posix|posix\.|\\\\|replaceAll\(\s*["'`]\\|toPosix|toSlash|slash\(|normalizePath|pathToFileURL/;
// A "/" path split into segments and spread into path.join: the safe direction.
const SPREAD_SPLIT = /\.\.\.\s*[\w$.()[\]]+\.split\(\s*(["'`])\/\1\s*\)/g;
// What makes a path with the platform's separator. fileURLToPath answers "\"
// on Windows too.
const PATH_MAKER = String.raw`(?:path\.(?:relative|join|resolve|dirname)|\bfileURLToPath)\(`;
const MAKES_PATH = new RegExp(PATH_MAKER);
const SPLIT_NL = /\.split\(\s*(["'`])\\n\1\s*\)/;
const IDENT = String.raw`[A-Za-z_$][\w$]*`;
// A declaration's optional type annotation, `const x: string = …`.
const TYPED = String.raw`(?:\s*:\s*[^=]+?)?`;
const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
// Built once, not for each line: that was over a quarter of the scan's time.
const FUNCTION_HEADER = new RegExp(
  String.raw`(?:\bfunction\s*\*?\s*(${IDENT})\s*\(|(?:const|let|var)\s+(${IDENT})\s*=\s*(?:async\s+)?(?:function\b|\([^)]*\)\s*(?::[^=]+)?=>|${IDENT}\s*=>))`,
);
const PARAMS_OPEN = new RegExp(
  String.raw`(?:\bfunction\b[^(]*|(?:const|let|var)\s+${IDENT}\s*=\s*(?:async\s*)?)\(([^)]*)(\)?)`,
);
const PARAM = new RegExp(
  String.raw`(?:^|[(,])\s*(?:\.\.\.)?(${IDENT})\s*[?:,=)]?`,
  "g",
);
const ASSIGNS_PATH = new RegExp(
  String.raw`(?:const|let|var)\s+(${IDENT})${TYPED}\s*=\s*(?:await\s+)?${PATH_MAKER}`,
);
const DECLARES = new RegExp(
  String.raw`(?:const|let|var)\s+(${IDENT})${TYPED}\s*=(?![=>])`,
);
const ASSIGNS = new RegExp(String.raw`(?:^|[^\w$.])(${IDENT})\s*=(?![=>])`);
const OUTPUT =
  /readFileSync|readFile\(|\.stdout|\.stderr|execSync|execFileSync|spawnSync|\bexec\(|toString\(\)|\.text\(\)/;
const TMP = /(["'`])\/tmp(?:\/[^"'`]*)?\1|`\/tmp\//;

const FS_USE =
  /\bfs\.|fsp\.|mkdtemp|mkdir|writeFile|readFile|rmSync|\brm\(|existsSync|statSync|path\.(?:join|resolve)\(|\bcwd:|spawn|execFile|tmpdir/;

const stripComment = (line) => line.replace(/^\s*(?:\/\/|\*|\/\*).*$/, "");

/**
 * The statement that starts at `lines[i]`: up to the first line that ends
 * one, at most eight lines.
 */
function statementAt(lines, i) {
  const out = [];
  for (let j = i; j < Math.min(lines.length, i + 8); j++) {
    const w = stripComment(lines[j]);
    out.push(w);
    if (/;\s*$/.test(w)) break;
  }
  return out.join("\n");
}

/**
 * The functions in `lines` that return file or process output: a `return`
 * line, or a one-line arrow's body, that reads it. A return is the function's
 * whose header is the nearest one above it.
 */
function outputHelpers(lines) {
  const helpers = new Set();
  let current = null;
  for (let i = 0; i < lines.length; i++) {
    const line = stripComment(lines[i]);
    const header = line.match(FUNCTION_HEADER);
    if (header) {
      current = header[1] ?? header[2];
      // A one-line arrow whose body is the read.
      const body = line.slice(line.indexOf("=>") + 2);
      if (line.includes("=>") && !/^\s*\{?\s*$/.test(body) && OUTPUT.test(body))
        helpers.add(current);
    }
    // The return and the two lines after it: a chain longer than that is
    // callbacks, not the value read.
    if (
      current &&
      /\breturn\b/.test(line) &&
      OUTPUT.test(
        lines
          .slice(i, i + 3)
          .map(stripComment)
          .join("\n"),
      )
    )
      helpers.add(current);
  }
  return helpers;
}

/** The hits in one file's text: `{ rule, line, text }`. */
export function scan(text) {
  const lines = text.split(/\r?\n/);
  const hits = [];
  const add = (rule, i) =>
    hits.push({ rule, line: i + 1, text: lines[i].trim() });
  // Names assigned straight from a path maker with no normalization, each
  // with the pattern of its comparison.
  const pathVars = new Map();
  // Names last assigned file or process output, and the helpers that return it.
  const outputVars = new Set();
  const helpers = outputHelpers(lines);
  const helperCall =
    helpers.size > 0
      ? new RegExp(
          // A call, not the helper's own declaration.
          String.raw`(?<!function\s*\*?\s*)\b(?:${[...helpers].map(escapeRe).join("|")})\s*\(`,
        )
      : null;
  const isOutput = (rhs) =>
    OUTPUT.test(rhs) || (helperCall?.test(rhs) ?? false);
  // A function's parameter shadows a name assigned output outside it. Its
  // list may span lines: `params` is true until the list's ")".
  let params = false;
  const shadow = (list) => {
    for (const p of list.matchAll(PARAM)) outputVars.delete(p[1]);
  };
  for (let i = 0; i < lines.length; i++) {
    const line = stripComment(lines[i]);
    if (!line.trim()) continue;
    if (params) {
      const close = line.indexOf(")");
      shadow(close < 0 ? line : line.slice(0, close));
      params = close < 0;
    } else {
      const open = line.match(PARAMS_OPEN);
      if (open) {
        shadow(open[1]);
        params = !open[2];
      }
    }
    const assigned = line.match(ASSIGNS_PATH);
    if (
      assigned &&
      !NORMALIZED.test(
        line.slice(line.indexOf("=") + 1).replace(MAKES_PATH, ""),
      )
    ) {
      pathVars.set(
        assigned[1],
        new RegExp(
          `\\b${escapeRe(assigned[1])}\\s*(?:\\.(?:startsWith|endsWith|includes|indexOf|lastIndexOf|split)\\(|[!=]==)`,
        ),
      );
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
      for (const use of pathVars.values()) {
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
    // split-newline: on file or process output read here or in the lines
    // above, held in a name assigned it further up, or returned by a helper.
    // A line that already deals with "\r" (a CRLF replace first) is fine.
    if (SPLIT_NL.test(line) && !line.includes("\\r")) {
      const context = lines.slice(Math.max(0, i - 3), i + 1).join("\n");
      // What is split: the text before it, or the line above when the split
      // starts a chain line of its own.
      let before = line.slice(0, line.search(SPLIT_NL));
      if (!before.trim() && i > 0) before = stripComment(lines[i - 1]);
      const onVar = [...outputVars].some((v) =>
        new RegExp(
          String.raw`(?:^|[^\w$.])${escapeRe(v)}(?:\s*\.(?:trim|trimStart|trimEnd|toString)\(\))*\s*$`,
        ).test(before),
      );
      if (isOutput(context) || onVar) add("split-newline", i);
    }
    // A name assigned here holds output from now on, or stops holding it.
    const set = line.match(DECLARES) ?? line.match(ASSIGNS);
    if (set && !/^\s*(?:if|while|for|return)\b/.test(line)) {
      const rhs = statementAt(lines, i).slice(set.index + set[0].length);
      // A transform of itself (`docs = docs.replace(…)`) still holds output.
      const self = new RegExp(String.raw`(?:^|[^\w$.])${escapeRe(set[1])}\b`);
      if (isOutput(rhs)) outputVars.add(set[1]);
      else if (!(outputVars.has(set[1]) && self.test(rhs)))
        outputVars.delete(set[1]);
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
