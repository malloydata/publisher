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
//                  The output is read on the lines just above, or earlier into
//                  a name the split uses, or by a helper whose return the
//                  split uses.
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
const MAKES_PATH =
  /path\.(?:relative|join|resolve|dirname)\(|\bfileURLToPath\(/;
const SPLIT_NL = /\.split\(\s*(["'`])\\n\1\s*\)/;
const OUTPUT =
  /readFileSync|readFile\(|\.stdout|\.stderr|execSync|execFileSync|spawnSync|\bexec\(|toString\(\)|\.text\(\)/;
const TMP = /(["'`])\/tmp(?:\/[^"'`]*)?\1|`\/tmp\//;

const FS_USE =
  /\bfs\.|fsp\.|mkdtemp|mkdir|writeFile|readFile|rmSync|\brm\(|existsSync|statSync|path\.(?:join|resolve)\(|\bcwd:|spawn|execFile|tmpdir/;

const stripComment = (line) => line.replace(/^\s*(?:\/\/|\*|\/\*).*$/, "");

const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const ENDS_STATEMENT = /[;{}]\s*$/;

/** Lines `from` on, up to and including the first that ends a statement (at most `max`). */
function statementFrom(lines, from, max = 8) {
  const out = [];
  for (let j = from; j < Math.min(lines.length, from + max); j++) {
    out.push(lines[j]);
    if (/;\s*$/.test(lines[j])) break;
  }
  return out.join("\n");
}

/** Lines back from `i` to the start of its statement (at most `max`), joined. */
function statementTo(lines, i, max = 8) {
  let from = i;
  while (from > 0 && i - from < max && !ENDS_STATEMENT.test(lines[from - 1]))
    from--;
  return lines.slice(from, i + 1).join("\n");
}

// A read, for a name or a helper that holds one: OUTPUT without its loose
// `toString()` and with `exec(` only as a call, not a RegExp's `.exec(`.
const READ =
  /readFileSync|readFile\(|\.stdout|\.stderr|execSync|execFileSync|spawnSync|(?<![.\w$])exec\(|\.text\(\)/;

/** The line where the block a line at `indent` sits in closes (or the file's end). */
function blockEnd(lines, from, indent) {
  for (let j = from + 1; j < lines.length; j++) {
    const m = lines[j].match(/^(\s*)\}/);
    if (m && m[1].length < indent) return j;
  }
  return lines.length;
}

/**
 * What holds file or process output: names assigned from a read
 * (`const out = execSync(...)`, `const { stdout } = spawnSync(...)`), each
 * with the lines it is in scope for, and helpers that return a read.
 */
function outputHolders(lines) {
  const names = []; // { name, from, to }
  const helpers = new Set();
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(
      /(?:const|let|var)\s+(\{[^}]*\}|[A-Za-z_$][\w$]*)\s*=(?!=)(.*)$/,
    );
    if (!m) continue;
    const stmt = statementFrom(lines, i);
    const rhs = stmt.slice(stmt.indexOf(m[2]));
    // An arrow helper: `const read = (f) => fs.readFileSync(f, "utf8")`.
    if (/^\s*(?:async\s*)?(?:\([^)]*\)|[\w$]+)\s*=>/.test(m[2])) continue;
    if (!READ.test(rhs) || SPLIT_NL.test(rhs) || /\\r/.test(rhs)) continue;
    const indent = lines[i].match(/^\s*/)[0].length;
    const scope = { from: i + 1, to: blockEnd(lines, i, indent) };
    if (m[1].startsWith("{")) {
      for (const n of m[1].slice(1, -1).split(","))
        if (/^\s*(?:stdout|stderr)\b/.test(n))
          names.push({ name: n.split(":").pop().trim(), ...scope });
    } else {
      names.push({ name: m[1], ...scope });
    }
  }
  // Helpers: a function whose return is a read, or a name holding one.
  const reads = (text, at) =>
    READ.test(text) ||
    names.some(
      (n) =>
        n.from <= at &&
        at < n.to &&
        new RegExp(`\\b${escapeRe(n.name)}\\b`).test(text),
    );
  for (let i = 0; i < lines.length; i++) {
    const def =
      lines[i].match(
        /^(\s*)(?:export\s+)?(?:async\s+)?function\s*\*?\s*([\w$]+)\s*\(/,
      ) ||
      lines[i].match(
        /^(\s*)(?:export\s+)?(?:const|let)\s+([\w$]+)\s*=\s*(?:async\s*)?(?:\([^)]*\)|[\w$]+)\s*(?::[^=]*)?=>/,
      );
    if (!def) continue;
    const [, indent, name] = def;
    const arrowBody = lines[i].match(/=>\s*(?!\{)(\S.*)$/);
    if (arrowBody) {
      const body = statementFrom(lines, i).slice(lines[i].indexOf("=>"));
      if (reads(body, i) && !SPLIT_NL.test(body) && !/\\r/.test(body))
        helpers.add(name);
      continue;
    }
    for (let j = i + 1; j < lines.length; j++) {
      if (new RegExp(`^${indent}\\}`).test(lines[j])) break;
      if (!/^\s*return\b/.test(lines[j])) continue;
      const ret = statementFrom(lines, j);
      if (reads(ret, j) && !SPLIT_NL.test(ret) && !/\\r/.test(ret)) {
        helpers.add(name);
        break;
      }
    }
  }
  return { names, helpers };
}

/** The hits in one file's text: `{ rule, line, text }`. */
export function scan(text) {
  const lines = text.split(/\r?\n/);
  const hits = [];
  const add = (rule, i) =>
    hits.push({ rule, line: i + 1, text: lines[i].trim() });
  // Names assigned straight from a MAKES_PATH call with no normalization.
  const pathVars = new Set();
  const code = lines.map(stripComment);
  const holders = outputHolders(code);
  const CALLS_HELPER = holders.helpers.size
    ? new RegExp(
        [...holders.helpers].map((n) => `\\b${escapeRe(n)}\\s*\\(`).join("|"),
      )
    : null;
  // Whether a statement ending on line `i` reads a holder in scope there.
  const usesHolder = (stmt, i) =>
    CALLS_HELPER?.test(stmt) ||
    holders.names.some(
      (n) =>
        n.from <= i &&
        i < n.to &&
        new RegExp(`\\b${escapeRe(n.name)}\\b(?!\\s*[:(])`).test(stmt),
    );
  for (let i = 0; i < lines.length; i++) {
    const line = stripComment(lines[i]);
    if (!line.trim()) continue;
    const assigned = line.match(
      /(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(?:path\.(?:relative|join|resolve|dirname)|fileURLToPath)\(/,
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
    // split-newline: on file or process output read here or in the lines above,
    // or held by a name or returned by a helper the split's statement uses.
    // A line that already deals with "\r" (a CRLF replace first) is fine.
    if (SPLIT_NL.test(line) && !line.includes("\\r")) {
      const context = lines.slice(Math.max(0, i - 3), i + 1).join("\n");
      const stmt = statementTo(code, i);
      if (OUTPUT.test(context) || usesHolder(stmt, i)) add("split-newline", i);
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
