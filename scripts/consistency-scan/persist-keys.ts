// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Persist keys, storage= and bare route tags (#2318, #2319): a text-only scan
// of Malloy packages for the annotations Publisher 0.19.1 fails at load, or
// warns about and will fail in a future release.
//
//   bun persist-keys.ts <dir> [<dir> ...] > findings.jsonl
//
// Reads every .malloy and .malloynb file under each directory. No Publisher
// imports, no compile: a line-level reading, so it can over-report (a `#`
// line inside a SQL string it could not tell from code) but never needs the
// package to compile. One JSON object per finding on stdout, then a summary
// on stderr. Block notes (`#| … |#`, `##| … |##`) and block comments are
// skipped whole; a note's position is the declaration after any blank lines,
// comments and other notes between.
//
// Rules:
//   R1    `#@ persist` with any key besides `persist` on a view or a named
//         query: persist-retired-key (fails the load), rewrite
//         `#(materialize) <keys>`. A bare `#@ persist` stays valid.
//   R2    The same on a source: deprecated-persist-keys, a warning in this
//         release (the source builds as before), failing in a future one.
//         The position is the next line that is not a note or blank:
//         `source:` is R2, `view:` or `query:` is R1, anything else is
//         reported as R1 with position "unknown".
//   R3    `storage=`. On a source (`#@ persist` or `#(materialize)`):
//         storage-rewritten, a warning in this release (still rewritten to an
//         extract, failing in a future release), rewrite
//         `#(extract) into="<connection>.<table>"`. On a view or named query
//         the load fails: materialize-retired-key on `#(materialize)`,
//         persist-retired-key on `#@ persist`.
//         On `#(rollup)`, `#(preaggregate)` or `#@ preaggregate`: a non-empty
//         value is storage-rewritten (dropped, with a warning); `storage=""`
//         is rollup-invalid (fails the load).
//   R4    A bare `#` or `##` tag whose first word is a route Publisher owns:
//         <route>-invalid (`index-invalid` for index_values,
//         `markdown-invalid` for text, `rollup-invalid` for preaggregate),
//         rewrite `#(<route>) …`. Words the Malloy renderer reads as
//         its own tags are exempt (EXEMPT below).

import { readdirSync, readFileSync, statSync } from "fs";
import { join } from "path";

/** Routes Publisher owns, each with the code a bare-tag spelling fails under. */
const OWNED: Record<string, string> = {
  authorize: "authorize-invalid",
  access_filter: "access-filter-invalid",
  classification: "classification-invalid",
  carries: "carries-invalid",
  secure: "secure-invalid",
  index: "index-invalid",
  index_values: "index-invalid",
  dbmeta: "dbmeta-invalid",
  doc: "doc-invalid",
  markdown: "markdown-invalid",
  text: "markdown-invalid",
  materialize: "materialize-invalid",
  rollup: "rollup-invalid",
  preaggregate: "rollup-invalid",
  extract: "extract-invalid",
  test: "test-invalid",
  dbt: "dbt-invalid",
  ingest: "ingest-invalid",
  contract: "contract-invalid",
};

/** Owned route words the Malloy renderer reads as its own bare tags. */
const EXEMPT = new Set(["column"]);

interface Finding {
  file: string;
  line: number;
  rule: "R1" | "R2" | "R3" | "R4";
  position?: string;
  code: string;
  text: string;
  rewrite: string;
}

function* malloyFiles(dir: string): Generator<string> {
  for (const name of readdirSync(dir)) {
    if (name === "node_modules" || name.startsWith(".")) continue;
    const path = join(dir, name);
    const st = statSync(path);
    if (st.isDirectory()) yield* malloyFiles(path);
    else if (/\.malloy(nb)?$/.test(name)) yield path;
  }
}

/** Top-level `key` / `key.sub` / `key {` words of a MOTLY payload, strings skipped. */
function keysOf(payload: string): string[] {
  const keys: string[] = [];
  let depth = 0;
  let i = 0;
  const s = payload;
  while (i < s.length) {
    const c = s[i];
    if (c === '"' || c === "'") {
      const q = c;
      i++;
      while (i < s.length && s[i] !== q) i += s[i] === "\\" ? 2 : 1;
      i++;
      continue;
    }
    if (c === "{" || c === "[") depth++;
    else if (c === "}" || c === "]") depth--;
    else if (/[A-Za-z_-]/.test(c) && (i === 0 || /[\s{,]/.test(s[i - 1]))) {
      const m = /^-?[A-Za-z_][\w]*/.exec(s.slice(i))!;
      if (depth === 0) keys.push(m[0]);
      i += m[0].length;
      continue;
    }
    i++;
  }
  return keys;
}

/** The value of `storage=` in a payload, or undefined. */
function storageValue(payload: string): string | undefined {
  const m =
    /(?:^|[\s{,])storage\s*=\s*("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s}\]]+)/.exec(
      payload,
    );
  return m?.[1];
}

/** Keys inside `persist { … }` in a `#@` payload. */
function nestedPersistKeys(payload: string): string[] {
  const m = /(?:^|\s)persist\s*\{([^}]*)\}/.exec(payload);
  return m ? keysOf(m[1]) : [];
}

/** Statement keywords that name what a note attaches to. */
const KEYWORD =
  /^(source|query|view|dimension|measure|join_one|join_many|join_cross|primary_key|rename|except|group_by|aggregate|nest|select|calculate|where|having)\s*:/;

/** The position keyword's word mapped to what `#@ persist` attaches to. */
function positionOf(word: string): string {
  return word === "source" || word === "query" || word === "view"
    ? word
    : "field";
}

/**
 * What the note on line `idx` attaches to, as the parser attaches it: the
 * first line after it that is not blank, a `//` or `--` comment, a block
 * comment, or another note (a multi-line triple-quoted `#(doc) """…"""`
 * included). A keyword there (`source:`, `view:`, `query:`) decides it; a
 * bare definition (`v is { … }`, inside `view:` or `source:` written once
 * for several definitions) takes the nearest keyword line before the note.
 */
function positionAfter(lines: string[], idx: number): string {
  let i = idx + 1;
  let inBlock = false;
  let inTripleNote = false;
  let inBlockNote = false;
  for (; i < lines.length; i++) {
    const l = lines[i].trim();
    if (inBlockNote) {
      if (/^\|##?$/.test(l)) inBlockNote = false;
      continue;
    }
    if (inTripleNote) {
      if ((l.match(/"""/g) ?? []).length % 2 === 1) inTripleNote = false;
      continue;
    }
    if (inBlock) {
      if (l.includes("*/")) {
        inBlock = false;
        const after = l.slice(l.indexOf("*/") + 2).trim();
        if (after === "") continue;
        return classify(after, lines, idx);
      }
      continue;
    }
    if (l === "" || l.startsWith("//") || l.startsWith("--")) continue;
    if (l.startsWith("/*")) {
      if (!l.includes("*/")) {
        inBlock = true;
        continue;
      }
      const after = l.slice(l.indexOf("*/") + 2).trim();
      if (after === "") continue;
      return classify(after, lines, idx);
    }
    if (/^##?\|/.test(l)) {
      inBlockNote = true;
      continue;
    }
    if (l.startsWith("#")) {
      if ((l.match(/"""/g) ?? []).length % 2 === 1) inTripleNote = true;
      continue;
    }
    return classify(l, lines, idx);
  }
  return "unknown";
}

function classify(line: string, lines: string[], idx: number): string {
  const keyword = KEYWORD.exec(line);
  if (keyword) return positionOf(keyword[1]);
  // A bare definition: the keyword line opening its list, before the note,
  // past earlier definitions of the same list (their blocks skipped whole).
  let depth = 0;
  for (let j = idx - 1; j >= 0; j--) {
    const l = lines[j].trim();
    depth += (l.match(/\}/g) ?? []).length - (l.match(/\{/g) ?? []).length;
    if (depth > 0) continue;
    if (depth < 0) break;
    if (
      l === "" ||
      l.startsWith("#") ||
      l.startsWith("//") ||
      l.startsWith("--")
    )
      continue;
    // The keyword ends its line, or its list's first definition follows it.
    const k =
      /(?:^|[\s{])(source|query|view|dimension|measure)\s*:\s*(?:$|[A-Za-z_`][\w`]*\s+is\b)/.exec(
        l,
      );
    if (k) return positionOf(k[1]);
    if (/^[A-Za-z_`][\w`]*\s+is\b/.test(l) || l.startsWith("}")) continue;
    break;
  }
  return "unknown";
}

function scanFile(file: string, out: Finding[]): void {
  const lines = readFileSync(file, "utf8").split("\n");
  let inTriple = false;
  let inBlockNote = false;
  let inBlockComment = false;
  lines.forEach((raw, idx) => {
    const trimmed = raw.trim();
    if (inBlockNote) {
      if (/^\|##?$/.test(trimmed)) inBlockNote = false;
      return;
    }
    if (inBlockComment) {
      if (trimmed.includes("*/")) inBlockComment = false;
      return;
    }
    if (/^##?\|/.test(trimmed)) {
      // A block note's body is prose or a tag spread over lines, never code.
      inBlockNote = true;
      return;
    }
    if (trimmed.startsWith("/*") && !trimmed.includes("*/")) {
      inBlockComment = true;
      return;
    }
    const tripleCount = (raw.match(/"""/g) ?? []).length;
    const wasInTriple = inTriple;
    if (tripleCount % 2 === 1) inTriple = !inTriple;
    if (wasInTriple) return;
    const line = raw.trimStart();
    if (!line.startsWith("#")) return;
    const at = idx + 1;
    const push = (
      rule: Finding["rule"],
      code: string,
      rewrite: string,
      position?: string,
    ) =>
      out.push({
        file,
        line: at,
        rule,
        code,
        text: line.trimEnd(),
        rewrite,
        position: position ?? positionAfter(lines, idx),
      });
    const rollupStorage = (value: string | undefined) => {
      if (value === undefined) return;
      if (value === '""' || value === "''") {
        push(
          "R3",
          "rollup-invalid",
          'remove storage="": it names nothing',
          "rollup",
        );
      } else {
        push(
          "R3",
          "storage-rewritten",
          "remove storage=: the rollup is built in its base's own warehouse",
          "rollup",
        );
      }
    };

    // `#@ …` / `##@ …`
    const sigil = /^##?@\s*(.*)$/.exec(line);
    if (sigil) {
      const payload = sigil[1];
      const keys = keysOf(payload);
      if (keys[0] === "persist" || keys.includes("persist")) {
        const storage = storageValue(payload);
        if (storage !== undefined) {
          const position = positionAfter(lines, idx);
          push(
            "R3",
            position === "view" || position === "query"
              ? "persist-retired-key"
              : "storage-rewritten",
            `#(extract) into="<connection>.<table>" (storage=${storage} is retired)`,
          );
          out[out.length - 1].position = position;
        }
        const others = [
          ...keys.filter((k) => k !== "persist"),
          ...nestedPersistKeys(payload),
        ].filter((k) => k !== "storage");
        if (others.length > 0) {
          const rest = payload
            .replace(/(^|\s)persist(\s*\{([^}]*)\})?/, (_m, pre, _b, inner) =>
              inner ? `${pre}${inner.trim()}` : pre,
            )
            .replace(
              /(?:^|\s)storage\s*=\s*("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s}\]]+)/,
              "",
            )
            .trim();
          const position = positionAfter(lines, idx);
          const rewrite = `#(materialize) ${rest}`.trim();
          if (position === "source") {
            push("R2", "deprecated-persist-keys", rewrite);
          } else {
            push("R1", "persist-retired-key", rewrite);
          }
          out[out.length - 1].position = position;
        }
      } else if (keys.includes("preaggregate")) {
        rollupStorage(storageValue(payload));
      }
      return;
    }

    // `#(route) …`
    const routed = /^##?\(([^)]*)\)\s*(.*)$/.exec(line);
    if (routed) {
      const [, route, payload] = routed;
      const storage = storageValue(payload);
      if (storage === undefined) return;
      if (route === "materialize") {
        const position = positionAfter(lines, idx);
        push(
          "R3",
          position === "view" || position === "query"
            ? "materialize-retired-key"
            : "storage-rewritten",
          `#(extract) into="<connection>.<table>" (storage=${storage} is retired)`,
        );
        out[out.length - 1].position = position;
      } else if (route === "rollup" || route === "preaggregate") {
        rollupStorage(storage);
      }
      return;
    }

    // Bare `# word …` / `## word …`
    const bare = /^(##?)\s+([A-Za-z_][\w]*)(.*)$/.exec(line);
    if (bare) {
      const [, hashes, word, rest] = bare;
      if (EXEMPT.has(word) || !(word in OWNED)) return;
      push("R4", OWNED[word], `${hashes}(${word})${rest}`);
    }
  });
}

const dirs = process.argv.slice(2);
if (dirs.length === 0) {
  console.error("usage: bun persist-keys.ts <dir> [<dir> ...]");
  process.exit(2);
}
const findings: Finding[] = [];
let files = 0;
for (const dir of dirs) {
  for (const file of malloyFiles(dir)) {
    files++;
    scanFile(file, findings);
  }
}
for (const f of findings) console.log(JSON.stringify(f));
const byRule: Record<string, number> = {};
for (const f of findings)
  byRule[`${f.rule} ${f.code}`] = (byRule[`${f.rule} ${f.code}`] ?? 0) + 1;
console.error(`${files} files, ${findings.length} findings`);
for (const [k, n] of Object.entries(byRule).sort())
  console.error(`  ${k}: ${n}`);
