#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * index-rule (#2312, #2322): find the index notes a Publisher with the index rule
 * refuses, in package files on disk, without loading them.
 *
 *   bun index-rule.ts <dir-or-file>... [--json]
 *
 * Walks each path for `.malloy` and `.malloynb` files (a notebook's malloy
 * cells only; `node_modules` and dot-directories skipped) and prints one line
 * per finding: `file:line: [code] text; fix`. Exits 1 when it found any, 0
 * when none, 2 on a usage error. `--json` prints one JSON object per finding
 * instead, then a summary object.
 *
 * The rule (packages/server/src/service/index_note.ts and the placement
 * check in annotation_placement.ts): only `#(index)`, on a line of its own,
 * on a dimension, with the keys below. Everything else fails the load:
 *
 *   index-invalid       `#(index_values)` in any form; `#(index)` spelled
 *                       another way; another note on its line; a bare word
 *                       or a value list; `#(index)` on a measure, view,
 *                       join, source, query, given or the model; a value
 *                       its key does not take: `refresh=` other than full
 *                       or incremental, a `freshness.window=` that is not a
 *                       whole number and one unit (s, m, h, d, w), a
 *                       `freshness.fallback=` other than live or stale_ok
 *                       (the retired "fail" named as such); a value
 *                       written on the `freshness` group itself.
 *   index-unparseable   a payload that does not parse.
 *   index-unknown-key   a key outside INDEX_KEY_PATHS, or a property nested
 *                       under one of them.
 *   index-retired-key   `sharing=` or `schedule=`.
 *
 * This reads text, not a compiled model, so two things are approximations:
 * the placement is the declaration that follows the note (or the field
 * keyword block it sits in), and the payload is read by a small MOTLY
 * reader that covers what index notes are written with. A Publisher load
 * is the authority; this is for finding the packages to look at.
 */

import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

/** The keys the index reads, as dotted paths. Keep in step with annotation_reader.ts. */
const INDEX_KEY_PATHS = ["refresh", "freshness.window", "freshness.fallback"];
const RETIRED_KEYS: Record<string, string> = {
  sharing: "set materialization.scope in publisher.json",
  schedule: "set materialization.schedule in publisher.json",
};
const KEYS_WORDS = `${INDEX_KEY_PATHS.slice(0, -1)
  .map((p) => `${p}=`)
  .join(", ")} and ${INDEX_KEY_PATHS.at(-1)}=`;
const REMOVE_IT = `remove it: #(index) reads only ${KEYS_WORDS}`;
const PRIMARY_KEY_FIX =
  "remove it; a primary key is declared with `primary_key:` on the source";

/** The values each key takes. Keep in step with index_note.ts `valueProblem` and materialization/domain/freshness.ts. */
const REFRESH_MODES = ["full", "incremental"];
const FRESHNESS_FALLBACKS = ["live", "stale_ok"];
const FRESHNESS_WINDOW_PROBLEM =
  "has a freshness.window= that is not a positive duration: write a whole " +
  'number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"';
const FALLBACK_FAIL_RETIRED =
  '`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "stale_ok"';
const quotedOr = (values: string[]) => values.map((v) => `"${v}"`).join(" or ");

/** Why `#(index)` refuses the value at `path` (undefined text: a number or a list), and its fix. */
function valueProblem(
  path: string,
  text: string | undefined,
): { why: string; fix: string } | undefined {
  let problem: string | undefined;
  if (path === "refresh") {
    if (text === undefined || !REFRESH_MODES.includes(text)) {
      problem = `has a refresh= that is not one of ${REFRESH_MODES.join(", ")}: use ${quotedOr(REFRESH_MODES)}`;
    }
  } else if (path === "freshness.window") {
    const m =
      text === undefined ? null : /^\s*(\d+)\s*([smhdw])\s*$/.exec(text);
    if (!m || !(Number(m[1]) > 0) || !Number.isSafeInteger(Number(m[1])))
      problem = FRESHNESS_WINDOW_PROBLEM;
  } else if (path === "freshness.fallback") {
    if (text === "fail") problem = FALLBACK_FAIL_RETIRED;
    else if (text === undefined || !FRESHNESS_FALLBACKS.includes(text)) {
      problem = `has a freshness.fallback= that is not one of ${FRESHNESS_FALLBACKS.join(", ")}: use ${quotedOr(FRESHNESS_FALLBACKS)}`;
    }
  }
  if (problem === undefined) return undefined;
  const split = problem.indexOf(": ");
  const why = problem.slice(0, split);
  return {
    why: why.startsWith("has a ") ? `#(index) ${why}` : why,
    fix: problem.slice(split + 2),
  };
}

interface Finding {
  file: string;
  line: number;
  code: string;
  text: string;
  message: string;
  fix: string;
}

const EXACT = /^#\(index\)(?=\s|$)/;
const COMMENT_FIX =
  "remove the text after `#(index)`; write a comment as `// …` on the line above";
const FAMILY = [
  /^##?\s*\(\s*index(?:_values)?\b/,
  /^##?[[{<]\s*index(?:_values)?\s*[\]}>]/,
  /^##?\|\s*[([{<]?\s*index(?:_values)?\b/,
];

type Placement =
  | "dimension"
  | "measure"
  | "view"
  | "join"
  | "source"
  | "query"
  | "given"
  | "model";

const KEYWORDS: Array<[RegExp, Placement]> = [
  [/^(?:(?:public|internal|private)\s+)?dimension\s*:/, "dimension"],
  [/^(?:(?:public|internal|private)\s+)?measure\s*:/, "measure"],
  [/^(?:(?:public|internal|private)\s+)?view\s*:/, "view"],
  [/^(?:(?:public|internal|private)\s+)?join_(?:one|many|cross)\s*:/, "join"],
  [/^source\s*:/, "source"],
  [/^query\s*:/, "query"],
  [/^given\s*:/, "given"],
];

function keywordOf(line: string): Placement | undefined {
  for (const [pattern, placement] of KEYWORDS) {
    if (pattern.test(line)) return placement;
  }
  return undefined;
}

/** Where trailing text starts: the first `#`, `--` or `//` outside quotes, or -1. */
function trailingText(payload: string): number {
  let quote: string | undefined;
  for (let i = 0; i < payload.length; i++) {
    const c = payload[i];
    if (quote) {
      if (c === "\\") i++;
      else if (c === quote) quote = undefined;
    } else if (c === '"' || c === "'" || c === "`") quote = c;
    else if (
      c === "#" ||
      payload.startsWith("--", i) ||
      payload.startsWith("//", i)
    )
      return i;
  }
  return -1;
}

/** The route word of a bracketed note: `index` in `#( index )`. */
const ROUTE_WORD = /^##?\|?\s*[([{<]?\s*([A-Za-z_][\w-]*)/;
const BRACKETED = /^#\|?\s*[([{<]/;
const INFLECTIONS = new Set(["indexes", "indices", "indexed", "indexvalue"]);

/** Edit distance counting a swap of neighbours as one edit. */
function swapDistance(a: string, b: string): number {
  const d = Array.from({ length: a.length + 1 }, (_, i) =>
    Array.from({ length: b.length + 1 }, (_, j) =>
      i === 0 ? j : j === 0 ? i : 0,
    ),
  );
  for (let i = 1; i <= a.length; i++) {
    for (let j = 1; j <= b.length; j++) {
      d[i]![j] = Math.min(
        d[i - 1]![j]! + 1,
        d[i]![j - 1]! + 1,
        d[i - 1]![j - 1]! + (a[i - 1] === b[j - 1] ? 0 : 1),
      );
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) {
        d[i]![j] = Math.min(d[i]![j]!, d[i - 2]![j - 2]! + 1);
      }
    }
  }
  return d[a.length]![b.length]!;
}

/** Whether a route word reaches for `index` / `index_values` (annotation_reader.ts `reachesForIndex`). */
function reachesForIndex(word: string): boolean {
  const f = word.toLowerCase().replace(/[-_\s]/g, "");
  return (
    f === "index" ||
    f === "indexvalues" ||
    INFLECTIONS.has(f) ||
    swapDistance(f, "index") <= 1 ||
    swapDistance(f, "indexvalues") <= 2
  );
}

function isFamily(text: string): boolean {
  if (FAMILY.some((p) => p.test(text))) return true;
  const word = ROUTE_WORD.exec(text)?.[1];
  return BRACKETED.test(text) && word !== undefined && reachesForIndex(word);
}

/** Why a note that reaches for the index is not `#(index)`, and its fix (index_note.ts `spellingProblem`). */
function spellingProblem(
  text: string,
  dropped: string[],
): { why: string; fix: string } {
  const word = ROUTE_WORD.exec(text)?.[1] ?? "";
  if (word === "index_values") {
    return {
      why: "`#(index_values)` is no longer read",
      fix: `write \`#(index)\`${dropped.length ? ` without ${dropped.map((k) => `${k}=`).join(", ")}, which it does not read` : ""}`,
    };
  }
  if (word !== "index")
    return {
      why: `\`${word}\` is not read as \`#(index)\``,
      fix: "write `#(index)`",
    };
  if (/^#\(index\)\S/.test(text))
    return {
      why: "nothing glued to `#(index)` is read",
      fix: "put a space after `#(index)`",
    };
  if (
    /^#\(\s*index\b[^)]*\S\s*\)/.test(text) &&
    !/^#\(\s*index\s*\)/.test(text)
  ) {
    return {
      why: "its keys are inside the parentheses, where they are not read",
      fix: "write `#(index)` with its keys after it",
    };
  }
  if (/^#\s+\(|^#\(\s/.test(text) || /^#\(index\s+\)/.test(text)) {
    return {
      why: "a space inside or before the parentheses hides it from the index",
      fix: "write `#(index)`, with no spaces",
    };
  }
  return {
    why: "the index reads only `#(index)`, with parentheses, as a line note",
    fix: "write `#(index)`",
  };
}

/** One property a payload declares: its path, and whether it has a value or properties. */
interface Prop {
  path: string;
  bare: boolean;
  /** The value as text: a quoted string unquoted, a bare word as written; undefined for a number or a list. */
  text?: string;
}

/**
 * A small MOTLY reader: `key`, `key=value`, `a.b=value`, `key { … }`, with
 * quoted, numeric, bare-word and `[…]` values, separated by spaces or
 * commas. Returns the leaf properties, or an error.
 */
function readProps(text: string): { props: Prop[] } | { error: string } {
  let i = 0;
  const props: Prop[] = [];
  const ws = () => {
    while (i < text.length && /[\s,]/.test(text[i]!)) i++;
  };
  const ident = (): string | undefined => {
    const m = /^-?[A-Za-z_][\w]*/.exec(text.slice(i));
    if (!m) return undefined;
    i += m[0].length;
    return m[0];
  };
  let read: string | undefined;
  const value = (): boolean => {
    read = undefined;
    const rest = text.slice(i);
    const quoted = /^("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')/.exec(rest);
    if (quoted) {
      i += quoted[0].length;
      read = quoted[0].slice(1, -1).replace(/\\(.)/g, "$1");
      return true;
    }
    if (rest.startsWith("[")) {
      let depth = 0;
      for (; i < text.length; i++) {
        const c = text[i];
        if (c === '"' || c === "'") {
          const q = c;
          for (i++; i < text.length && text[i] !== q; i++) {
            if (text[i] === "\\") i++;
          }
        } else if (c === "[") depth++;
        else if (c === "]" && --depth === 0) {
          i++;
          return true;
        }
      }
      return false;
    }
    const word = /^[^\s,{}[\]=]+/.exec(rest);
    if (word) {
      i += word[0].length;
      if (!/^-?\d+(?:\.\d+)?$/.test(word[0])) read = word[0];
      return true;
    }
    return false;
  };
  const block = (prefix: string): string | undefined => {
    for (;;) {
      ws();
      if (i >= text.length) return prefix ? "Unclosed {" : undefined;
      if (text[i] === "}") {
        if (!prefix) return "Unexpected }";
        i++;
        return undefined;
      }
      const first = ident();
      if (first === undefined) return "Expected an identifier";
      let path = first;
      while (text[i] === ".") {
        i++;
        const next = ident();
        if (next === undefined) return "Expected an identifier";
        path += `.${next}`;
      }
      const full = prefix ? `${prefix}.${path}` : path;
      ws();
      if (text[i] === "=") {
        i++;
        ws();
        if (!value()) return "Expected a value";
        ws();
        if (text[i] === "{") {
          i++;
          props.push({ path: full, bare: false, text: read });
          const err = block(full);
          if (err) return err;
          continue;
        }
        props.push({ path: full, bare: false, text: read });
      } else if (text[i] === "{") {
        i++;
        const before = props.length;
        const err = block(full);
        if (err) return err;
        if (props.length === before) props.push({ path: full, bare: true });
      } else if (!first.startsWith("-")) {
        props.push({ path: full, bare: true });
      }
    }
  };
  const err = block("");
  return err ? { error: err } : { props };
}

function editDistance(a: string, b: string): number {
  let prev = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const cur = [i];
    for (let j = 1; j <= b.length; j++) {
      cur[j] = Math.min(
        prev[j]! + 1,
        cur[j - 1]! + 1,
        prev[j - 1]! + (a[i - 1] === b[j - 1] ? 0 : 1),
      );
    }
    prev = cur;
  }
  return prev[b.length]!;
}

function nearest(path: string): string | undefined {
  const grouped = INDEX_KEY_PATHS.find((known) => known.endsWith(`.${path}`));
  if (grouped) return grouped;
  let best: [string, number] | undefined;
  for (const known of INDEX_KEY_PATHS) {
    const d = editDistance(path.toLowerCase(), known);
    if (d <= 2 && (!best || d < best[1])) best = [known, d];
  }
  return best?.[0];
}

/** The findings on one index note's text, its placement aside. */
function noteFindings(
  text: string,
): Array<Pick<Finding, "code" | "message" | "fix">> {
  const out: Array<Pick<Finding, "code" | "message" | "fix">> = [];
  const add = (code: string, message: string, fix: string) =>
    out.push({ code, message, fix });
  if (text.startsWith("##")) return out;
  if (!EXACT.test(text)) {
    const routed = /^#[([{<]index_values[)\]}>]\s(.*)$/.exec(text);
    const read = routed ? readProps(routed[1]!) : undefined;
    const tops = INDEX_KEY_PATHS.map((p) => p.split(".")[0]);
    const dropped =
      read && "props" in read
        ? [
            ...new Set(
              read.props
                .map((p) => p.path.split(".")[0]!.toLowerCase())
                .filter((k) => !tops.includes(k)),
            ),
          ]
        : [];
    const { why, fix } = spellingProblem(text, dropped);
    add("index-invalid", why, fix);
    return out;
  }
  const payload = text.slice("#(index)".length);
  const trailing = trailingText(payload);
  const head = trailing < 0 ? payload : payload.slice(0, trailing);
  if (trailing >= 0) {
    const rest = payload.slice(trailing).trim();
    const doc = /^#\s*\(\s*doc\b/.test(rest) || rest.startsWith('#"');
    add(
      "index-invalid",
      `\`${rest}\` shares the line, where it is not read`,
      doc ? "move `#(doc)` to its own line" : COMMENT_FIX,
    );
  }
  if (/^\s*["'`[]/.test(head)) {
    add("index-invalid", "#(index) takes keys, not a value list", REMOVE_IT);
    return out;
  }
  const read = readProps(head);
  if ("error" in read) {
    add(
      "index-unparseable",
      `does not parse (${read.error}), so its keys cannot be read`,
      `fix its syntax, as #(index) refresh="…"`,
    );
    return out;
  }
  // A repeated key is read with its last value, in its first position.
  const last = new Map<string, Prop>();
  for (const prop of read.props) last.set(prop.path, prop);
  for (const { path, bare, text: value } of last.values()) {
    const top = path.split(".")[0]!;
    if (INDEX_KEY_PATHS.some((known) => path.startsWith(`${known}.`))) {
      // A key's value takes no properties of its own.
      add(
        "index-unknown-key",
        `\`${path}=\` is not a key #(index) reads, so it does nothing`,
        REMOVE_IT,
      );
    } else if (
      !bare &&
      INDEX_KEY_PATHS.some((known) => known.startsWith(`${path}.`))
    ) {
      // A group holds keys; a value written on it is never read.
      const grouped = INDEX_KEY_PATHS.filter((known) =>
        known.startsWith(`${path}.`),
      );
      add(
        "index-invalid",
        `\`${path}=\` has a value of its own, which #(index) does not read`,
        `write ${grouped.map((k) => `\`${k}=…\``).join(" or ")}`,
      );
    } else if (bare) {
      if (["primary_key", "primary"].includes(path.toLowerCase())) {
        add(
          "index-invalid",
          `\`${path}\` is a bare word #(index) does not read`,
          PRIMARY_KEY_FIX,
        );
      } else if (INDEX_KEY_PATHS.includes(path)) {
        add(
          "index-invalid",
          `\`${path}\` has no value`,
          `give it one, as ${path}="…"`,
        );
      } else {
        add(
          "index-invalid",
          `\`${path}\` is a bare word #(index) does not read`,
          REMOVE_IT,
        );
      }
    } else if (INDEX_KEY_PATHS.includes(path)) {
      const problem = valueProblem(path, value);
      if (problem) add("index-invalid", problem.why, problem.fix);
    } else if (!path.includes(".") && top.toLowerCase() in RETIRED_KEYS) {
      add(
        "index-retired-key",
        `\`${top}=\` is no longer read on #(index)`,
        RETIRED_KEYS[top.toLowerCase()]!,
      );
    } else {
      const near = nearest(path);
      add(
        "index-unknown-key",
        `\`${path}=\` is not a key #(index) reads, so it does nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
        REMOVE_IT,
      );
    }
  }
  return out;
}

/**
 * The lines Malloy reads as code, each with its 1-based line number: block
 * comments, `//` and `--` comments and triple-quoted strings blanked, and
 * for a notebook only its malloy cells.
 */
function codeLines(source: string, notebook: boolean): Array<[number, string]> {
  const lines = source.split(/\r?\n/);
  const out: Array<[number, string]> = [];
  let inMalloyCell = !notebook;
  let inBlock = false;
  let inTriple = false;
  lines.forEach((raw, index) => {
    if (notebook && raw.startsWith(">>>")) {
      inMalloyCell = raw.trim() === ">>>malloy";
      return;
    }
    if (!inMalloyCell) return;
    let line = raw;
    if (inTriple) {
      const end = line.indexOf('"""');
      if (end < 0) return;
      inTriple = false;
      line = " ".repeat(end + 3) + line.slice(end + 3);
    }
    if (inBlock) {
      const end = line.indexOf("*/");
      if (end < 0) return;
      inBlock = false;
      line = " ".repeat(end + 2) + line.slice(end + 2);
    }
    const trimmed = line.trimStart();
    if (!trimmed.startsWith("#")) {
      // Track a block comment or triple-quoted string opened on a code line.
      const triples = line.split('"""').length - 1;
      if (triples % 2 === 1) inTriple = true;
      if (/\/\*/.test(line) && !/\*\//.test(line.slice(line.indexOf("/*")))) {
        inBlock = true;
      }
      if (/^(\/\/|--)/.test(trimmed)) return;
    }
    out.push([index + 1, line]);
  });
  return out;
}

/** Where a note on code line `at` sits: the declaration after it, or the keyword block it is in. */
function placementAt(
  lines: Array<[number, string]>,
  at: number,
): Placement | undefined {
  for (let k = at + 1; k < lines.length; k++) {
    const next = lines[k]![1].trim();
    if (next === "" || next.startsWith("#")) continue;
    const keyword = keywordOf(next);
    if (keyword) return keyword;
    if (/^[A-Za-z_`][\w`]*\s+is\b/.test(next)) break;
    return undefined;
  }
  for (let k = at - 1; k >= 0; k--) {
    const prev = lines[k]![1].trim();
    const keyword = keywordOf(prev);
    if (keyword && /:\s*$/.test(prev)) return keyword;
    if (keyword) return undefined;
    if (/[{}]\s*$/.test(prev)) return undefined;
  }
  return undefined;
}

/**
 * For each code line, whether it starts inside a query's or view's body: a
 * `{` opened after `->`, after `view:`/`nest:`/`query:`/`run:` on its line,
 * or inside another such body.
 */
function outputLines(lines: Array<[number, string]>): boolean[] {
  const stack: boolean[] = [];
  return lines.map(([, raw]) => {
    const inside = stack.at(-1) ?? false;
    const trimmed = raw.trimStart();
    if (!trimmed.startsWith("#")) {
      let quote: string | undefined;
      for (let i = 0; i < raw.length; i++) {
        const c = raw[i];
        if (quote) {
          if (c === "\\") i++;
          else if (c === quote) quote = undefined;
        } else if (c === '"' || c === "'" || c === "`") quote = c;
        else if (raw.startsWith("//", i) || raw.startsWith("--", i)) break;
        else if (c === "{") {
          const before = raw.slice(0, i);
          stack.push(
            (stack.at(-1) ?? false) ||
              /->\s*$/.test(before) ||
              /\b(?:view|nest|query|run)\s*:/.test(before),
          );
        } else if (c === "}") stack.pop();
      }
    }
    return inside;
  });
}

function scanFile(file: string): Finding[] {
  const source = readFileSync(file, "utf8");
  const lines = codeLines(source, file.endsWith(".malloynb"));
  const findings: Finding[] = [];
  const output = outputLines(lines);
  lines.forEach(([lineNo, raw], k) => {
    const text = raw.trim();
    if (!isFamily(text)) return;
    // A query's or view's output field: the server checks only #(column) there.
    if (output[k]) return;
    const add = (f: Pick<Finding, "code" | "message" | "fix">) =>
      findings.push({ file, line: lineNo, text, ...f });
    if (text.startsWith("##")) {
      add({
        code: "index-invalid",
        message:
          "`##(index)` is misplaced: it is on the model file, where nothing reads it",
        fix: "move it onto a dimension, or remove it",
      });
      return;
    }
    noteFindings(text).forEach(add);
    // Placement is checked for a note on the route, as the server reads it.
    const onRoute = /^#\|?[([{<]index(?:_values)?[)\]}>]/.test(text);
    const placement = onRoute ? placementAt(lines, k) : undefined;
    if (placement && placement !== "dimension") {
      add({
        code: "index-invalid",
        message: `\`#(index)\` is misplaced: it is on a ${placement}, where nothing reads it, and it attaches to a dimension`,
        fix: "move it onto a dimension, or remove it",
      });
    }
  });
  return findings;
}

function walk(path: string, out: string[]): void {
  const stat = statSync(path);
  if (stat.isFile()) {
    if (/\.malloy(nb)?$/.test(path)) out.push(path);
    return;
  }
  if (!stat.isDirectory()) return;
  for (const entry of readdirSync(path).sort()) {
    if (entry === "node_modules" || entry.startsWith(".")) continue;
    walk(join(path, entry), out);
  }
}

function main(argv: string[]): number {
  const json = argv.includes("--json");
  const paths = argv.filter((a) => a !== "--json");
  if (paths.length === 0) {
    console.error("usage: bun index-rule.ts <dir-or-file>... [--json]");
    return 2;
  }
  const files: string[] = [];
  for (const p of paths) walk(p, files);
  const findings = files.flatMap(scanFile);
  const byCode: Record<string, number> = {};
  for (const f of findings) byCode[f.code] = (byCode[f.code] ?? 0) + 1;
  const filesWith = new Set(findings.map((f) => f.file));
  if (json) {
    for (const f of findings) console.log(JSON.stringify(f));
    console.log(
      JSON.stringify({
        summary: {
          filesScanned: files.length,
          filesWithFindings: filesWith.size,
          findings: findings.length,
          byCode,
        },
      }),
    );
  } else {
    for (const f of findings) {
      console.log(
        `${f.file} line ${f.line}: \`${f.text}\`: ${f.message}; ${f.fix} [${f.code}]`,
      );
    }
    console.log(
      `${files.length} files scanned, ${filesWith.size} with findings, ${findings.length} findings` +
        (findings.length
          ? ` (${Object.entries(byCode)
              .map(([c, n]) => `${c} ${n}`)
              .join(", ")})`
          : ""),
    );
  }
  return findings.length > 0 ? 1 : 0;
}

process.exit(main(process.argv.slice(2)));
