// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Annotation notes: placement and parse (#2302), and every other check the load runs on one note.
//
// Each note is placed (model, source, query, given, dimension, measure, view, join, or a query's
// output) and handed to the server's own per-note scan (annotation_near_miss.ts
// `annotationNearMisses`), which fails the load on:
//   - <route>-invalid            a note where its route does not attach, a bare `# doc` tag named
//                                for an owned route, an #(index) or #(column) problem
//   - <route>-unparseable        a note whose tag does not parse
//   - materialization-near-miss  a misspelled materialization route or directive (`#(materialise)`,
//                                `#@ persits`, `# persist`)
//   - annotation-old-key-form    an old key or value spelling
// Its warnings (`annotation-near-miss`, `annotation-malformed-route`) leave the package loading
// and are left out. It also reports
//   - annotation-gate-near-miss  a misspelled #(authorize) or #(access_filter), which fails the load
//   - extract-unparseable        an #(extract) whose tag does not parse
//   - reserved                   a note on a reserved route (#(test), #(dbt), #(ingest),
//                                #(contract)): a warning; it loads and nothing reads it yet
//
// It reads text only: no connection, no schema, no compile. Placement comes from Malloy's own
// parser tokens, the rules from the Publisher checkout itself, so the scan and the server agree.
// A statement note's field count is not known here; statement-notes.ts checks that rule.
//
// Usage, from a Publisher checkout (0.19.1 or later) with `bun install` run:
//   bun <this file> <publisher-checkout> <packages-dir> [--json]
// Every .malloy file under <packages-dir> is read. A package is the directory holding the nearest
// publisher.json. A .malloynb notebook's code cells are read, each at its line in the file;
// its markdown cells are prose and never read.
// Exit code: 0 when nothing would fail, 1 when something would, 2 on a usage error.

import * as fs from "fs";
import * as path from "path";

const [checkout, root, ...flags] = process.argv.slice(2);
if (!checkout || !root) {
  console.error(
    "usage: bun annotation-placement.ts <publisher-checkout> <packages-dir> [--json]",
  );
  process.exit(2);
}
const json = flags.includes("--json");
const server = path.resolve(checkout, "packages/server");
const { MalloyTranslator } = await import(
  path.join(server, "node_modules/@malloydata/malloy/dist/index.js")
).catch(
  () =>
    import(
      path.resolve(checkout, "node_modules/@malloydata/malloy/dist/index.js")
    ),
);
const reader = await import(
  path.join(server, "src/service/annotation_reader.ts")
);
const nearMiss = await import(
  path.join(server, "src/service/annotation_near_miss.ts")
);
const notebook = await import(
  path.join(server, "src/service/deprecated/malloynb.ts")
);
const authorize = await import(path.join(server, "src/service/authorize.ts"));
const motly = await import(path.join(server, "src/service/motly.ts"));

type Placement =
  | "model"
  | "source"
  | "query"
  | "given"
  | "dimension"
  | "measure"
  | "view"
  | "join";

const NOTE_OPENERS = new Set([
  "ANNOTATION",
  "DOC_ANNOTATION",
  "BLOCK_ANNOTATION_BEGIN",
  "DOC_BLOCK_ANNOTATION_BEGIN",
]);
const NOTE_TOKENS = new Set([
  ...NOTE_OPENERS,
  "BLOCK_ANNOTATION_TEXT",
  "BLOCK_ANNOTATION_END",
]);
const TOP: Record<string, Placement> = {
  source: "source",
  query: "query",
  given: "given",
};
const IN_SOURCE: Record<string, Placement> = {
  dimension: "dimension",
  measure: "measure",
  view: "view",
  join_one: "join",
  join_many: "join",
  join_cross: "join",
};
// A query's output fields, as the struct they become reads them.
const IN_QUERY: Record<string, Placement> = {
  group_by: "dimension",
  select: "dimension",
  project: "dimension",
  aggregate: "dimension",
  calculate: "dimension",
  nest: "dimension",
};
// A field an include names, re-annotated; the server reads it as the field it is.
const IN_INCLUDE: Record<string, Placement> = {
  public: "dimension",
  private: "dimension",
  internal: "dimension",
};
const ACCESS = new Set(["public", "private", "internal"]);
const RESERVED = Object.entries(reader.PUBLISHER_ROUTES)
  .filter(([, spec]) => (spec as { reserved?: boolean }).reserved)
  .map(([route]) => route);

/** The fields of Malloy's lexer tokens the scan reads. */
interface Token {
  type: number;
  text?: string;
  line: number;
  channel?: number;
}
interface TokenStream {
  getTokens?: () => Token[];
  tokenSource?: {
    vocabulary?: { getSymbolicName: (type: number) => string | null };
  };
}

interface Row {
  package: string;
  file: string;
  line: number;
  kind: string;
  route: string;
  placement?: string;
  note: string;
  message: string;
  severity: "fail" | "warn";
}

function* malloyFiles(dir: string): Generator<string> {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "node_modules" || entry.name.startsWith(".")) continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) yield* malloyFiles(full);
    else if (entry.name.endsWith(".malloy") || entry.name.endsWith(".malloynb"))
      yield full;
  }
}

function packageOf(file: string): string {
  for (
    let dir = path.dirname(file);
    dir.startsWith(path.resolve(root));
    dir = path.dirname(dir)
  ) {
    if (fs.existsSync(path.join(dir, "publisher.json")))
      return path.relative(root, dir) || ".";
    if (dir === path.dirname(dir)) break;
  }
  return path.relative(root, path.dirname(file)) || ".";
}

/** Each note in `text` with where it sits, read from Malloy's parse-step tokens. */
function placedNotes(
  url: string,
  text: string,
): { text: string; line: number; placement?: Placement }[] | undefined {
  const translator = new MalloyTranslator(url, null, {
    urls: { [url]: text },
  });
  const step = translator.parseStep.step(translator);
  const stream = step.parse?.tokenStream as unknown as TokenStream | undefined;
  const tokens = stream?.getTokens?.();
  const vocabulary = stream?.tokenSource?.vocabulary;
  if (!tokens || !vocabulary) return undefined;
  const symbol = (t: Token) => vocabulary.getSymbolicName(t.type) ?? "";
  const isCode = (t: Token) =>
    (t.channel ?? 0) === 0 &&
    !NOTE_TOKENS.has(symbol(t)) &&
    symbol(t) !== "EOF";
  // The braces a token is inside: a source's extension (`nested` inside a
  // join, or the inline source a query runs on), or a query.
  // `decl` is the last stage of a source's or a join's query, whose
  // outputs are that struct's fields, which the server checks as declared.
  const blocks: {
    kind: "source" | "include" | "decl" | "query";
    nested: boolean;
  }[] = [];
  /** Whether the braces opening at `i` are followed by `->`: an inline query source. */
  const queriedAfter = (i: number): boolean => {
    let depth = 0;
    for (let j = i; j < tokens.length; j++) {
      if (!isCode(tokens[j])) continue;
      const t = tokens[j].text;
      if (t === "{") depth++;
      else if (t === "}" && --depth === 0) {
        return tokens.slice(j + 1).find(isCode)?.text === "->";
      }
    }
    return false;
  };
  // The last statement keyword (`dimension:`) at each depth.
  const section: (string | undefined)[] = [undefined];
  let lastCode = "";
  let inJoin = false;
  const out: {
    text: string;
    line: number;
    placement?: Placement;
    nested?: true;
    output?: true;
  }[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    const name = symbol(token);
    if (isCode(token)) {
      const word = String(token.text ?? "");
      const lower = word.toLowerCase();
      if (name === "OCURLY" || word === "{") {
        const parent = blocks.at(-1);
        if (lastCode === "include") {
          blocks.push({
            kind: "include",
            nested:
              inJoin ||
              (parent?.nested ?? false) ||
              (parent === undefined && queriedAfter(i)),
          });
        } else if (lastCode === "extend") {
          blocks.push({
            kind: "source",
            nested:
              inJoin ||
              (parent?.nested ?? false) ||
              (parent === undefined &&
                (section[0] === "query" || queriedAfter(i))),
          });
        } else if (
          !queriedAfter(i) &&
          ((lastCode === "->" &&
            ((parent === undefined && section[0] === "source") ||
              (parent?.kind === "source" && inJoin))) ||
            (parent?.kind === "decl" && section[section.length - 1] === "nest"))
        ) {
          blocks.push({ kind: "decl", nested: parent !== undefined });
        } else {
          blocks.push({ kind: "query", nested: true });
        }
        section.push(undefined);
        inJoin = false;
      } else if (name === "CCURLY" || word === "}") {
        blocks.pop();
        section.pop();
        inJoin = false;
      } else {
        const next = tokens.slice(i + 1).find(isCode);
        const keyword = lower.replace(/:$/, "");
        if (lower.endsWith(":") || next?.text === ":")
          section[section.length - 1] = keyword;
        if (/^join_(one|many|cross)$/.test(keyword)) inJoin = true;
      }
      lastCode = lower;
      continue;
    }
    if (!NOTE_OPENERS.has(name)) continue;
    let noteText = String(token.text ?? "");
    if (name.includes("BLOCK")) {
      for (
        let j = i + 1;
        j < tokens.length && symbol(tokens[j]) !== "BLOCK_ANNOTATION_END";
        j++
      ) {
        if (symbol(tokens[j]) === "BLOCK_ANNOTATION_TEXT")
          noteText += tokens[j].text ?? "";
      }
    }
    const line = token.line;
    if (noteText.trimStart().startsWith("##")) {
      out.push({ text: noteText, line, placement: "model" });
      continue;
    }
    // The keyword the note annotates: the next statement keyword, else the section it is in.
    let k = i + 1;
    while (k < tokens.length && !isCode(tokens[k])) k++;
    const inInclude = blocks.at(-1)?.kind === "include";
    while (
      !inInclude &&
      k < tokens.length &&
      ACCESS.has(String(tokens[k].text ?? "").toLowerCase())
    )
      k++;
    const nextWord = String(tokens[k]?.text ?? "")
      .toLowerCase()
      .replace(/:$/, "");
    const after = tokens.slice(k + 1).find(isCode);
    const opens =
      String(tokens[k]?.text ?? "").endsWith(":") || after?.text === ":";
    const keyword = opens ? nextWord : section[section.length - 1];
    const block = blocks.at(-1);
    const where =
      block === undefined
        ? TOP[keyword ?? ""]
        : block.kind === "source"
          ? IN_SOURCE[keyword ?? ""]
          : block.kind === "decl"
            ? IN_QUERY[keyword ?? ""]
            : block.kind === "include"
              ? IN_INCLUDE[keyword ?? ""]
              : undefined;
    out.push({
      text: noteText,
      line,
      ...(where ? { placement: where } : {}),
      ...(where && block?.nested ? { nested: true as const } : {}),
      // A note inside a query's or view's braces is on an output, which
      // the server checks for `#(column)` only, never for placement or parse.
      ...(block?.kind === "query" ? { output: true as const } : {}),
    });
  }
  return out;
}

/** Why an `#(extract)` note's tag does not parse, or undefined. */
function extractUnparseable(text: string): string | undefined {
  if (motly.hasEnvReference(text)) return undefined;
  const [payload = ""] = reader.payloadsOnRoute([text.trimStart()], "extract");
  const { messages } = motly.parseBounded([`# ${payload}`]);
  return messages.length > 0
    ? `\`#(extract)\` does not parse (${messages[0]})`
    : undefined;
}

/** What this scan checks; any other check the load makes is not run here. */
const COVERED = [
  "the server's per-note scan (annotationNearMisses): placement, parse, near misses, bare route tags, #(index), #(column) and old key forms",
  "annotation-gate-near-miss",
  "extract-unparseable",
];

const rows: Row[] = [];
let files = 0;
let notebooks = 0;
let unreadable = 0;

/** The notes of one file: a `.malloy` whole, a `.malloynb` code cell by cell at its line in the file (markdown cells are prose, never read). */
function fileNotes(file: string, text: string) {
  if (!file.endsWith(".malloynb")) return placedNotes(`file://${file}`, text);
  const out: NonNullable<ReturnType<typeof placedNotes>> = [];
  for (const statement of notebook.parseMalloynb(text, file).statements) {
    if (statement.type !== "malloy") continue;
    const notes = placedNotes(
      `file://${file}#${statement.index}`,
      statement.text,
    );
    if (!notes) return undefined;
    for (const note of notes)
      out.push({ ...note, line: note.line + statement.range.start.line });
  }
  return out;
}

for (const file of malloyFiles(path.resolve(root))) {
  if (file.endsWith(".malloynb")) notebooks++;
  else files++;
  const text = fs.readFileSync(file, "utf8");
  const notes = fileNotes(file, text);
  if (!notes) {
    unreadable++;
    continue;
  }
  const pkg = packageOf(file);
  const rel = path.relative(root, file);
  for (const note of notes) {
    const shown = note.text.trim().split(/\r?\n/)[0].slice(0, 120);
    const route = reader.publisherRouteOf(note.text.trimStart());
    const add = (
      kind: string,
      findingRoute: string,
      message: string,
      severity: Row["severity"],
    ) =>
      rows.push({
        package: pkg,
        file: rel,
        line: note.line,
        kind,
        route: findingRoute,
        placement: note.placement,
        note: shown,
        message,
        severity,
      });
    // Every check the load runs on one authored note (annotation_near_miss.ts):
    // near misses, bare route tags, #(index) and #(column), placement, parse
    // and old key forms. Only a malformed finding fails the load. The others
    // are warnings that leave the package loading, so they are left out.
    for (const f of nearMiss.annotationNearMisses([note])) {
      if (f.outcome !== "malformed") continue;
      add(
        f.code,
        f.route,
        f.rewrite ? `${f.message}; ${f.rewrite}` : f.message,
        "fail",
      );
    }
    // A misspelled gate, which the load refuses (authorize.ts).
    const gate = authorize.gateNearMissOf(note.text.trimStart());
    if (gate) add("annotation-gate-near-miss", "authorize", gate, "fail");
    // An `#(extract)` whose tag does not parse.
    const extract =
      route === "extract" && !note.output
        ? extractUnparseable(note.text)
        : undefined;
    if (extract) add("extract-unparseable", "extract", extract, "fail");
    if (route !== undefined && RESERVED.includes(route)) {
      add(
        "reserved",
        route,
        "on a reserved route: still loads, read by nothing",
        "warn",
      );
    }
  }
}

const failing = rows.filter((r) => r.severity === "fail");
if (json) {
  console.log(
    JSON.stringify(
      {
        covers: COVERED,
        files,
        notebooks,
        unreadableFiles: unreadable,
        rows,
      },
      null,
      2,
    ),
  );
} else {
  console.log(`Covers: ${COVERED.join("; ")}.`);
  console.log(
    "Not covered (the server checks these too): other key and value errors on #@, #(materialize), #(rollup), #(extract) and the gates, and compile errors.\n",
  );
  for (const r of rows) {
    console.log(
      `${r.file}:${r.line}\t${r.kind}\t${r.placement ?? "-"}\t${r.note}`,
    );
  }
  const packages = new Set(failing.map((r) => r.package));
  console.log(
    `\n${files} .malloy files and ${notebooks} notebooks read (${unreadable} that do not parse skipped). ` +
      `${failing.length} notes in ${packages.size} packages would fail the load; ` +
      `${rows.length - failing.length} informational.`,
  );
}
process.exit(failing.length > 0 ? 1 : 0);
