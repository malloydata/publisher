// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Statement route notes (#2321).
//
// Lists every note on a route Publisher reads that is written directly before a statement that
// declares fields, joins or outputs (`dimension:`, `measure:`, `join_one:`, `view:`, `rename:`,
// `group_by:`, `select:`, `aggregate:`, `calculate:`, `nest:`), or before an include's access list
// (`public: a, b`). Malloy applies such a note to every field the statement declares or names.
// A note before one that covers TWO OR MORE fails the load as `<route>-multi-declaration`;
// one before a statement that covers exactly one still loads, and is listed for information only.
//
// It reads text only: no connection, no schema, no compile. The statement and how many fields it
// declares come from Malloy's own parse tree; which routes are checked comes from the Publisher
// checkout, so the scan and the server agree.
//
// Usage, from a Publisher checkout (0.19.1 or later) with `bun install` run:
//   bun statement-notes.ts <publisher-checkout> <packages-dir> [--json] [--all]
// Every .malloy file under <packages-dir> is read, and a .malloynb notebook's code cells, each at
// its line in the file. A package is the directory holding the nearest publisher.json.
// Without --all only the rows that fail are printed; the summary always counts both.
// Exit code: 0 when nothing would fail, 1 when something would, 2 on a usage
// error or a crash.

import * as fs from "fs";
import * as path from "path";
import { failLoudly } from "./notes";

failLoudly();

const [checkout, root, ...flags] = process.argv.slice(2);
if (!checkout || !root) {
  console.error(
    "usage: bun statement-notes.ts <publisher-checkout> <packages-dir> [--json] [--all]",
  );
  process.exit(2);
}
const json = flags.includes("--json");
const all = flags.includes("--all");
const server = path.resolve(checkout, "packages/server");
const { MalloyTranslator } = await import(
  path.join(server, "node_modules/@malloydata/malloy/dist/index.js")
).catch(
  () =>
    import(
      path.resolve(checkout, "node_modules/@malloydata/malloy/dist/index.js")
    ),
);
// A module's path after the server's reorganisation (0.28.2), else before.
const serverModule = (...paths: string[]) => {
  const all = paths.map((p) => path.join(server, "src", p));
  return import(all.find((p) => fs.existsSync(p)) ?? all[0]);
};
const reader = await serverModule(
  "service/core/annotations/annotation_reader.ts",
  "service/annotation_reader.ts",
);
const placement = await serverModule(
  "service/core/annotations/annotation_placement.ts",
  "service/annotation_placement.ts",
);
const notebook = await import(
  path.join(server, "src/service/deprecated/malloynb.ts")
);

if (typeof placement.checksStatementNotes !== "function") {
  console.error(`${checkout} predates the statement route-note rule (0.19.1)`);
  process.exit(2);
}

/** The statements that declare fields, and where the server places what they declare. */
const STATEMENTS: Record<string, string | undefined> = {
  dimension: "dimension",
  declare: "dimension",
  rename: "dimension",
  measure: "measure",
  join_one: "join",
  join_many: "join",
  join_cross: "join",
  view: "view",
  // An include's access list.
  public: "dimension",
  private: "dimension",
  internal: "dimension",
  // A query's outputs: no placement, every route is checked.
  group_by: undefined,
  select: undefined,
  project: undefined,
  aggregate: undefined,
  calculate: undefined,
  nest: undefined,
};

const INCLUDE_LISTS = new Set(["public", "private", "internal"]);

interface Row {
  package: string;
  file: string;
  line: number;
  route: string;
  code: string;
  keyword: string;
  fields: number;
  names: string[];
  fails: boolean;
  note: string;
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

/** The fields of Malloy's parse-tree nodes the scan reads. */
interface ParseNode {
  children?: ParseNode[];
  ruleIndex?: number;
  symbol?: { text?: string };
  start?: { line?: number };
}

const isRule = (node: ParseNode | undefined) =>
  Array.isArray(node?.children) || node?.ruleIndex !== undefined;
const nameOf = (node: ParseNode | undefined) =>
  String(node?.constructor?.name ?? "");
const textOf = (node: ParseNode | undefined): string =>
  node?.symbol?.text ??
  (Array.isArray(node?.children) ? node.children.map(textOf).join("") : "");

/** The name a list item declares: `x` of `x is a`, `j` of `j is t on …`, `a` of `group_by: a`. */
function itemName(item: ParseNode): string {
  const stack = [item];
  while (stack.length > 0) {
    const node = stack.shift()!;
    if (nameOf(node) === "TagsContext") continue;
    if (
      /^(FieldNameDef|JoinNameDef|ExploreQueryNameDef|QueryName|FieldPath|Id)Context$/.test(
        nameOf(node),
      )
    ) {
      return textOf(node);
    }
    if (!isRule(node) && /^\*/.test(String(node.symbol?.text ?? "")))
      return textOf(node);
    stack.push(...(node.children ?? []));
  }
  return "?";
}

/**
 * Each statement-level note in `text`: a note written before a statement keyword, with the
 * keyword and the fields the statement declares, read from Malloy's parse tree.
 */
function statementNotes(url: string, text: string) {
  const translator = new MalloyTranslator(url, null, {
    urls: { [url]: text },
  });
  const parse = translator.parseStep.step(translator).parse;
  if (!parse?.root) return undefined;
  const out: {
    text: string;
    line: number;
    keyword: string;
    names: string[];
  }[] = [];
  const visit = (ctx: ParseNode) => {
    const children: ParseNode[] = ctx.children ?? [];
    const tags = children.find((c) => nameOf(c) === "TagsContext");
    if (tags && (tags.children ?? []).length > 0) {
      const opener = children.find(
        (c) =>
          (!isRule(c) && /:$/.test(String(c.symbol?.text ?? ""))) ||
          nameOf(c) === "AccessLabelPropContext",
      );
      const keyword = opener
        ? textOf(opener).trim().replace(/:$/, "")
        : undefined;
      const list = children.find(
        (c) =>
          isRule(c) && /(ListContext|FieldCollectionContext)$/.test(nameOf(c)),
      );
      if (keyword !== undefined && keyword in STATEMENTS && list) {
        const items = (list.children ?? []).filter(isRule);
        for (const note of tags.children ?? []) {
          if (!isRule(note)) continue;
          out.push({
            text: textOf(note),
            line: note.start?.line ?? ctx.start?.line ?? 0,
            keyword,
            names: items.map(itemName),
          });
        }
      }
    }
    for (const child of children) if (isRule(child)) visit(child);
  };
  visit(parse.root);
  return out;
}

/** A file's statement notes: a `.malloy` whole, a `.malloynb` code cell by cell at its line. */
function fileNotes(file: string, text: string) {
  if (!file.endsWith(".malloynb"))
    return statementNotes(`file://${file}`, text);
  const out: NonNullable<ReturnType<typeof statementNotes>> = [];
  for (const statement of notebook.parseMalloynb(text, file).statements) {
    if (statement.type !== "malloy") continue;
    const notes = statementNotes(
      `file://${file}#${statement.index}`,
      statement.text,
    );
    if (!notes) return undefined;
    for (const note of notes)
      out.push({ ...note, line: note.line + statement.range.start.line });
  }
  return out;
}

const rows: Row[] = [];
let files = 0;
let notebooks = 0;
let unreadable = 0;

for (const file of malloyFiles(path.resolve(root))) {
  if (file.endsWith(".malloynb")) notebooks++;
  else files++;
  const notes = fileNotes(file, fs.readFileSync(file, "utf8"));
  if (!notes) {
    unreadable++;
    continue;
  }
  for (const note of notes) {
    const route = reader.publisherRouteOf(note.text.trimStart());
    if (route === undefined || !placement.checksStatementNotes(route)) continue;
    // A route that does not attach where the statement places it already fails as misplaced.
    const where = STATEMENTS[note.keyword];
    const attaches =
      where === undefined ||
      reader.attachesToOf(route, note.text).placements.includes(where);
    if (!attaches) continue;
    rows.push({
      package: packageOf(file),
      file: path.relative(root, file),
      line: note.line,
      route,
      code: placement.multiDeclarationCode(route),
      keyword: `${note.keyword}:`,
      fields: note.names.length,
      names: note.names,
      // An include's `*` names every field. Malloy drops a note before `select: *`.
      fails:
        note.names.length >= 2 ||
        (INCLUDE_LISTS.has(note.keyword) && note.names.includes("*")),
      note: note.text.trim().split(/\r?\n/)[0].slice(0, 120),
    });
  }
}

const failing = rows.filter((r) => r.fails);
/** Counts by route: fails (two or more fields) and loads (one). */
const byRoute = new Map<string, { fails: number; loads: number }>();
for (const r of rows) {
  const counts = byRoute.get(r.route) ?? { fails: 0, loads: 0 };
  if (r.fails) counts.fails++;
  else counts.loads++;
  byRoute.set(r.route, counts);
}
const perRoute = Object.fromEntries([...byRoute].sort());
if (json) {
  console.log(
    JSON.stringify(
      { files, notebooks, unreadableFiles: unreadable, perRoute, rows },
      null,
      2,
    ),
  );
} else {
  for (const r of all ? rows : failing) {
    console.log(
      `${r.file}:${r.line}\t${r.fails ? r.code : "loads"}\t${r.keyword} ${r.fields} (${r.names.join(", ")})\t${r.note}`,
    );
  }
  console.log(`\nBy route (fails = two or more fields, loads = one):`);
  for (const [route, { fails, loads }] of Object.entries(perRoute)) {
    console.log(
      `  ${route === "@" ? "#@" : `#(${route})`}\tfails ${fails}\tloads ${loads}`,
    );
  }
  const packages = new Set(failing.map((r) => r.package));
  console.log(
    `\n${files} .malloy files and ${notebooks} notebooks read (${unreadable} that do not parse skipped). ` +
      `${failing.length} notes in ${packages.size} packages would fail the load; ` +
      `${rows.length - failing.length} before a one-field statement still load.`,
  );
}
process.exit(failing.length > 0 ? 1 : 0);
