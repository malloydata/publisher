// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The notes of a package's files, each placed where the server places it,
// and the server's own annotation rules, both loaded from a Publisher
// checkout. Every scanner reads notes here, so a note is one note to all of
// them and a route is what Malloy's `routeOf` says it is.
//
// Placement comes from Malloy's parse-step tokens: no connection, no schema,
// no compile. A note's `target` is the code token it is written before, so
// the notes on one declaration share it and are read as one route, the way
// Malloy merges them.

import * as fs from "fs";
import * as path from "path";

export type Placement =
  | "model"
  | "source"
  | "query"
  | "given"
  | "dimension"
  | "measure"
  | "view"
  | "join";

/** One note as the server's per-note checks take it (`ScannedNote`), with the scan's own fields. */
export interface PlacedNote {
  text: string;
  /** The 1-based line the note starts on. */
  line: number;
  at: {
    url: string;
    range: {
      start: { line: number; character: number };
      end: { line: number; character: number };
    };
  };
  placement?: Placement;
  /** On a field inside a join or an inline query source. */
  nested?: true;
  /** On a query's or view's output field. */
  output?: true;
  /** The declaration the note is on: notes that share it are read together. */
  target: string;
}

/**
 * Makes a scanner that throws exit 2, which the runner reads as one that
 * could not run: Bun's own exit on a crash is 1, a scanner's "found
 * something".
 */
export function failLoudly(): void {
  const fail = (err: unknown) => {
    console.error(err);
    process.exit(2);
  };
  process.on("uncaughtException", fail);
  process.on("unhandledRejection", fail);
}

/** The server modules the scanners read their rules from. */
export async function openCheckout(checkout: string) {
  // The server's check mode: its log goes to stderr, so a warning it logs
  // while reading a note never lands in a scanner's JSON on stdout.
  process.env.PUBLISHER_CHECK = "true";
  const server = path.resolve(checkout, "packages/server");
  const malloy = await import(
    path.join(server, "node_modules/@malloydata/malloy/dist/index.js")
  ).catch(
    () =>
      import(
        path.resolve(checkout, "node_modules/@malloydata/malloy/dist/index.js")
      ),
  );
  // A module's path in the checkout: the first that exists, so a checkout
  // from before the server's reorganisation (0.28.2) still scans.
  const load = (...modules: string[]) => {
    const found =
      modules.find((m) => fs.existsSync(path.join(server, "src", m))) ??
      modules[0];
    return import(path.join(server, "src", found));
  };
  const [reader, nearMiss, notebook, authorize, motly, freshness, declaration] =
    await Promise.all([
      load(
        "service/core/annotations/annotation_reader.ts",
        "service/annotation_reader.ts",
      ),
      load(
        "service/model/annotation_near_miss.ts",
        "service/annotation_near_miss.ts",
      ),
      load("service/deprecated/malloynb.ts"),
      load("service/governance/authorize.ts", "service/authorize.ts"),
      load("service/core/annotations/motly.ts", "service/motly.ts"),
      load("service/materialization/domain/freshness.ts"),
      load("service/materialization/plan/declaration.ts"),
    ]);

  /** Notes on one route read together, as Malloy merges a declaration's notes. */
  const annotationsOf = (notes: readonly PlacedNote[]) =>
    new malloy.Annotations({
      notes: notes.map((n) => ({ text: n.text, at: n.at })),
    });

  /** The notes of one file: a `.malloy` whole, a `.malloynb` code cell by cell at its line in the file. */
  const fileNotes = (file: string, text: string): PlacedNote[] | undefined => {
    if (!file.endsWith(".malloynb")) {
      return placedNotes(malloy.MalloyTranslator, `file://${file}`, text, 0);
    }
    const out: PlacedNote[] = [];
    for (const statement of notebook.parseMalloynb(text, file).statements) {
      if (statement.type !== "malloy") continue;
      const notes = placedNotes(
        malloy.MalloyTranslator,
        `file://${file}#${statement.index}`,
        statement.text,
        statement.range.start.line,
      );
      if (!notes) return undefined;
      out.push(...notes);
    }
    return out;
  };

  /** A route's tag over `notes`, merged as Malloy merges it, or undefined when it does not parse. */
  const routeTag = (notes: readonly PlacedNote[], route: string) => {
    try {
      return motly.parseRouteTag(annotationsOf(notes), route).tag;
    } catch {
      return undefined;
    }
  };

  /**
   * The last of `notes` whose own payload sets one of `paths`, the one whose
   * value the merge keeps, else the first: the line a finding names.
   */
  const noteSetting = (
    notes: readonly PlacedNote[],
    route: string,
    ...paths: (readonly string[])[]
  ): PlacedNote =>
    notes.findLast((note) => {
      const tag = routeTag([note], route);
      return paths.some((p) => tag?.has(...p));
    }) ?? notes[0];

  /**
   * The server's `#@ persist` key findings on one declaration's notes
   * (`persistKeysRetiredFindings`), each at the note that sets its key,
   * written at the top or inside `persist { … }`.
   */
  const persistKeyFindings = (declaration: readonly PlacedNote[]) => {
    const position = declaration[0]?.placement;
    if (position !== "source" && position !== "view" && position !== "query")
      return [];
    const sigil = declaration.filter((n) => reader.routeOfNote(n.text) === "@");
    if (sigil.length === 0) return [];
    return (
      reader.persistKeysRetiredFindings(annotationsOf(sigil), position) as {
        code: string;
        key?: string;
        message: string;
        rewrite?: string;
      }[]
    ).map((finding) => ({
      ...finding,
      note:
        finding.key === undefined
          ? sigil[0]
          : noteSetting(sigil, "@", [finding.key], ["persist", finding.key]),
    }));
  };

  return {
    reader,
    nearMiss,
    authorize,
    motly,
    freshness,
    declaration,
    annotationsOf,
    fileNotes,
    routeTag,
    noteSetting,
    persistKeyFindings,
  };
}

export type Checkout = Awaited<ReturnType<typeof openCheckout>>;

/** Every `.malloy` and `.malloynb` file under `dir`, dot-directories and `node_modules` skipped. */
export function* malloyFiles(dir: string): Generator<string> {
  const st = fs.statSync(dir);
  if (st.isFile()) {
    if (/\.malloy(nb)?$/.test(dir)) yield dir;
    return;
  }
  for (const entry of fs
    .readdirSync(dir, { withFileTypes: true })
    .sort((a, b) => a.name.localeCompare(b.name))) {
    if (entry.name === "node_modules" || entry.name.startsWith(".")) continue;
    if (entry.name === "publisher_data") continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) yield* malloyFiles(full);
    else if (/\.malloy(nb)?$/.test(entry.name)) yield full;
  }
}

/** Notes that share a declaration, in the order written. */
export function byTarget(notes: readonly PlacedNote[]): PlacedNote[][] {
  const groups = new Map<string, PlacedNote[]>();
  for (const note of notes) {
    groups.set(note.target, [...(groups.get(note.target) ?? []), note]);
  }
  return [...groups.values()];
}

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

/** Each note in `text` with where it sits, read from Malloy's parse-step tokens. */
function placedNotes(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  MalloyTranslator: any,
  url: string,
  text: string,
  lineOffset: number,
): PlacedNote[] | undefined {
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
  // The index of the first code token after each token (tokens.length when none).
  const nextCode: number[] = new Array(tokens.length);
  for (let i = tokens.length - 1, next = tokens.length; i >= 0; i--) {
    nextCode[i] = next;
    if (isCode(tokens[i])) next = i;
  }
  const codeAfter = (i: number): Token | undefined => tokens[nextCode[i]];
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
        return codeAfter(j)?.text === "->";
      }
    }
    return false;
  };
  // The last statement keyword (`dimension:`) at each depth.
  const section: (string | undefined)[] = [undefined];
  let lastCode = "";
  let inJoin = false;
  const out: PlacedNote[] = [];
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
        const next = codeAfter(i);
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
    const line = token.line + lineOffset;
    const at = {
      url,
      range: {
        start: { line: line - 1, character: 0 },
        end: { line: line - 1, character: 0 },
      },
    };
    if (noteText.trimStart().startsWith("##")) {
      out.push({
        text: noteText,
        line,
        at,
        placement: "model",
        target: `${url} ##`,
      });
      continue;
    }
    // The keyword the note annotates: the next statement keyword, else the section it is in.
    let k = nextCode[i];
    const first = k;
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
    const after = codeAfter(k);
    const opens =
      String(tokens[k]?.text ?? "").endsWith(":") || after?.text === ":";
    const keyword = opens ? nextWord : section[section.length - 1];
    // A note before a statement keyword is on the declaration after it, read
    // with that declaration's own notes. A statement of two or more
    // declarations fails the load on an owned route (statement-notes.ts),
    // so its first is the one whose merge decides anything.
    const declared = !opens
      ? first
      : String(tokens[k]?.text ?? "").endsWith(":")
        ? nextCode[k]
        : nextCode[nextCode[k]];
    const target = `${url} ${declared}`;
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
      at,
      target,
      ...(where ? { placement: where } : {}),
      ...(where && block?.nested ? { nested: true as const } : {}),
      // A note inside a query's or view's braces is on an output, which
      // the server checks for `#(column)` only, never for placement or parse.
      ...(block?.kind === "query" ? { output: true as const } : {}),
    });
  }
  return out;
}
