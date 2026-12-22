// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Fixture coverage per source, read before anything compiles (testing
 * design, 3.2: a fixture set covers a tested source whole, or the source's
 * tests are a setup error naming every missing fixture).
 *
 * INTERIM. Fixtures are a connection swap today (fixtures.ts): the set's
 * files stand in for whole connections, and a model file compiles or fails
 * as a whole. The decided design binds a fixture to one `conn.table()`
 * handle, resolved before compile through the contract-backed connection,
 * which can leave one source unbound and compile the rest. Until that
 * connection re-paths a handle, this module reads the handles from the
 * text: each top-level statement's `conn.table('…')` calls, and the names
 * it reads of other statements, so a source inherits what its base and its
 * joins read. A statement that reads a handle the set has no fixture for is
 * blanked from the fixture load (its lines kept, emptied), with every
 * statement that reads it, so the sources the set does cover still compile
 * and run.
 *
 * Its limits, each the price of reading text rather than the compiled model:
 *  - A `conn.sql("…")` read on a swapped connection is not counted. Its SQL
 *    names tables the reader cannot see, so its source counts as covered;
 *    when the set lacks a table it reads, the file fails to compile on
 *    fixtures and its tests are `test-not-run` (with the missing table
 *    named), as before this module. Counting every such read as uncovered
 *    would blank a `.sql()` source that runs on fixtures today.
 *  - Any mention of an uncovered name counts as a read: a field, a view or
 *    a join alias that shares a source's name blanks its statement too, so
 *    `test-fixture-set-incomplete` can name a source that reads nothing missing.
 *  - A `#(test)` note counts as a fixture test unless its own line writes
 *    `on="data"`; a note spread over lines is read by its first.
 *  - A statement starts only at column 0 (`source:`, `query:`, `run:`, …,
 *    or a note line before one). An indented top-level statement is read as
 *    part of the one above it.
 *  - A table that only a test's `fixture_rows=` supplies, with no file in
 *    the set, is not seen when tests are found: its source counts as
 *    uncovered there, and its tests are reported missing fixtures.
 * Reading handles from the compiled model (its tables per source) would
 * end each of these; the fixture binding through the contract-backed connection
 * replaces this module.
 */

/** A top-level statement of a model file, as the coverage read sees it. */
interface Statement {
   file: string;
   /** First and past-last line, its notes included. */
   start: number;
   end: number;
   /** What it declares: a source's or named query's name. */
   names: string[];
   /** The `<connection>.<handle>` tables it reads directly. */
   handles: string[];
   /** The identifiers its text mentions, to follow what it reads. */
   words: Set<string>;
   /** It carries a `#(test)` note, on itself or a field. */
   tested: boolean;
}

/** The statements of a package's model files, read once per run. */
export interface PackageStatements {
   files: Map<string, string[]>;
   statements: Statement[];
}

/** A line that opens a top-level statement, or a model-level note. */
const HEAD = /^(source|query|run|given|import|connection)\b|^##/;

/** A line that opens a statement's notes: `#(…)`, `# …`, a block note. */
const NOTE = /^#(?!#)|^#\|/;

/** A line with its comment cut (`//`, `--`), strings kept whole. */
function withoutComment(line: string): string {
   let quote: string | undefined;
   for (let i = 0; i < line.length; i++) {
      const c = line[i];
      if (quote) {
         if (c === "\\" && quote !== "`") i++;
         else if (c === quote) quote = undefined;
      } else if (c === "'" || c === '"' || c === "`") {
         quote = c;
      } else if (
         (c === "/" && line[i + 1] === "/") ||
         (c === "-" && line[i + 1] === "-")
      ) {
         return line.slice(0, i);
      }
   }
   return line;
}

/** A source or query name as declared: bare, or backquoted. */
const DECLARED =
   /^(?:source|query)\s*:\s*(?:`((?:[^`\\]|\\.)+)`|([A-Za-z_]\w*))/;

/**
 * The lines of `body` that are code: not a note, nor any line of a block
 * note (`#|(test) …` up to `|#`), whose prose may name a table.
 */
function codeLines(body: readonly string[]): string[] {
   const out: string[] = [];
   let inBlock = false;
   for (const l of body) {
      const t = l.trimStart();
      if (inBlock) {
         if (l.includes("|#")) inBlock = false;
         continue;
      }
      if (t.startsWith("#")) {
         if (t.startsWith("#|") && !t.slice(2).includes("|#")) inBlock = true;
         continue;
      }
      out.push(l);
   }
   return out;
}

/** Text with comments and string bodies emptied, so a word is code. */
function code(line: string): string {
   return line
      .replace(/'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|`[^`]*`/g, "''")
      .replace(/(\/\/|--).*$/, "");
}

/**
 * Read a package's model files into statements. `files` maps a
 * package-relative path to its text; `connections` are the swapped ones.
 */
export function readStatements(
   files: Map<string, string>,
   connections: readonly string[],
): PackageStatements {
   const swapped = new Set(connections);
   const out: PackageStatements = { files: new Map(), statements: [] };
   for (const [file, text] of files) {
      const lines = text.split("\n");
      out.files.set(file, lines);
      const heads: { line: number; head: string }[] = [];
      let notesFrom: number | undefined;
      let inBlock = false;
      for (let i = 0; i < lines.length; i++) {
         const l = lines[i];
         if (inBlock) {
            if (l.includes("|#")) inBlock = false;
            continue;
         }
         if (NOTE.test(l)) {
            notesFrom ??= i;
            if (l.startsWith("#|") && !l.includes("|#")) inBlock = true;
            continue;
         }
         if (HEAD.test(l)) {
            heads.push({ line: notesFrom ?? i, head: l });
         }
         if (l.trim() !== "") notesFrom = undefined;
      }
      for (let h = 0; h < heads.length; h++) {
         const start = heads[h].line;
         const end = h + 1 < heads.length ? heads[h + 1].line : lines.length;
         const body = lines.slice(start, end);
         // Code only: a note or a comment that mentions a table reads none.
         const lines_ = codeLines(body);
         const raw = lines_.map(withoutComment).join("\n");
         const handles: string[] = [];
         for (const m of raw.matchAll(
            /\b([A-Za-z_]\w*)\s*\.\s*table\s*\(\s*(['"])((?:(?!\2).)*)\2\s*\)/g,
         )) {
            if (swapped.has(m[1])) handles.push(`${m[1]}.${m[3]}`);
         }
         const head = heads[h].head;
         const match = DECLARED.exec(head);
         const declared = match?.[1] ?? match?.[2];
         const words = new Set<string>();
         // A note's text is prose, not a reference (`#(doc) refunds …`).
         for (const l of lines_) {
            for (const w of code(l).match(/[A-Za-z_]\w*/g) ?? []) words.add(w);
            // A backquoted name is a reference too (`my orders`).
            for (const q of withoutComment(l).matchAll(/`([^`]+)`/g)) {
               words.add(q[1]);
            }
         }
         if (declared) words.delete(declared);
         out.statements.push({
            file,
            start,
            end,
            names: declared ? [declared] : [],
            handles,
            words,
            // A test written on="data" never runs on fixtures, so a set
            // that lacks its table owes it nothing.
            tested: body.some(
               (l) =>
                  /^\s*#\|?\(test\)/.test(l) && !/\bon\s*=\s*"data"/.test(l),
            ),
         });
      }
   }
   return out;
}

/** What a set leaves uncovered, and the files as the fixture load reads them. */
export interface Coverage {
   /**
    * Each uncovered source or named query, with the handles it lacks. Two
    * files may each declare a name: read it for one file with
    * {@link uncoveredIn}.
    */
   uncovered: Map<string, string[]>;
   /** The same, by name and then by the file that declares it. */
   uncoveredByFile: Map<string, Map<string, string[]>>;
   /** The files that declare each name, covered or not. */
   declaredIn: Map<string, Set<string>>;
   /** Those of them that carry a `#(test)` note. */
   tested: Map<string, string[]>;
   /** The files with a statement blanked, by package-relative path. */
   reduced: Map<string, string>;
}

/**
 * What `covered` leaves out: every statement that reads a handle it does
 * not hold, directly or through a statement it names, and each file's text
 * with those statements emptied.
 */
export function coverageOf(
   pkg: PackageStatements,
   covered: (handle: string) => boolean,
): Coverage {
   const lacking = new Map<Statement, Set<string>>();
   const queue: Statement[] = [];
   for (const s of pkg.statements) {
      const missing = s.handles.filter((h) => !covered(h));
      if (missing.length > 0) {
         lacking.set(s, new Set(missing));
         queue.push(s);
      }
   }
   // Follow the names: a statement reading an uncovered one is uncovered.
   // Each statement is revisited only when what it lacks grows, so the walk
   // is linear in the mentions, not one pass per link of a chain.
   const readers = new Map<string, Statement[]>();
   for (const s of pkg.statements) {
      for (const w of s.words) {
         const list = readers.get(w);
         if (list) list.push(s);
         else readers.set(w, [s]);
      }
   }
   while (queue.length > 0) {
      const s = queue.shift()!;
      const m = lacking.get(s)!;
      for (const n of s.names) {
         for (const reader of readers.get(n) ?? []) {
            const own = lacking.get(reader) ?? new Set<string>();
            const before = own.size;
            for (const h of m) own.add(h);
            if (!lacking.has(reader) || own.size > before) {
               lacking.set(reader, own);
               queue.push(reader);
            }
         }
      }
   }
   const uncovered = new Map<string, string[]>();
   const uncoveredByFile = new Map<string, Map<string, string[]>>();
   const declaredIn = new Map<string, Set<string>>();
   for (const s of pkg.statements) {
      for (const n of s.names) {
         declaredIn.set(n, (declaredIn.get(n) ?? new Set()).add(s.file));
      }
   }
   const tested = new Map<string, string[]>();
   const reduced = new Map<string, string>();
   const edits = new Map<string, string[]>();
   for (const [s, missing] of lacking) {
      for (const n of s.names) {
         uncovered.set(n, [...missing].sort());
         const byFile = uncoveredByFile.get(n) ?? new Map<string, string[]>();
         byFile.set(s.file, [...missing].sort());
         uncoveredByFile.set(n, byFile);
         if (s.tested) tested.set(n, [...missing].sort());
      }
      const lines = edits.get(s.file) ?? [...(pkg.files.get(s.file) ?? [])];
      for (let i = s.start; i < s.end; i++) lines[i] = "";
      edits.set(s.file, lines);
   }
   for (const [file, lines] of edits) reduced.set(file, lines.join("\n"));
   return { uncovered, uncoveredByFile, declaredIn, tested, reduced };
}

/**
 * The handles `name` lacks as a test in `file` reads it: the file's own
 * declaration when it has one, so a namesake in another model never
 * decides it; otherwise any declaration of it (one the file imports, which
 * this text read cannot tell apart). Undefined when it is covered.
 */
export function uncoveredIn(
   coverage: Pick<Coverage, "uncoveredByFile" | "declaredIn">,
   file: string,
   name: string,
): string[] | undefined {
   const byFile = coverage.uncoveredByFile.get(name);
   if (!byFile) return undefined;
   if (coverage.declaredIn.get(name)?.has(file)) return byFile.get(file);
   return byFile.values().next().value;
}
