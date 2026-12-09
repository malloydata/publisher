// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Source-level refusal (docs/schema-drift.md, section 5), run by the load
 * worker on a published version's model file that does not compile: map
 * each compile error to the top-level statement that holds it, remove that
 * statement from the file's text (refusal_text.ts), recompile, and repeat
 * until the file compiles or the bound is reached. What is removed is
 * reported as a {@link WireRefusedPart} per statement; a file it cannot
 * reduce that way (an error outside every removable statement, a bound
 * reached) is refused whole. An importing file compiles against the edited
 * text, which the load's files serve in place of the file's own.
 */
import { MalloyError, type LogMessage } from "@malloydata/malloy";
import { ModelCompilationError } from "../errors";
import { performance } from "perf_hooks";
import {
   offsetAt,
   positionAt,
   reachedVia,
   REMOVABLE_KEYWORDS,
   removeListItem,
   removeStatement,
   statementAt,
   statementNames,
   topLevelStatements,
   type TopLevelStatement,
} from "../service/refusal_text";
import type { ColumnChange } from "../service/column_record";
import { urlKey, type JobFiles } from "./job_files";
import type { WireRefusedPart } from "./protocol";

/** How far refusal goes for one file before refusing it whole. */
export interface RefusalBound {
   maxRounds: number;
   budgetMs: number;
}

/** The design's bound (open question 5): 16 rounds, 30 seconds per file. */
export const REFUSAL_BOUND: RefusalBound = { maxRounds: 16, budgetMs: 30_000 };

/** A compile's error problems, or undefined when it failed some other way. */
function errorProblems(error: unknown): LogMessage[] | undefined {
   if (!(error instanceof MalloyError)) return undefined;
   const errors = error.problems.filter((p) => p.severity === "error");
   return errors.length > 0 ? errors : undefined;
}

/**
 * The source whose own gate (`#(access_filter)`, `#(authorize)`) no longer
 * compiles against it, when that is why the compile failed: what the gate
 * reads changed under a version that published with it. The load's gate
 * check names the source (authorize.ts).
 */
function gateFailure(
   error: unknown,
): { sourceName: string; typeChanged: boolean; message: string } | undefined {
   if (
      !(error instanceof ModelCompilationError) ||
      error.gateSource === undefined
   ) {
      return undefined;
   }
   return {
      sourceName: error.gateSource,
      typeChanged: /\btype\b/.test(error.message),
      message: error.message,
   };
}

function sameUrl(a: string | undefined, b: string): boolean {
   return a !== undefined && (a === b || urlKey(a) === urlKey(b));
}

/** What a database says when the connection's role may not read a table. */
const UNREADABLE_PHRASES = [
   "permission denied",
   "access denied",
   "not authorized",
   "insufficient privilege",
   "42501",
   "does not have privilege",
];

/** What a compiler error says of a table read, as a `load-*` code. */
function tableCode(problem: LogMessage): string {
   if (problem.message === "import reference failure") {
      return "load-connection-unavailable";
   }
   const text = problem.message;
   const lower = text.toLowerCase();
   if (UNREADABLE_PHRASES.some((phrase) => lower.includes(phrase))) {
      return "load-table-unreadable";
   }
   if (
      /password authentication|authentication failed|could not connect|connection refused|ECONNREFUSED|database ".*" does not exist|unknown database|could not open|extract-destination-unconfigured/i.test(
         text,
      )
   ) {
      return "load-connection-unavailable";
   }
   return "load-table-missing";
}

/** The `conn.table('…')` a problem's range covers: the connection and the table. */
function tableAt(
   text: string,
   problem: LogMessage,
): { connection?: string; table?: string } {
   const at = problem.at;
   if (!at) return {};
   const from = offsetAt(text, at.range.start);
   const to = offsetAt(text, at.range.end);
   if (from < 0 || to < from) return {};
   const match = text
      .slice(from, to)
      .match(/^`?([A-Za-z_][\w]*)`?\s*\.\s*table\s*\(\s*(['"])(.*?)\2/s);
   return match ? { connection: match[1], table: match[3] } : {};
}

/** The name a problem's range starts with (`amount` of `amount.sum()`). */
function nameAt(text: string, problem: LogMessage): string | undefined {
   const at = problem.at;
   if (!at) return undefined;
   const from = offsetAt(text, at.range.start);
   const to = offsetAt(text, at.range.end);
   const covered = from >= 0 && to > from ? text.slice(from, to) : "";
   const name = covered.match(/^`?([\p{L}_][\p{L}\p{N}_]*)`?/u)?.[1];
   return name;
}

/** The part a whole-file refusal reports, from the problem that decided it. */
function wholeFile(
   code: string,
   problem: LogMessage | undefined,
   message: string | undefined,
): WireRefusedPart {
   return {
      scope: "model",
      code,
      names: [],
      ...(problem?.code ? { compilerCode: problem.code } : {}),
      ...(problem?.at
         ? {
              at: {
                 line: problem.at.range.start.line,
                 character: problem.at.range.start.character,
              },
           }
         : {}),
      compilerMessage: problem?.message ?? message ?? "did not compile",
   };
}

/**
 * Refuse what does not compile in the file at `url`, which failed with
 * `first`: compile it again with each failing statement removed, through
 * `compile`, which reads the load's files (and so the edits). Returns what
 * the last compile returned with the refused statements, or the whole-file
 * refusal; on a whole-file refusal the file's edit is withdrawn, so an
 * importer reads the file as written and is refused with it.
 */
export async function compileWithRefusal<T>(args: {
   url: URL;
   first: unknown;
   files: JobFiles;
   compile: () => Promise<T>;
   bound: RefusalBound;
   /** Package files refused whole earlier in the load, by {@link urlKey}. */
   refusedFiles: ReadonlySet<string>;
}): Promise<{ compiled: T; parts: WireRefusedPart[] } | WireRefusedPart> {
   const { url, files, bound } = args;
   const key = url.toString();
   const editKey = urlKey(key);
   const original = files.compiledTexts.get(key) ?? files.texts.get(key);
   const firstProblems = errorProblems(args.first) ?? gateProblems(args.first);
   const firstMessage =
      args.first instanceof Error ? args.first.message : undefined;
   const giveUp = (
      code: string,
      problem: LogMessage | undefined,
   ): WireRefusedPart => {
      files.edits.delete(editKey);
      // An importer must not reuse a translation of this file stored before
      // it was refused (a compile that succeeded over changed columns).
      for (const cached of [...files.models.keys()]) {
         if (sameUrl(cached, key)) files.models.delete(cached);
      }
      if (original !== undefined && files.texts.get(key) === original) {
         files.compiledTexts.delete(key);
      } else if (original !== undefined) {
         files.compiledTexts.set(key, original);
      }
      return wholeFile(code, problem, firstMessage);
   };
   if (original === undefined || !firstProblems) {
      return giveUp("load-compile-failed", firstProblems?.[0]);
   }
   const statements = topLevelStatements(original);
   if (!statements) return giveUp("load-compile-failed", firstProblems[0]);
   // A gate failure names its source: point it at that source's statement.
   const placed = (list: LogMessage[]): LogMessage[] =>
      list.map((problem) => {
         const sourceName = (problem as SourceProblem).refuseSource;
         if (sourceName === undefined) return problem;
         const statement = statements.find((st) =>
            st.names.includes(sourceName),
         );
         if (!statement) return { ...problem, at: undefined };
         const at = positionAt(original, statement.head);
         return {
            ...problem,
            at: { url: key, range: { start: at, end: at } },
         };
      });

   const started = performance.now();
   const parts: WireRefusedPart[] = [];
   const removed = new Set<TopLevelStatement>();
   const removedNames = new Set<string>();
   /** Names a selective import no longer finds: refused in the file it imports. */
   const droppedImports = new Set<string>();
   let text = original;
   let problems: LogMessage[] = placed(firstProblems);

   for (let round = 1; ; round++) {
      const foreign = problems.find((p) => !sameUrl(p.at?.url, key));
      if (foreign) {
         // An import that does not compile: the file is refused with it.
         const importsRefused =
            foreign.at !== undefined &&
            args.refusedFiles.has(urlKey(foreign.at.url));
         return giveUp(
            importsRefused || foreign.at !== undefined
               ? "load-import-refused"
               : "load-compile-failed",
            foreign,
         );
      }
      let progressed = false;
      const toRemove = new Map<TopLevelStatement, LogMessage>();
      for (const problem of problems) {
         const offset = offsetAt(original, problem.at!.range.start);
         const statement =
            offset < 0 ? undefined : statementAt(statements, offset);
         if (!statement) return giveUp("load-compile-failed", problem);
         if (removed.has(statement)) continue;
         if (REMOVABLE_KEYWORDS.has(statement.keyword)) {
            if (!toRemove.has(statement)) toRemove.set(statement, problem);
            continue;
         }
         const item = statement.items?.find(
            (i) => offset >= i.start && offset < i.end,
         );
         if (
            item &&
            statement.keyword === "import" &&
            problem.code === "selective-import-not-found"
         ) {
            droppedImports.add(item.name);
            const edited = removeListItem(text, statement, item);
            text = edited ?? removeStatement(text, statement);
            if (edited === undefined) removed.add(statement);
            progressed = true;
            continue;
         }
         if (
            item &&
            statement.keyword === "export" &&
            problem.code === "export-name-not-defined"
         ) {
            // Narrowing an export list can only hide; one left empty would
            // not parse, and removing it would export everything.
            const edited = removeListItem(text, statement, item);
            if (edited === undefined) {
               return giveUp("load-compile-failed", problem);
            }
            text = edited;
            progressed = true;
            const own = parts.find((p) => p.names.includes(item.name));
            if (own) {
               own.exported = true;
            } else {
               const at = positionAt(original, item.start);
               parts.push({
                  scope: "source",
                  code: "load-import-refused",
                  names: [item.name],
                  keyword: "export",
                  line: at.line,
                  character: at.character,
                  ...endOf(original, item.end),
                  dependsOn: item.name,
                  exported: true,
                  ...(problem.code ? { compilerCode: problem.code } : {}),
                  at: {
                     line: problem.at!.range.start.line,
                     character: problem.at!.range.start.character,
                  },
                  compilerMessage: problem.message,
               });
            }
            continue;
         }
         return giveUp("load-compile-failed", problem);
      }
      for (const [statement, problem] of toRemove) {
         const part = classify(original, statement, problem, {
            removedNames,
            importedRefused: new Set([
               ...droppedImports,
               ...files.refusedNames,
            ]),
         });
         parts.push(part);
         removed.add(statement);
         for (const name of statement.names) removedNames.add(name);
         text = removeStatement(text, statement);
         progressed = true;
      }
      if (!progressed) return giveUp("load-compile-failed", problems[0]);
      if (
         round >= bound.maxRounds ||
         performance.now() - started > bound.budgetMs
      ) {
         return giveUp("load-refusal-unbounded", firstProblems[0]);
      }
      files.edits.set(editKey, text);
      files.compiledTexts.set(key, text);
      try {
         const compiled = await args.compile();
         for (const name of removedNames) files.refusedNames.add(name);
         // A file with no export list exports every name it declares, so
         // each refused name was one a caller could reach.
         if (!statements.some((st) => st.keyword === "export")) {
            for (const part of parts) {
               if (part.scope === "source") part.exported = true;
            }
         }
         return { compiled, parts };
      } catch (error) {
         const next = errorProblems(error) ?? gateProblems(error);
         if (!next) return giveUp("load-compile-failed", undefined);
         problems = placed(next);
      }
      if (performance.now() - started > bound.budgetMs) {
         return giveUp("load-refusal-unbounded", firstProblems[0]);
      }
   }
}

/** The end of a declaring statement, as a part reports it. */
function endOf(
   text: string,
   end: number,
): { endLine: number; endCharacter: number } {
   const at = positionAt(text, end);
   return { endLine: at.line, endCharacter: at.character };
}

/**
 * The part for a statement refusal removes: a dependent of a definition
 * removed before it (`load-dependency-refused`, with how it reached it), a
 * reader of a name refused in a file it imports (`load-import-refused`), or
 * refused with its own error.
 */
function classify(
   text: string,
   statement: TopLevelStatement,
   problem: LogMessage,
   refused: { removedNames: Set<string>; importedRefused: Set<string> },
): WireRefusedPart {
   const head = positionAt(text, statement.head);
   const base: WireRefusedPart = {
      scope: "source",
      code: "load-compile-failed",
      names: statement.names,
      keyword: statement.keyword,
      // With its own notes, so a query on it can tell whether a gate locks
      // it (`Model.refusedPartError`); annotations are trivia to the readers
      // of its bases.
      declaration: text.slice(statement.from, statement.end),
      line: head.line,
      character: head.character,
      ...endOf(text, statement.end),
      ...(problem.code ? { compilerCode: problem.code } : {}),
      at: {
         line: problem.at!.range.start.line,
         character: problem.at!.range.start.character,
      },
      compilerMessage: problem.message,
   };
   const dependsOn = [...refused.removedNames].find((name) =>
      statementNames(text, statement, name),
   );
   if (dependsOn !== undefined) {
      return {
         ...base,
         code: "load-dependency-refused",
         dependsOn,
         via: reachedVia(text, statement, dependsOn),
      };
   }
   const imported = [...refused.importedRefused].find((name) =>
      statementNames(text, statement, name),
   );
   if (imported !== undefined) {
      return { ...base, code: "load-import-refused", dependsOn: imported };
   }
   const refuseAs = (problem as SourceProblem).refuseAs;
   if (refuseAs !== undefined) return { ...base, ...refuseAs };

   if (problem.code === "failed-to-fetch-table-schema") {
      return { ...base, code: tableCode(problem), ...tableAt(text, problem) };
   }
   if (
      problem.code === "field-not-found" ||
      problem.code === "aggregate-source-not-found"
   ) {
      const column = nameAt(text, problem);
      return column !== undefined ? { ...base, tableColumn: column } : base;
   }
   return base;
}

/**
 * A refusal of a whole source as a compile problem, placed at the source's
 * statement by the loop: a gate that no longer compiles, or a column whose
 * type or collation changed. `refuseAs` is the part it is refused as.
 */
type SourceProblem = LogMessage & {
   refuseSource?: string;
   refuseAs?: Pick<
      WireRefusedPart,
      "code" | "via" | "connection" | "table" | "tableColumn"
   >;
};

function gateProblems(error: unknown): LogMessage[] | undefined {
   const gate = gateFailure(error);
   if (!gate) return undefined;
   const problem = {
      message: gate.message,
      code: "gate-check-failed",
      severity: "error",
      refuseSource: gate.sourceName,
      refuseAs: gate.typeChanged
         ? { code: "load-gate-compare-changed" }
         : { code: "load-dependency-refused", via: "gate" },
   } as SourceProblem;
   return [problem];
}

/** A compile failure that refuses each source a column change reaches. */
export function columnChangeError(
   changes: readonly ColumnChange[],
): MalloyError {
   const problems = changes.map(
      (change) =>
         ({
            message: `${change.sourceName} reads ${change.column}, which changed since the version was published`,
            code: "load-column-changed",
            severity: "error",
            refuseSource: change.sourceName,
            refuseAs: {
               code: change.code,
               connection: change.connection,
               table: change.table,
               tableColumn: change.column,
            },
         }) as SourceProblem,
   );
   return new MalloyError("columns changed", problems);
}
