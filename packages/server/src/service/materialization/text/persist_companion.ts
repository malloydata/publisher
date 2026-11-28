// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text of a declaring file's `#@ persist` companion: the file itself,
 * extended. It is served over the file's own URL, as the build copies are,
 * so the build sources it appends are in the file's own scope and name every
 * source the file declares, exported or not (`export {}` limits only what
 * importers see):
 *
 *     ##! experimental.persistence          <- line 1, every position below +1
 *     …the author's text, every source-level `#@` line blanked…
 *     <a newline, always>
 *     #@ persist name="deals"               <- the source's #@ chain, verbatim
 *     source: deals__persist is deals
 *
 * Each build source carries its source's full effective `#@` note chain,
 * inherited notes first and then its own, each one line, and forwards every
 * parameter its source declares (`source: q__persist(p::string) is
 * q(p is p)`). A source whose build name the file already takes, whose chain
 * holds a line that is not one `#@` line, or whose parameter cannot be
 * written is refused alone; its siblings are still appended. Each appended
 * build source's lines are returned, so the compile's diagnostics can be
 * traced to the source they cost, and a companion line maps back to the
 * author's by {@link authorLineOf}.
 *
 * Pure: the caller hands it the blanked author text. Every name and value is
 * written through `malloy_text`; the author's own `#@` lines are copied
 * verbatim, single lines only.
 */

import {
   identifier,
   numberLiteral,
   stringLiteral,
   timeLiteral,
} from "../../malloy_text";

/** One parameter a build source forwards to its source. */
export interface ForwardedParameter {
   name: string;
   /** Its declared type: an atomic type Malloy spells by one word. */
   type: "string" | "number" | "boolean" | "date" | "timestamp";
   /**
    * Its default, when it declares one: a literal of its type, a date's or
    * timestamp's as the text its compiled literal holds (`{ time }`).
    */
   default?: string | number | boolean | { time: string };
}

/** One source the companion appends a build source for. */
interface PersistCompanionSource {
   /** The author's source name in its declaring file. */
   sourceName: string;
   /**
    * The source's full effective `#@` note chain, inherited notes first and
    * then its own, each note's text verbatim.
    */
   notes: readonly string[];
   /** The parameters it declares, in order. */
   parameters?: readonly ForwardedParameter[];
}

/** A source the companion does not append, and why. */
interface PersistCompanionRefusal {
   sourceName: string;
   reason: string;
}

/** The lines (zero-based, in the companion) one build source occupies. */
interface AppendedBuildSource {
   sourceName: string;
   buildSourceName: string;
   startLine: number;
   endLine: number;
}

/** The companion's text, what it appended, and what it refused. */
interface PersistCompanionText {
   text: string;
   appended: AppendedBuildSource[];
   refused: PersistCompanionRefusal[];
}

/** The flag line the companion opens with, which shifts every line by one. */
const FLAG_LINE = "##! experimental.persistence";

/** How many lines the flag line moves the author's text down. */
export const PERSIST_COMPANION_LINE_SHIFT = 1;

/** The build source the companion declares for an author's source. */
export function persistBuildSourceName(sourceName: string): string {
   return `${sourceName}__persist`;
}

/** The author's line (zero-based) a line of the companion's text came from. */
export function authorLineOf(companionLine: number): number {
   return companionLine - PERSIST_COMPANION_LINE_SHIFT;
}

/** Why `note` cannot be copied above a build source, or undefined. */
function noteProblem(note: string): string | undefined {
   // A note's text carries the line break that ends it.
   if (/[\r\n]/.test(note.replace(/\r?\n$/, ""))) {
      return "its #@ chain holds a line spanning lines";
   }
   if (!note.trimStart().startsWith("#@")) {
      return "its #@ chain holds a line that is not a #@ line";
   }
   return undefined;
}

/** One parameter as declared on the build source, or why it cannot be. */
function parameterText(p: ForwardedParameter): string | { refuse: string } {
   const declared = `${identifier(p.name)}::${p.type}`;
   if (p.default === undefined) return declared;
   if (typeof p.default === "string" && p.type === "string") {
      return `${declared} is ${stringLiteral(p.default)}`;
   }
   if (typeof p.default === "number" && p.type === "number") {
      try {
         return `${declared} is ${numberLiteral(String(p.default))}`;
      } catch {
         return {
            refuse: `its parameter '${p.name}' has a default that cannot be written`,
         };
      }
   }
   if (typeof p.default === "boolean" && p.type === "boolean") {
      return `${declared} is ${p.default ? "true" : "false"}`;
   }
   if (
      typeof p.default === "object" &&
      (p.type === "date" || p.type === "timestamp")
   ) {
      try {
         return `${declared} is ${timeLiteral(p.type, p.default.time)}`;
      } catch {
         return {
            refuse: `its parameter '${p.name}' has a default that cannot be written`,
         };
      }
   }
   return {
      refuse: `its parameter '${p.name}' has a default that cannot be written`,
   };
}

/** One build source's lines, or why it is refused. */
function buildSourceLines(
   s: PersistCompanionSource,
   taken: ReadonlySet<string>,
): string[] | { refuse: string } {
   const build = persistBuildSourceName(s.sourceName);
   if (taken.has(build)) {
      return {
         refuse: `its build source's name, '${build}', is already declared in its file`,
      };
   }
   if (s.notes.length === 0) return { refuse: "it carries no #@ note" };
   for (const note of s.notes) {
      const problem = noteProblem(note);
      if (problem) return { refuse: problem };
   }
   const params: string[] = [];
   for (const p of s.parameters ?? []) {
      const text = parameterText(p);
      if (typeof text !== "string") return text;
      params.push(text);
   }
   const declared =
      params.length > 0
         ? `${identifier(build)}(${params.join(", ")})`
         : identifier(build);
   const invoked =
      params.length > 0
         ? `${identifier(s.sourceName)}(${(s.parameters ?? [])
              .map((p) => `${identifier(p.name)} is ${identifier(p.name)}`)
              .join(", ")})`
         : identifier(s.sourceName);
   return [
      ...s.notes.map((note) => note.trim()),
      // malloy-text: names through identifier, defaults through stringLiteral, numberLiteral and timeLiteral (parameterText)
      `source: ${declared} is ${invoked}`,
   ];
}

/**
 * The companion of the declaring file whose blanked text is `authorText`,
 * appending one build source per source in `sources` (in code-point order of
 * name). `declaredNames` are the names the file already declares, which a
 * build source's name must not take.
 */
export function persistCompanionText(
   authorText: string,
   sources: readonly PersistCompanionSource[],
   declaredNames: ReadonlySet<string>,
): PersistCompanionText {
   const head = `${FLAG_LINE}\n${authorText}`;
   // A last line with no newline (`// c`) would swallow the first build
   // source: always end the author's text with one.
   const lines = `${head}${head.endsWith("\n") ? "" : "\n"}`.split("\n");
   lines.pop();
   const appended: AppendedBuildSource[] = [];
   const refused: PersistCompanionRefusal[] = [];
   const taken = new Set(declaredNames);
   const ordered = [...sources].sort((a, b) =>
      a.sourceName < b.sourceName ? -1 : a.sourceName > b.sourceName ? 1 : 0,
   );
   for (const s of ordered) {
      const block = buildSourceLines(s, taken);
      if (!Array.isArray(block)) {
         refused.push({ sourceName: s.sourceName, reason: block.refuse });
         continue;
      }
      lines.push("");
      const startLine = lines.length;
      lines.push(...block);
      const buildSourceName = persistBuildSourceName(s.sourceName);
      taken.add(buildSourceName);
      appended.push({
         sourceName: s.sourceName,
         buildSourceName,
         startLine,
         endLine: lines.length - 1,
      });
   }
   return { text: `${lines.join("\n")}\n`, appended, refused };
}

/** The appended build source a companion line (zero-based) falls in, if any. */
export function appendedAt(
   appended: readonly AppendedBuildSource[],
   companionLine: number,
): AppendedBuildSource | undefined {
   return appended.find(
      (a) => companionLine >= a.startLine && companionLine <= a.endLine,
   );
}
