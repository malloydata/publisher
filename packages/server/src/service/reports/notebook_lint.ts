// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { routeGroup } from "../core/annotations/annotation_reader";
import { type LogMessage } from "@malloydata/malloy";
import {
   callAccessor,
   codePointMap,
   isArtifactNoteText,
   isMarkdownNote,
   isRuleNode,
   modelNoteBody,
   modelNotesOfParse,
   parseMarkdownOpener,
   readMarkdownBlocks,
   routeOfNote,
   TEXT_BLOCK_NAME,
   translateToParse,
   type ParseNode,
   type ParseToken,
   type TokenStreamShape,
} from "./notebook";
import {
   docCommentText,
   experimentalFlagKeys,
   motlyParseErrors,
   motlyTag,
   tagNumeric,
   tagText,
} from "../core/annotations/motly";
import {
   isReportEligiblePath,
   mayCarryArtifactTag,
   readReportTag,
} from "./report";

/** Every code the text lint reports (docs/reports.md, "Report findings"). */
export const REPORT_TEXT_LINT_CODES = [
   "report-artifact-unparsed",
   "report-block-closed-early",
   "report-block-opener-spacing",
   "report-block-swallows-run",
   "report-cells-removed",
   "report-columns-ignored",
   "report-description-below-artifact",
   "report-givens-not-enabled",
   "report-heading-line",
   "report-kind-removed",
   "report-layout-run",
   "report-layout-unknown",
   "report-markdown-attached-nowhere",
   "report-markdown-block-named",
   "report-markdown-block-unnamed",
   "report-markdown-block-unreferenced",
   "report-markdown-nested",
   "report-markdown-opener",
   "report-markdown-opener-text",
   "report-text-after-closer",
   "report-tile-layout-ignored",
   "report-unterminated-block",
] as const;

type ReportTextLintCode = (typeof REPORT_TEXT_LINT_CODES)[number];

/** One finding on a report file (`report.ts`), wherever it lives. */
export interface NotebookLintFinding {
   /** 1-based. */
   line: number;
   code: ReportTextLintCode;
   /** Starts with `Line N:` and ends with the fix. */
   message: string;
   /**
    * An error is a file that cannot do what it says; a warn is one that does
    * something other than it reads as, or a deprecated spelling that still
    * reads as written. There is no third severity: strict clients of
    * `PackageWarning` and `CompileProblem` accept only these.
    */
   severity: "warn" | "error";
}

/** The code of the finding for a linear tag with no `tiles`, the retired cell format (`report.ts`). */
export const CELLS_REMOVED = "report-cells-removed" as const;

/** The code of the finding for a `layout=` value Publisher does not know. */
export const LAYOUT_UNKNOWN = "report-layout-unknown" as const;

/**
 * Why a linear tag with no `tiles` makes no report, after its `Line N:`: the
 * cell format it was written in is retired (`report.ts`), so the file is an
 * ordinary model. Shared with the compile check, which reports it at append
 * scope, where the lint does not run.
 */
export const CELLS_REMOVED_MESSAGE =
   "a linear report written as `run:` cells is no longer read, so this file is not a report. Fix: list its tiles in `tiles=[…]` (a text tile per prose block, a query tile per view), or remove the `## artifact` tag.";

const TILE_ENTRY_FIX =
   'Fix: every `source -> view` entry in `tiles` is a quoted string (`"orders_tiles -> headline"`), and a text entry is a quoted name followed by `{ kind="text" }` (`"intro" { kind="text" }`).';

/** The first `max` characters of a line, for quoting it in a message. */
const quoted = (line: string, max = 60) => line.trim().slice(0, max);

/** A name a text tile can take, made from a token that is not one. */
const asTileName = (token: string) => {
   const name = token.replace(/[^A-Za-z0-9_]/g, "_");
   return /^[A-Za-z_]/.test(name) ? name : `_${name}`;
};

const tileEntryFix = (name: string) =>
   `write \`##|(markdown) ${name}\` and list \`"${name}" { kind="text" }\` in \`tiles\``;

/** A text tile for prose that cannot sit on the opener line: the name goes there and the prose below it. */
const tileBlockFix = (name: string, body: string) =>
   `write \`##|(markdown) ${name}\`, put \`${body}\` on the line below it, and list \`"${name}" { kind="text" }\` in \`tiles\``;

/**
 * Findings that explain why a report file will not show what its author wrote,
 * read off Malloy's parse tree and token stream. Reads the parse step only, so a
 * file that does not compile still gets the fix-it for the mistake behind its
 * compile error.
 *
 * Any `.malloy` that can be a report (`isReportEligiblePath`) is linted: a file
 * with no artifact tag returns nothing, so where it lives does not matter.
 */
export function lintNotebookText(
   modelPath: string,
   text: string,
): NotebookLintFinding[] {
   if (
      !modelPath.endsWith(".malloy") ||
      !isReportEligiblePath(modelPath) ||
      !mayCarryArtifactTag(text)
   )
      return [];
   let parse;
   try {
      parse = translateToParse(text).parse;
   } catch {
      return [];
   }
   const root = parse?.root as ParseNode | undefined;
   const stream = parse?.tokenStream as TokenStreamShape | undefined;
   const vocabulary = stream?.tokenSource?.vocabulary;
   const tokens =
      typeof stream?.getTokens === "function" ? stream.getTokens() : undefined;
   if (
      !parse ||
      !root ||
      typeof root.getChild !== "function" ||
      !tokens ||
      !vocabulary
   ) {
      return [];
   }
   const notebookParse = parse;
   const symbolOf = (token: ParseToken) =>
      vocabulary.getSymbolicName(token.type);
   const map = codePointMap(text);
   const tokenText = (token: ParseToken) =>
      text.slice(map[token.startIndex], map[token.stopIndex + 1]);
   // The artifact tag decides what the file is and which layout it has
   // (`report.ts`), read by the same reader discovery uses.
   const tagNotes = modelNotesOfParse(parse, text);
   const tag = readReportTag(tagNotes);
   if (tag.status === "none") return [];
   // A linear report lists its tiles (`report.ts`), so it is read and linted like a grid one.
   const linear = tag.status === "report" && tag.layout === "linear";
   const page = linear ? "notebook" : "dashboard";
   const nodeText = (node: ParseNode) =>
      node.start && node.stop
         ? text.slice(map[node.start.startIndex], map[node.stop.stopIndex + 1])
         : "";
   const lineOfNode = (node: ParseNode) =>
      (node.start as { line?: number } | undefined)?.line ?? 1;
   const findings: NotebookLintFinding[] = [];
   const add = (
      line: number,
      code: ReportTextLintCode,
      message: string,
      severity: "warn" | "error" = "warn",
   ) =>
      findings.push({
         line,
         code,
         severity,
         message: `Line ${line}: ${message}`,
      });

   const children: ParseNode[] = [];
   for (let i = 0; i < (root.childCount ?? 0); i++)
      children.push(root.getChild(i));

   let artifact: { text: string; line: number } | undefined;
   // The compiler-flag notes, read as Malloy merges the route.
   const flagNotes: {
      text: string;
      at: { url: string; range: { start: unknown; end: unknown } };
   }[] = [];
   let firstGiven: number | undefined;
   let closerLine: number | undefined;
   const modelNotes: string[] = [];
   const docNotes: { line: number; text: string }[] = [];
   children.forEach((child) => {
      if (!isRuleNode(child)) {
         const token = child?.symbol;
         const name = token ? symbolOf(token) : undefined;
         if (!token || name === "EOF" || name === "SEMI") return;
         if (closerLine !== undefined) {
            add(
               closerLine,
               "report-block-closed-early",
               closedEarly(token.line),
            );
            closerLine = undefined;
         }
         return;
      }
      closerLine = undefined;
      const group = callAccessor(child, "docAnnotations") as
         | ParseNode
         | undefined;
      if (group) {
         const notes = (callAccessor(group, "docAnnotation") ??
            []) as ParseNode[];
         for (const note of notes) {
            const noteText = nodeText(note);
            // A block note ends at its closer, which is not part of the tag text.
            const bodyText = modelNoteBody(noteText);
            modelNotes.push(bodyText);
            if (routeOfNote(bodyText) === "!") {
               const at = { line: lineOfNode(note), character: 0 };
               flagNotes.push({
                  text: bodyText,
                  at: {
                     url: "internal://lint.malloy",
                     range: { start: at, end: at },
                  },
               });
            }
            docNotes.push({ line: lineOfNode(note), text: bodyText });
            if (!artifact && note.start && isArtifactNoteText(noteText)) {
               artifact = {
                  text: bodyText,
                  line: lineOfNode(note),
               };
            }
         }
         const last = notes[notes.length - 1];
         if (last && /^##\|/.test(nodeText(last))) {
            closerLine = (last.stop as { line?: number } | undefined)?.line;
         }
         return;
      }
      if (callAccessor(child, "defineGivenStatement")) {
         firstGiven ??= keywordLine(child, "GIVEN");
      }
      if (linear && callAccessor(child, "runStatement")) {
         const line = keywordLine(child, "RUN");
         add(
            line,
            "report-layout-run",
            "a `run:` is never shown in a notebook written as tiles, whose cells are the entries in `tiles=[…]`. Fix: define the query as a `view:` on a source, list `source -> view` in `tiles`, and delete the `run:`.",
         );
      }
      if (callAccessor(child, "ignoredObjectAnnotations")) {
         const notes = leadingNotes(child);
         for (const note of notes.filter((n) => isMarkdownNote(n.text))) {
            add(
               note.line,
               "report-markdown-attached-nowhere",
               `\`${quoted(note.text)}\` annotates no statement, since what follows it (the end of the file, an import or export, or a \`##\` model-level note) takes no annotation. Fix: ${tileEntryFix("name")}, with the text as its body, or delete it.`,
               "error",
            );
         }
      }
   });

   if (!artifact) return [];
   // A tag that makes no report is reported alone: what the rest of the lint
   // would say depends on a layout the file does not have.
   if (tag.status !== "report") return [tagFinding(artifact)];
   const belowTag = (line: number) =>
      artifact !== undefined && line > artifact.line;
   // Where a statement's own leading notes sit: the only place a `(markdown)` note is read.
   const leadingNoteLines = new Set<number>();
   for (const child of children)
      if (isRuleNode(child) && !callAccessor(child, "docAnnotations"))
         for (const note of leadingNotes(child))
            leadingNoteLines.add(note.line);
   lintBlocks();
   lintHeadings();

   if (
      firstGiven !== undefined &&
      !experimentalFlagKeys(flagNotes).includes("givens")
   ) {
      add(
         firstGiven,
         "report-givens-not-enabled",
         "`given:` needs the givens experiment, which this file does not enable, so it does not compile. Fix: add the line `##! experimental.givens` at the top of the file.",
      );
   }

   lintArtifact(artifact);
   lintUnreferencedMarkdownBlocks(artifact);
   lintDescriptionBelow(artifact.line);

   return findings.sort((a, b) => a.line - b.line);

   /** The `#` notes a statement opens with, up to its first token that is not one; a block's is its opener line. */
   function leadingNotes(node: ParseNode): { text: string; line: number }[] {
      const from = node.start?.startIndex ?? 0;
      const to = node.stop?.stopIndex ?? -1;
      const notes: { text: string; line: number }[] = [];
      for (const token of tokens as ParseToken[]) {
         if (token.startIndex < from) continue;
         if (token.startIndex > to) break;
         if (token.channel !== 0) continue;
         const name = symbolOf(token);
         if (name === "ANNOTATION" || name === "BLOCK_ANNOTATION_BEGIN") {
            notes.push({
               text: tokenText(token).replace(/\r?\n$/, ""),
               line: token.line,
            });
         } else if (
            name !== "BLOCK_ANNOTATION_TEXT" &&
            name !== "BLOCK_ANNOTATION_END"
         )
            break;
      }
      return notes;
   }

   /** The line of a statement's keyword, which is below its tag lines. */
   function keywordLine(node: ParseNode, keyword: string): number {
      const from = node.start?.startIndex ?? 0;
      const to = node.stop?.stopIndex ?? -1;
      const token = tokens?.find(
         (t) =>
            t.channel === 0 &&
            t.startIndex >= from &&
            t.stopIndex <= to &&
            symbolOf(t) === keyword,
      );
      return token?.line ?? lineOfNode(node);
   }

   /** A `##` line that reads as a heading or a sentence is model tags to Malloy, and is never shown. */
   function lintHeadings(): void {
      for (const token of tokens as ParseToken[]) {
         const kind = symbolOf(token);
         if (kind === "ANNOTATION") {
            lintAttachedLine(token);
            continue;
         }
         if (kind !== "DOC_ANNOTATION") continue;
         const line = tokenText(token).replace(/\r?\n$/, "");
         if (/^##"\S/.test(line)) {
            const rest = quoted(line).slice(3);
            const fix = belowTag(token.line)
               ? `Fix: ${tileEntryFix("name")}, with the text as its body.`
               : `Did you mean \`##" ${rest}\`?`;
            add(
               token.line,
               "report-block-opener-spacing",
               `\`${quoted(line)}\` has no space after the route, so Malloy drops the note. ${fix}`,
            );
            continue;
         }
         if (/^##\(markdown\)\S/.test(line)) {
            const fix = `Fix: ${tileEntryFix("name")}, with the text as its body.`;
            add(
               token.line,
               "report-block-opener-spacing",
               `\`${quoted(line)}\` has no space after the route, so Malloy drops the note. ${fix}`,
            );
            continue;
         }
         if (
            /^##\(?markdown\)?(?=[ \t]|$)/i.test(line) &&
            !isMarkdownNote(line)
         ) {
            add(
               token.line,
               "report-markdown-opener",
               `\`${quoted(line)}\` is not on the \`(markdown)\` route, so it is not shown as prose. Fix: ${tileEntryFix("name")}, with the text as its body.`,
            );
            continue;
         }
         if (isMarkdownNote(line) || routeOfNote(line) === "text") {
            add(
               token.line,
               "report-markdown-block-unnamed",
               `\`${quoted(line)}\` is a floating \`(${routeOfNote(line)})\` line, which a ${page} does not show, since its text tiles are named blocks listed in \`tiles=[…]\`. Fix: ${tileEntryFix("name")}, or delete the line.`,
            );
            continue;
         }
         const content = /^##[ \t]+(\S.*)$/.exec(line)?.[1];
         if (
            content &&
            /^[A-Za-z_]\w*[ \t]+[A-Za-z0-9_]/.test(content) &&
            !/[={]/.test(content)
         ) {
            const fix = !belowTag(token.line)
               ? 'Did you mean `##"`?'
               : `Fix: ${tileEntryFix("name")}, with the text as its body.`;
            add(
               token.line,
               "report-heading-line",
               `\`${quoted(line)}\` is read as model tags, not shown as prose. ${fix}`,
            );
         }
      }
   }

   /** A one-line `#` note that is meant to be a statement's prose, or is prose nothing reads. */
   function lintAttachedLine(token: ParseToken): void {
      const line = tokenText(token).replace(/\r?\n$/, "");
      if (/^#\(markdown\)\S/.test(line)) {
         add(
            token.line,
            "report-block-opener-spacing",
            `\`${quoted(line)}\` has no space after the route, so Malloy drops the note. ${attachedFix("#(doc)")}${placement("#", token.line)}`,
         );
      } else if (
         /^#\(?markdown\)?(?=[ \t]|$)/i.test(line) &&
         !isMarkdownNote(line)
      ) {
         add(
            token.line,
            "report-markdown-opener",
            `\`${quoted(line)}\` is not on the \`(markdown)\` route, so it is not shown as prose. ${attachedFix("#(doc)")}${placement("#", token.line)}`,
         );
      } else if (isMarkdownNote(line) && !leadingNoteLines.has(token.line)) {
         add(token.line, "report-markdown-nested", nestedMarkdownMessage(line));
      }
   }

   /** What to write for a `(markdown)` slip attached to a statement, where the route is never read. */
   function attachedFix(doc: "#(doc)" | "#|(doc)"): string {
      return `Fix: to describe a source, a query or a given, write \`${doc}\` in its place, with a space or a new line after it; for prose the ${page} shows, ${tileEntryFix("name")}, with the text as its body.`;
   }

   function closedEarly(strayLine: number): string {
      return `this \`|##\` closes the block, so the text after it on line ${strayLine} is not prose and does not compile. Fix: a body line cannot start with \`|##\`, so reword it if the block should go on, or delete the stray text if the block is over.`;
   }

   function nestedMarkdownMessage(note: string): string {
      return `\`${quoted(note)}\` sits inside a statement, where nothing reads a \`(markdown)\` note, so it is not shown. Fix: a ${page} reads no attached note, so ${tileEntryFix("name")}, with the text as its body, or delete it.`;
   }

   /** What else applies to a `(markdown)` spelling fix where the note sits, since a note is read only in its own place. */
   function placement(sigil: "#" | "##", line: number): string {
      if (sigil === "#" && !leadingNoteLines.has(line))
         return " It also sits inside a statement, and a dashboard reads no attached note, so use a text tile or delete it.";
      return "";
   }

   function lintBlocks(): void {
      const list = tokens as ParseToken[];
      for (let i = 0; i < list.length; i++) {
         const begin = symbolOf(list[i]);
         if (
            begin !== "DOC_BLOCK_ANNOTATION_BEGIN" &&
            begin !== "BLOCK_ANNOTATION_BEGIN"
         )
            continue;
         const opener = tokenText(list[i]).replace(/\r?\n$/, "");
         // `##|` is a floating note, `#|` one attached to the statement below it.
         const sigil = begin === "DOC_BLOCK_ANNOTATION_BEGIN" ? "##" : "#";
         if (!opener.startsWith(`${sigil}|`)) continue;
         const closer = `|${sigil}`;
         const line = list[i].line;
         const rest = opener.slice(sigil.length + 1);
         const markdown = parseMarkdownOpener(opener);
         const spelled = `(${markdown?.route})`;
         // Only a top-level statement's leading notes are read; a note nested in a statement is not.
         const topLevel = sigil === "##" || leadingNoteLines.has(line);
         const dashboardTile = sigil === "##";
         const glued = /^("|\(markdown\))(\S.*)$/.exec(rest);
         if (glued) {
            const [, glueRoute, after] = glued;
            const description = glueRoute === '"';
            // A dashboard's description below its tag is read only when nothing sits above it, so a text tile is the safe fix.
            const asTile =
               dashboardTile && (glueRoute !== '"' || belowTag(line));
            const fix = !asTile
               ? `write \`${sigil}|${description ? '"' : "(doc)"}\` and put \`${after}\` on the line below it`
               : TEXT_BLOCK_NAME.test(after)
                 ? `put a space after the route, as in \`##|(markdown) ${after}\`, and list \`"${after}" { kind="text" }\` in \`tiles\``
                 : tileBlockFix("name", after);
            add(
               line,
               "report-block-opener-spacing",
               `\`${quoted(opener)}\` has no space after the route, so Malloy drops the note. Fix: ${fix}.${asTile || glueRoute === '"' ? "" : placement(sigil, line)}`,
            );
         } else if (markdown) {
            const opensText = markdown.rest !== "" && !markdown.name;
            if (!topLevel) {
               add(
                  line,
                  "report-markdown-nested",
                  nestedMarkdownMessage(opener),
               );
            } else if (
               opensText &&
               dashboardTile &&
               !/\s/.test(markdown.rest)
            ) {
               add(
                  line,
                  "report-markdown-opener-text",
                  `\`${quoted(markdown.rest)}\` is not a valid name for a \`${spelled}\` tile, which takes one bare word of letters, digits and underscores that does not start with a digit. Fix: ${tileEntryFix(asTileName(markdown.rest))}.`,
                  "error",
               );
            } else if (opensText) {
               add(
                  line,
                  "report-markdown-opener-text",
                  `\`${quoted(markdown.rest)}\` follows \`${sigil}|${spelled}\` on its opener line, where only one bare word may go (a name), so the block would show it as its first line. Fix: ${dashboardTile ? tileBlockFix("name", markdown.rest) : "move it into the body, on the line below the opener"}.${placement(sigil, line)}`,
                  "error",
               );
            } else if (markdown.name && sigil === "#") {
               add(
                  line,
                  "report-markdown-block-named",
                  `the name \`${markdown.name}\` on this \`${spelled}\` block means nothing on a block attached to a statement, and it is not shown. Fix: remove the name.`,
               );
            } else if (!markdown.name && dashboardTile) {
               add(
                  line,
                  "report-markdown-block-unnamed",
                  `an unnamed \`${spelled}\` block is not shown on a ${page}, whose text tiles are named blocks listed in \`tiles=[…]\`. Fix: ${tileEntryFix("name")}, or delete the block.`,
               );
            }
         } else if (/^[ \t]*\(?markdown\)?(?=[ \t]|$)/i.test(rest)) {
            add(
               line,
               "report-markdown-opener",
               `\`${opener.trim()}\` opens a block that is not on the \`(markdown)\` route, so its body is not ${sigil === "#" ? "the statement's prose" : "a text tile"}. ${dashboardTile ? `Fix: ${tileEntryFix("name")}.` : `${attachedFix("#|(doc)")}${placement(sigil, line)}`}`,
            );
         }
         let j = i + 1;
         let firstRun: ParseToken | undefined;
         let nested: ParseToken | undefined;
         while (
            j < list.length &&
            symbolOf(list[j]) === "BLOCK_ANNOTATION_TEXT"
         ) {
            if (!firstRun && /^\s*run\s*:/.test(tokenText(list[j])))
               firstRun = list[j];
            // An indented opener is quoted prose; a missed closer leaves the next opener at column 0.
            if (!nested && tokenText(list[j]).startsWith(`${sigil}|`))
               nested = list[j];
            j++;
         }
         const end =
            j < list.length && symbolOf(list[j]) === "BLOCK_ANNOTATION_END"
               ? list[j]
               : undefined;
         const swallowed = firstRun
            ? `, including the run: on line ${firstRun.line}, which is prose here and never runs`
            : "";
         if (!end) {
            add(
               line,
               "report-unterminated-block",
               `this block is never closed, so it runs to the end of the file and everything after the opener is prose${swallowed}. Fix: add a \`${closer}\` line where the prose ends.`,
            );
            continue;
         }
         if (nested) {
            add(
               line,
               "report-block-swallows-run",
               `this block runs to the \`${closer}\` on line ${end.line}, and line ${nested.line} inside it opens another block, so a \`${closer}\` was probably missed before it. Fix: add \`${closer}\` before line ${nested.line}.`,
            );
         }
         const trailing = tokenText(end).replace(closer, "").trim();
         if (tokenText(end).startsWith(closer) && trailing) {
            const own =
               sigil !== "##"
                  ? ""
                  : !belowTag(end.line)
                    ? 'on its own `##"` line, or '
                    : `in its own text tile (${tileEntryFix("name")}), or `;
            add(
               end.line,
               "report-text-after-closer",
               `the text after the closing \`${closer}\` (\`${trailing}\`) is dropped, not shown. Fix: put it ${own}inside the block.`,
            );
         }
      }
   }

   /** A dashboard with no description above its tag reads one from below it, where a notebook's would be a cell. */
   function lintDescriptionBelow(artifactLine: number): void {
      const prose = (n: { text: string }) => docCommentText([n.text]);
      if (docNotes.some((n) => n.line < artifactLine && prose(n) !== undefined))
         return;
      const below = docNotes.find(
         (n) => n.line > artifactLine && prose(n) !== undefined,
      );
      if (!below) return;
      add(
         below.line,
         "report-description-below-artifact",
         `this \`"\` note below \`## artifact\` is the ${page}'s description only because nothing sits above the tag. Fix: move it above \`## artifact\`.`,
      );
   }

   /** The layout half of the tag (`report.ts`, §2): `layout=` is the spelling. */
   function lintLayout(line: number, declaredLayout: string | undefined): void {
      if (
         declaredLayout !== undefined &&
         declaredLayout !== "grid" &&
         declaredLayout !== "linear"
      ) {
         add(
            line,
            LAYOUT_UNKNOWN,
            `\`layout=${declaredLayout}\` is not a layout Publisher knows (grid, linear), so the tag's other properties decide it. Fix: write \`layout="grid"\` or \`layout="linear"\`.`,
            "error",
         );
      }
   }

   /**
    * The one finding for a tag that makes no report: it does not parse, it sets
    * the removed `kind=`, or it is a linear report written as `run:` cells.
    */
   function tagFinding(tagNote: {
      text: string;
      line: number;
   }): NotebookLintFinding {
      const [code, message] = tagFindingText(tagNote.text);
      return {
         line: tagNote.line,
         code,
         severity: "error",
         message: `Line ${tagNote.line}: ${message}`,
      };
   }

   function tagFindingText(
      tagText: string,
   ): [code: ReportTextLintCode, message: string] {
      if (tag.status === "kind-removed")
         return [
            "report-kind-removed",
            `\`kind=${tag.kind}\` is no longer read, so this file is not a report. Fix: remove \`kind=${tag.kind}\` and write \`layout="grid"\` or \`layout="linear"\`.`,
         ];
      if (tag.status === "cells-removed")
         return tag.unknownLayout !== undefined
            ? [
                 LAYOUT_UNKNOWN,
                 `\`layout=${tag.unknownLayout}\` is not a layout Publisher knows (grid, linear), and the tag lists no tiles, so this file is not a report. Fix: write \`layout="grid"\` or \`layout="linear"\`, and list the tiles in \`tiles=[…]\`.`,
              ]
            : [CELLS_REMOVED, CELLS_REMOVED_MESSAGE];
      const [parseError] = motlyParseErrors([tagText]);
      return [
         "report-artifact-unparsed",
         `the \`## artifact\` tag does not parse${parseError !== undefined ? ` (${parseError})` : ""}, so its properties are not read and this file is not a report. ${/\btiles\s*=/.test(tagText) ? TILE_ENTRY_FIX : "Fix: correct the tag so it parses."}`,
      ];
   }

   /** A `(markdown)` block is a tile only when `tiles` names it with `{ kind=text }`. */
   function lintUnreferencedMarkdownBlocks(tagNote: { text: string }): void {
      if (motlyParseErrors([tagNote.text])[0] !== undefined) return;
      const entries =
         routeGroup(motlyTag([tagNote.text]), "artifact")?.array("tiles") ?? [];
      const textTiles = entries
         .filter((tile) => tagText(tile, "kind") === "text")
         .map((tile) => tagText(tile));
      const bare = entries
         .filter((tile) => tagText(tile, "kind") !== "text")
         .map((tile) => tagText(tile));
      for (const block of readMarkdownBlocks(notebookParse, text)) {
         if (block.name === undefined || textTiles.includes(block.name))
            continue;
         add(
            block.line,
            "report-markdown-block-unreferenced",
            bare.includes(block.name)
               ? `the \`(${block.route})\` block \`${block.name}\` is named by a tile with no \`kind="text"\`, so that tile is read as a query and the block is not shown. Fix: write \`"${block.name}" { kind="text" }\` in \`tiles\`.`
               : `the \`(${block.route})\` block \`${block.name}\` is not named by any entry in \`tiles=[…]\`, so it is not shown on the ${page}. Fix: delete the block, or list \`"${block.name}" { kind="text" }\` in \`tiles\`.`,
         );
      }
   }

   function lintArtifact(tagNote: { text: string; line: number }): void {
      const [parseError] = motlyParseErrors([tagNote.text]);
      if (parseError !== undefined) {
         add(
            tagNote.line,
            "report-artifact-unparsed",
            `the \`## artifact\` tag does not parse (${parseError}), so its properties are not read. ${/\btiles\s*=/.test(tagNote.text) ? TILE_ENTRY_FIX : "Fix: correct the tag so it parses."}`,
            "error",
         );
         return;
      }
      const tag = routeGroup(motlyTag([tagNote.text]), "artifact");
      if (!tag) return;
      lintLayout(tagNote.line, tagText(tag, "layout"));
      if (linear) {
         for (const entry of tag.array("tiles") ?? []) {
            const ignored = [
               "row",
               "col",
               "colspan",
               "rowspan",
               "break",
            ].filter((p) => entry.has(p));
            if (ignored.length === 0) continue;
            add(
               tagNote.line,
               "report-tile-layout-ignored",
               `\`${ignored.join("`, `")}\` on the \`${tagText(entry) ?? "a"}\` entry is ignored, since a notebook is one column and every tile fills it. Fix: remove ${ignored.length > 1 ? "them" : "it"}.`,
            );
         }
      }
      const columns = routeGroup(motlyTag(modelNotes), "dashboard");
      if (linear && columns?.has("columns")) {
         const width = tagNumeric(columns, "columns");
         if (width !== 1) {
            add(
               tagNote.line,
               "report-columns-ignored",
               "`dashboard { columns }` other than 1 is ignored on a notebook, which is always one column. Fix: remove `dashboard { columns }`.",
            );
         }
      }
   }
}

/**
 * True for a notebook-lint finding that the dashboard lint also reported for
 * the same file, in its own words: an `## artifact` tag that does not parse. A
 * caller that runs both lints drops this copy, so the file is reported once.
 *
 * Decided by what the dashboard lint actually reported: a file that did not
 * compile gets no dashboard finding, and the notebook lint's is then the only
 * one.
 */
export function reportedByDashboardLint(
   finding: { code?: string },
   modelPath: string,
   dashboardFindings: readonly { model?: string; code?: string }[],
): boolean {
   return (
      finding.code === "report-artifact-unparsed" &&
      dashboardFindings.some(
         (f) => f.model === modelPath && f.code === "report-artifact-unparsed",
      )
   );
}

/** The findings as compile problems, at their lines, for a /compile of a notebook or dashboard file. */
export function notebookLintProblems(
   modelPath: string,
   text: string,
   url: string,
): LogMessage[] {
   return lintNotebookText(modelPath, text).map((finding) => {
      const line = finding.line - 1;
      return {
         code: finding.code,
         severity: finding.severity,
         message: finding.message,
         at: {
            url,
            range: {
               start: { line, character: 0 },
               end: { line, character: 0 },
            },
         },
      } as LogMessage;
   });
}
