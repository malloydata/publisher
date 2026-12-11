// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/* eslint-disable @typescript-eslint/no-explicit-any */
import type { HighlighterCore } from "shiki/core";

const malloyTMGrammar = {
   scopeName: "source.malloy",
   patterns: [{ include: "#malloy-language" }],
   repository: {
      "malloy-language": {
         patterns: [
            { include: "#sql-string" },
            { include: "#comments" },
            { include: "#tags" },
            { include: "#strings" },
            { include: "#numbers" },
            { include: "#keywords" },
            { include: "#properties" },
            { include: "#functions" },
            { include: "#datetimes" },
            { include: "#identifiers-quoted" },
            { include: "#types" },
            { include: "#constants" },
            { include: "#timeframes" },
            { include: "#identifiers-unquoted" },
         ],
      },
      "malloy-matched": {
         begin: "{",
         end: "}",
         patterns: [
            { include: "#malloy-matched" },
            { include: "#malloy-language" },
         ],
      },
      "malloy-in-sql": {
         begin: "%{",
         name: "source.malloy-in-sql",
         end: "}%?",
         patterns: [
            { include: "#malloy-matched" },
            { include: "#malloy-language" },
         ],
      },
      "sql-string": {
         patterns: [
            {
               begin: '(\\b[A-Za-z_][A-Za-z_0-9]*)(\\s*\\.\\s*)(sql)(\\s*\\(\\s*)(""")',
               end: '"""',
               beginCaptures: {
                  "1": { name: "variable.other" },
                  "3": { name: "keyword.control.sql" },
                  "5": { name: "punctuation.sql-block.open" },
               },
               endCaptures: {
                  "0": { name: "punctuation.sql-block.close" },
               },
               name: "source.sql",
               patterns: [
                  { include: "#malloy-in-sql" },
                  { include: "source.sql" },
               ],
            },
         ],
      },
      functions: {
         patterns: [
            {
               match: "(?i)\\b(count)(\\s*\\()(distinct)",
               captures: {
                  "1": { name: "entity.name.function" },
                  "3": { name: "entity.name.function.modifier" },
               },
            },
            {
               match: "(?i)\\b(AVG|COUNT|FIRST|FORMAT|LAST|LCASE|LEN|MAX|MID|MIN|MOD|NOW|ROUND|SUM|UCASE|UNGROUPED)(\\s*\\()",
               captures: {
                  "1": { name: "entity.name.function" },
               },
            },
            {
               match: "(?i)\\b([a-zA-Z_][a-zA-Z_0-9]*)(\\s*\\()",
               captures: {
                  "1": { name: "entity.name.function" },
               },
            },
            {
               match: "(?i)\\b([a-zA-Z_][a-zA-Z_0-9]*)(!)(timestamp|number|string|boolean|date)?(\\s*\\()",
               captures: {
                  "1": { name: "entity.name.function" },
                  "3": { name: "entity.name.type" },
               },
            },
         ],
      },
      datetimes: {
         patterns: [
            {
               match: "(?i)@[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}((:[0-9]{2})(([\\.,][0-9]+)(\\[[A-Za-z_/]+\\])?)?)?",
               name: "constant.numeric.timestamp",
            },
            {
               match: "(?i)@[0-9]{4}(-Q[1-4]|-[0-9]{2}(-[0-9]{2}(-WK)?)?)?",
               name: "constant.numeric.date",
            },
         ],
      },
      "identifiers-quoted": {
         patterns: [
            {
               match: "`[^`]*`",
               name: "variable.other.quoted",
            },
         ],
      },
      "identifiers-unquoted": {
         patterns: [
            {
               match: "(?i)\\b[A-Za-z_][A-Za-z_0-9]*\\b",
               name: "variable.other",
            },
         ],
      },
      timeframes: {
         patterns: [
            {
               match: "(?i)\\b((year|quarter|month|week|day|hour|minute|second)s?)\\b",
               name: "keyword.other.timeframe",
            },
            {
               match: "(?i)\\b(day_of_year|day_of_month)\\b",
               name: "keyword.other.timeframe",
            },
         ],
      },
      comments: {
         patterns: [
            {
               begin: "/\\*",
               end: "\\*/",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment.begin" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.comment.end" },
               },
               name: "comment.block",
            },
            {
               begin: "//",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment" },
               },
               name: "comment.line.double-slash",
            },
            {
               begin: "--",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment" },
               },
               name: "comment.line.double-hyphen",
            },
         ],
      },
      tags: {
         patterns: [
            // A block annotation, `#| … |#` or `##| … |##`: everything up to its
            // closer is the annotation's text, so no word inside it is a
            // keyword. Before the line rules below, which would otherwise end
            // it at the first newline and leave the rest to be read as Malloy.
            {
               begin: "(##?)\\|",
               end: "\\|\\1",
               name: "string.quoted",
            },
            {
               match: "##\\n",
               name: "string.quoted",
               captures: {
                  "0": { name: "string.quoted" },
               },
            },
            {
               begin: '#"',
               end: "\\n",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment" },
               },
               name: "comment.line.double-slash",
            },
            {
               match: "#\\n",
               name: "string.quoted",
               captures: {
                  "0": { name: "string.quoted" },
               },
            },
            {
               begin: "#\\s",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "support.type.property-name.json" },
               },
               name: "comment.line.double-slash",
               patterns: [{ include: "#tag-values" }],
            },
            {
               begin: "##\\s",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "support.type.property-name.json" },
               },
               name: "comment.line.double-slash",
               patterns: [{ include: "#tag-values" }],
            },
            {
               begin: "#",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "string.quoted" },
               },
               name: "string.quoted",
            },
         ],
         repository: {
            "tag-values": {
               name: "support.type.property-name.json",
               match: '(-)?((?:[^\\s=#]+)|(?:"[^#]+"))(?:\\s*(=)\\s*((?:[^\\s=#]+)|(?:"[^#]+")))?',
               captures: {
                  "1": { name: "keyword.control.negate" },
                  "2": { name: "support.type.property-name.json" },
                  "3": { name: "keyword.operator.comparison.ts" },
                  "4": { name: "string.quoted" },
               },
            },
         },
      },
      strings: {
         patterns: [
            {
               begin: "'",
               end: "'",
               beginCaptures: {
                  "0": { name: "punctuation.definition.string.begin" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.string.end" },
               },
               name: "string.quoted.single",
               patterns: [{ include: "#escapes" }],
            },
            {
               begin: '"',
               end: '"',
               beginCaptures: {
                  "0": { name: "punctuation.definition.string.begin" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.string.end" },
               },
               name: "string.quoted.double",
               patterns: [{ include: "#escapes" }],
            },
            {
               begin: '"""',
               end: '"""',
               beginCaptures: {
                  "0": { name: "punctuation.definition.string.begin" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.string.end" },
               },
               name: "string.quoted.triple",
            },
            {
               begin: "(?i)[r|/]'",
               end: "'",
               name: "string.regexp",
               patterns: [{ include: "#regex-escapes" }],
            },
         ],
         repository: {
            escapes: {
               name: "constant.character.escape",
               match: "\\\\(u[A-Fa-f0-9]{4}|.)",
               captures: {
                  "0": { name: "constant.character.escape" },
               },
            },
            "regex-escapes": {
               name: "constant.character.escape",
               match: "\\\\.",
               captures: {
                  "0": { name: "constant.character.escape" },
               },
            },
         },
      },
      numbers: {
         match: "(?i)(\\b((0|[1-9][0-9]*)(E[+-]?[0-9]+|\\.[0-9]*)?)|\\.[0-9]+)",
         name: "constant.numeric",
      },
      constants: {
         patterns: [
            {
               match: "(?i)\\bnull\\b",
               name: "constant.language.null",
            },
            {
               match: "(?i)\\btrue\\b",
               name: "constant.language.true",
            },
            {
               match: "(?i)\\bfalse\\b",
               name: "constant.language.false",
            },
         ],
      },
      types: {
         patterns: [
            {
               match: "(?i)\\bstring\\b",
               name: "entity.name.type.string",
            },
            {
               match: "(?i)\\bnumber\\b",
               name: "entity.name.type.number",
            },
            {
               match: "(?i)\\bdate\\b",
               name: "entity.name.type.date",
            },
            {
               match: "(?i)\\btimestamp\\b",
               name: "entity.name.type.timestamp",
            },
            {
               match: "(?i)\\bboolean\\b",
               name: "entity.name.type.boolean",
            },
         ],
      },
      properties: {
         patterns: [
            {
               match: "(?i)\\baccept\\b",
               name: "keyword.control.accept",
            },
            {
               match: "(?i)\\bselect\\b",
               name: "keyword.control.select",
            },
            {
               match: "(?i)\\bconnection\\b",
               name: "keyword.control.connection",
            },
            {
               match: "(?i)\\brun\\b",
               name: "keyword.control.run",
            },
            {
               match: "(?i)\\bextend\\b",
               name: "keyword.control.extend",
            },
            {
               match: "(?i)\\brefine\\b",
               name: "keyword.control.refine",
            },
            {
               match: "(?i)\\baggregate\\b",
               name: "keyword.control.aggregate",
            },
            {
               match: "(?i)\\bsample\\b",
               name: "keyword.control.sample",
            },
            {
               match: "(?i)\\bcalculate\\b",
               name: "keyword.control.calculate",
            },
            {
               match: "(?i)\\btimezone\\b",
               name: "keyword.control.timezone",
            },
            {
               match: "(?i)\\bdimension\\b",
               name: "keyword.control.dimension",
            },
            {
               match: "(?i)\\bexcept\\b",
               name: "keyword.control.except",
            },
            {
               match: "(?i)\\bsource\\b",
               name: "keyword.control.source",
            },
            {
               match: "(?i)\\bgroup_by\\b",
               name: "keyword.control.group_by",
            },
            {
               match: "(?i)\\bhaving\\b",
               name: "keyword.control.having",
            },
            {
               match: "(?i)\\bindex\\b",
               name: "keyword.control.index",
            },
            {
               match: "(?i)\\bjoin_one\\b",
               name: "keyword.control.join_one",
            },
            {
               match: "(?i)\\bwith\\b",
               name: "keyword.control.with",
            },
            {
               match: "(?i)\\bjoin_many\\b",
               name: "keyword.control.join_many",
            },
            {
               match: "(?i)\\bjoin_cross\\b",
               name: "keyword.control.join_cross",
            },
            {
               match: "(?i)\\blimit\\b",
               name: "keyword.control.limit",
            },
            {
               match: "(?i)\\bmeasure\\b",
               name: "keyword.control.measure",
            },
            {
               match: "(?i)\\bnest\\b",
               name: "keyword.control.nest",
            },
            {
               match: "(?i)\\border_by\\b",
               name: "keyword.control.order_by",
            },
            {
               match: "(?i)\\bpartition_by\\b",
               name: "keyword.control.partition_by",
            },
            {
               match: "(?i)\\bprimary_key\\b",
               name: "keyword.control.primary_key",
            },
            {
               match: "(?i)\\bproject\\b",
               name: "keyword.control.project",
            },
            {
               match: "(?i)\\bquery\\b",
               name: "keyword.control.query",
            },
            {
               match: "(?i)\\brename\\b",
               name: "keyword.control.rename",
            },
            {
               match: "(?i)\\btop\\b",
               name: "keyword.control.top",
            },
            {
               match: "(?i)\\bview\\b",
               name: "keyword.control.view",
            },
            {
               match: "(?i)\\bwhere\\b",
               name: "keyword.control.where",
            },
            {
               match: "(?i)\\bdeclare\\b",
               name: "keyword.control.declare",
            },
         ],
      },
      keywords: {
         patterns: [
            {
               match: "(?i)\\bis\\b",
               name: "keyword.control.is",
            },
            {
               match: "(?i)\\bon\\b",
               name: "keyword.control.on",
            },
            {
               match: "(?i)\\bnot\\b",
               name: "keyword.other.not",
            },
            {
               match: "(?i)\\bor\\b",
               name: "keyword.other.or",
            },
            {
               match: "(?i)\\bdesc\\b",
               name: "keyword.control.desc",
            },
            {
               match: "(?i)\\bby\\b",
               name: "keyword.control.by",
            },
            {
               match: "(?i)\\band\\b",
               name: "keyword.other.and",
            },
            {
               match: "(?i)\\basc\\b",
               name: "keyword.control.asc",
            },
            {
               match: "(?i)\\bfor\\b",
               name: "keyword.other.for",
            },
            {
               match: "(?i)\\belse\\b",
               name: "keyword.other.else",
            },
            {
               match: "(?i)\\bto\\b",
               name: "keyword.other.to",
            },
            {
               match: "(?i)\\bwhen\\b",
               name: "keyword.other.when",
            },
            {
               match: "(?i)\\bpick\\b",
               name: "keyword.other.pick",
            },
            {
               match: "(?i)\\bimport\\b",
               name: "keyword.control.import",
            },
         ],
      },
   },
};

const malloyDocsTMGrammar = {
   ...malloyTMGrammar,
   patterns: [...malloyTMGrammar.patterns, { include: "#docvar" }],
   repository: {
      ...malloyTMGrammar.repository,
      docvar: {
         patterns: [
            {
               match: "\\<\\<[^(\\>\\>)]*\\>\\>",
               beginCaptures: {
                  0: { name: "punctuation.definition.comment.begin" },
               },
               endCaptures: {
                  0: { name: "punctuation.definition.comment.end" },
               },
               name: "markup.italic.markdown",
            },
         ],
      },
   },
};

const malloySQLTMGrammar = {
   name: "Malloy SQL",
   scopeName: "source.malloy-sql",
   patterns: [{ include: "#malloysql-sql" }],
   repository: {
      "malloysql-sql": {
         beginCaptures: {
            "0": { name: "entity.other.attribute.malloy-sql" },
            "1": { name: "entity.other.attribute.malloy-sql" },
            "3": { name: "comment.line.double-slash" },
         },
         name: "meta.embedded.block.malloysql.sql",
         patterns: [
            { include: "#comments" },
            {
               begin: "%{",
               end: "}%",
               beginCaptures: {
                  "0": { name: "punctuation.definition.malloy-sql" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.malloy-sql" },
               },
               name: "meta.embedded.block.malloy",
               patterns: [{ include: "source.malloy" }],
            },
            {
               include: "source.sql",
            },
         ],
      },
      comments: {
         patterns: [
            {
               begin: "/\\*",
               end: "\\*/",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment.begin" },
               },
               endCaptures: {
                  "0": { name: "punctuation.definition.comment.end" },
               },
               name: "comment.block",
            },
            {
               begin: "//",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment" },
               },
               name: "comment.line.double-slash",
            },
            {
               begin: "--",
               end: "\\n",
               beginCaptures: {
                  "0": { name: "punctuation.definition.comment" },
               },
               name: "comment.line.double-hyphen",
            },
         ],
      },
   },
};

const LIGHT_THEME = "github-light";
const DARK_THEME = "github-dark";

// Lazy, cached highlighter factory. The heavy Shiki WASM engine, grammars, and
// themes are only pulled into the module graph the first time `highlight()` is
// actually called, so consumers that import the SDK but never render Malloy
// code don't pay for the ~600KB Oniguruma WASM chunk. Both light and dark
// themes are loaded together so the mode toggle doesn't trigger a second
// network round-trip on first switch.
let highlighterPromise: Promise<HighlighterCore> | undefined;

function getHighlighter(): Promise<HighlighterCore> {
   if (!highlighterPromise) {
      highlighterPromise = (async () => {
         const [
            { createHighlighterCore },
            { createOnigurumaEngine },
            { default: langSql },
            { default: langJson },
            { default: langTypescript },
            { default: themeGithubLight },
            { default: themeGithubDark },
         ] = await Promise.all([
            import("shiki/core"),
            import("shiki/engine/oniguruma"),
            import("@shikijs/langs/sql"),
            import("@shikijs/langs/json"),
            import("@shikijs/langs/typescript"),
            import("@shikijs/themes/github-light"),
            import("@shikijs/themes/github-dark"),
         ]);

         return createHighlighterCore({
            engine: createOnigurumaEngine(import("shiki/wasm")),
            themes: [themeGithubLight, themeGithubDark],
            langs: [
               langSql,
               langJson,
               langTypescript,
               {
                  name: "malloy",
                  scopeName: "source.malloy",
                  embeddedLangs: ["sql"],
                  ...(malloyDocsTMGrammar as any),
               },
               {
                  name: "malloysql",
                  scopeName: "source.malloy-sql",
                  embeddedLangs: ["sql"],
                  ...(malloySQLTMGrammar as any),
               },
            ],
         });
      })();
   }
   return highlighterPromise;
}

/**
 * Render `code` (of language `lang`) to HTML with shiki's syntax
 * highlighter. `mode` controls which github theme is used so the code
 * block blends with the page chrome on both light and dark surfaces.
 */
export async function highlight(
   code: string,
   lang: string,
   mode: "light" | "dark" = "light",
): Promise<string> {
   const highlighter = await getHighlighter();
   return highlighter.codeToHtml(code, {
      lang: lang,
      theme: mode === "dark" ? DARK_THEME : LIGHT_THEME,
   });
}

/** One run of characters the highlighter colors alike. */
export interface HighlightedToken {
   content: string;
   color?: string;
   /** Shiki's font-style flags: 1 italic, 2 bold, 4 underline. */
   fontStyle?: number;
}

/**
 * `code` split into lines of colored runs, for a caller that draws the lines
 * itself (to link part of one, or mark a range of them). The lines are the
 * code's own, split on newlines, so line `i` here is line `i` of the text.
 */
export async function highlightTokens(
   code: string,
   lang: string,
   mode: "light" | "dark" = "light",
): Promise<HighlightedToken[][]> {
   const highlighter = await getHighlighter();
   const { tokens } = highlighter.codeToTokens(code, {
      lang: lang as never,
      theme: mode === "dark" ? DARK_THEME : LIGHT_THEME,
   });
   return tokens.map((line) =>
      line.map(({ content, color, fontStyle }) => ({
         content,
         color,
         fontStyle,
      })),
   );
}
