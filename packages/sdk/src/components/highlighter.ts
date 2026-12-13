// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { HighlighterCore, LanguageRegistration } from "shiki/core";

// The Malloy grammars are Malloy's own: `@malloydata/syntax-highlight`, kept
// with the language, and the MOTLY grammar its annotations embed for tag
// properties (`# bar_chart`, `# number="0"`). They are imported lazily below,
// with the rest of the highlighter.

const LIGHT_THEME = "github-light";
const DARK_THEME = "github-dark";

// What Publisher adds to the github themes for Malloy, and nothing else.
//
// The grammar scopes a description (`#(doc)`, `#|(doc)` … `|#`) as a comment,
// so github-dark draws it in its comment grey, #6a737d. On the Console's dark
// code backgrounds (#1e293b, #0f172a) that is 3.0:1 and 3.7:1, too faint for
// text a reader is meant to read. #959da5, a lighter github grey, is 5.3:1 and
// 6.5:1. github-light's grey is 4.8:1 on white, so the light theme is unchanged.
const DARK_THEME_MALLOY_COLORS = [
   {
      scope: [
         "comment.block.documentation.malloy",
         "comment.line.documentation.malloy",
      ],
      settings: { foreground: "#959da5" },
   },
];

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
            { default: malloyGrammar },
            { default: malloySqlGrammar },
            { default: motlyGrammar },
         ] = await Promise.all([
            import("shiki/core"),
            import("shiki/engine/oniguruma"),
            import("@shikijs/langs/sql"),
            import("@shikijs/langs/json"),
            import("@shikijs/langs/typescript"),
            import("@shikijs/themes/github-light"),
            import("@shikijs/themes/github-dark"),
            import(
               "@malloydata/syntax-highlight/grammars/malloy/malloy.tmGrammar.json"
            ),
            import(
               "@malloydata/syntax-highlight/grammars/malloy-sql/malloy-sql.tmGrammar.json"
            ),
            import(
               "@malloydata/motly-ts-parser/grammar/source.motly.tmGrammar.json"
            ),
         ]);

         return createHighlighterCore({
            engine: createOnigurumaEngine(import("shiki/wasm")),
            themes: [
               themeGithubLight,
               {
                  ...themeGithubDark,
                  tokenColors: [
                     ...(themeGithubDark.tokenColors ?? []),
                     ...DARK_THEME_MALLOY_COLORS,
                  ],
               },
            ],
            langs: [
               langSql,
               langJson,
               langTypescript,
               { ...motlyGrammar, name: "motly" } as LanguageRegistration,
               {
                  ...malloyGrammar,
                  name: "malloy",
                  embeddedLangs: ["sql", "motly"],
               } as LanguageRegistration,
               {
                  ...malloySqlGrammar,
                  name: "malloysql",
                  embeddedLangs: ["sql", "malloy"],
               } as LanguageRegistration,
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
