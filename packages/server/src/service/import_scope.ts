// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a model file imports, read from its text, so a name a query reaches
 * through a file is resolved as the compiler resolves it for THAT file: its
 * own names, then only what its imports bring in (transitively, renames
 * included), never a name another file of the package declares that it
 * does not import.
 */
import * as path from "path";
import { lexAll } from "./malloy_lexer_core";
import { topLevelStatements } from "./refusal_text";

/** One `import` of a model file. */
export interface ImportSpec {
   /** The imported file, package-relative; undefined when outside the package or unreadable. */
   modelPath: string | undefined;
   /**
    * A selective import's names, local name to the imported file's name;
    * undefined for a whole-file import, which brings in everything.
    */
   names?: Map<string, string>;
}

/** The imports of the file at `modelPath` whose text is `text`. */
export function importsOf(modelPath: string, text: string): ImportSpec[] {
   const tokens = lexAll(text);
   const statements = tokens ? topLevelStatements(text) : undefined;
   if (!tokens || !statements) return [];
   const specs: ImportSpec[] = [];
   for (const st of statements) {
      if (st.keyword !== "import") continue;
      const inStatement = tokens.filter(
         (t) => t.start >= st.head && t.start < st.end,
      );
      const quoted = inStatement.find((t) => /^["']/.test(t.text));
      const raw = quoted?.text.slice(1, -1);
      const target =
         raw !== undefined && !/^[a-z][a-z0-9+.-]*:/i.test(raw)
            ? path.posix.normalize(
                 path.posix.join(path.posix.dirname(modelPath), raw),
              )
            : undefined;
      const open = inStatement.findIndex((t) => t.text === "{");
      if (open < 0) {
         specs.push({ modelPath: target });
         continue;
      }
      const names = new Map<string, string>();
      let item: string[] = [];
      const flush = () => {
         // `local is imported`, or a bare name.
         if (item.length === 1) names.set(item[0], item[0]);
         else if (item.length === 3 && item[1].toLowerCase() === "is") {
            names.set(item[0], item[2]);
         }
         item = [];
      };
      for (const t of inStatement.slice(open + 1)) {
         if (t.text === "}") break;
         if (t.text === ",") {
            flush();
            continue;
         }
         item.push(t.text.startsWith("`") ? t.text.slice(1, -1) : t.text);
      }
      flush();
      specs.push({ modelPath: target, names });
   }
   return specs;
}
