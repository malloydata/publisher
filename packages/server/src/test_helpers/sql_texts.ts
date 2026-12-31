// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

/**
 * Each string and template of the non-test sources under `directory`, with
 * `${…}` for what a template is given: the SQL is among them. Read with the
 * TypeScript parser, so a comment is none.
 */
export function textsUnder(
   directory: string,
): { file: string; line: number; text: string }[] {
   const files = fs
      .readdirSync(directory, { recursive: true, encoding: "utf8" })
      .filter((name) => /\.ts$/.test(name) && !/\.(spec|d)\.ts$/.test(name))
      .sort();
   return files.flatMap((name) => {
      const source = ts.createSourceFile(
         name,
         fs.readFileSync(path.join(directory, name), "utf8"),
         ts.ScriptTarget.Latest,
         true,
      );
      const texts: { file: string; line: number; text: string }[] = [];
      const add = (node: ts.Node, text: string) =>
         texts.push({
            file: name.split(path.sep).join("/"),
            line:
               source.getLineAndCharacterOfPosition(node.getStart()).line + 1,
            text,
         });
      const visit = (node: ts.Node) => {
         if (ts.isStringLiteralLike(node)) add(node, node.text);
         if (ts.isTemplateExpression(node)) {
            add(
               node,
               node.head.text +
                  node.templateSpans
                     .map((span) => "${…}" + span.literal.text)
                     .join(""),
            );
         }
         ts.forEachChild(node, visit);
      };
      visit(source);
      return texts;
   });
}
