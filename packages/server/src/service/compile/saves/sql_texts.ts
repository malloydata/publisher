// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL texts that a model's text writes out whole, `connection.sql("…")`, read
 * from its parse, before it compiles. One with a source or query inside it,
 * `%{ … }`, becomes SQL only while the text compiles.
 *
 * It is a head start, never the last word: a compile that asks for another text
 * still says so (given_schemas.ts). Each text must be, to the character, what the
 * compile asks for. sql_texts.spec.ts holds the two together.
 */

import type { Parse } from "@malloydata/malloy";
import { ParseUtil } from "@malloydata/malloy-tag";
import { callAccessor, type ParseNode } from "../../reports/notebook";

export interface SqlTexts {
   /** Those that are whole. */
   whole: { connection: string; sql: string }[];
   /** Whether there are others. */
   others: boolean;
}

export function sqlTextsOf(parse: Parse): SqlTexts {
   const translator = parse._translator;
   // MALLOY-GAP(unfiled): the SQL a text writes out, without a compile
   const { parse: tree, problems = [] } = translator.parseStep.step(translator);
   const found: SqlTexts = { whole: [], others: false };
   // Its compile asks for nothing, and what its tree lacks throws when it is read.
   if (!tree || problems.some(({ severity }) => severity === "error")) {
      return found;
   }
   const left = [tree.root as unknown as ParseNode];
   for (let node = left.pop(); node; node = left.pop()) {
      for (let i = 0; i < (node.childCount ?? 0); i++) {
         left.push(node.getChild(i));
      }
      if (!("sqlString" in node && "connectionId" in node)) continue;
      const sql = wholeText(node);
      if (sql === undefined) {
         found.others = true;
         continue;
      }
      found.whole.push({ connection: nameOf(node), sql });
   }
   return found;
}

/** The text of `connection.sql(…)`. Undefined: something is inside it. */
function wholeText(source: ParseNode): string | undefined {
   const short = at(source, "shortString");
   if (short) {
      const { text } = (at(short, "DQ_STRING") ?? at(short, "SQ_STRING"))!;
      return ParseUtil.parseString(text as string, (text as string)[0]);
   }
   const long = at(source, "sqlString");
   const end = long && at(long, "SQL_END");
   if (!end || (callAccessor(long, "sqlInterpolation") as []).length > 0) {
      return undefined;
   }
   return (end.text as string).slice(0, -'"""'.length);
}

function nameOf(source: ParseNode): string {
   const id = at(at(source, "connectionId")!, "id")!;
   const quoted = at(id, "BQ_STRING");
   return quoted
      ? ParseUtil.parseString(quoted.text as string, "`")
      : (id.text as string);
}

const at = (node: ParseNode, name: string) =>
   callAccessor(node, name) as ParseNode | undefined;
