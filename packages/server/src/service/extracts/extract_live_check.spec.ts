// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { sha256Hex } from "../address/digest";
import { LIVE_CHECK } from "./extract_live_check";

/** What compiles the two sides of a comparison, and what judges them. */
const DECIDES = [
   "core/annotations/annotations.ts",
   "extracts/extract_live_check.ts",
   "extracts/own_query.ts",
   "governance/authorize.ts",
   "governance/authorize_routes.ts",
   "governance/build_statement.ts",
   "governance/gate_plan.ts",
   "governance/governed_runnable.ts",
   "materialization/domain/collation.ts",
   "model/ir/fields.ts",
   "model/ir/prepared_query.ts",
   "model/ir/source_graph.ts",
];

/** What is done to an extract's texts between its verdict's id and their compile. */
const REWRITES = {
   "extracts/extract_binding.ts": ["ownTextParts", "storedText"],
   "extracts/extract_scan.ts": ["sqlAsWritten"],
};

const textOf = (file: string): string =>
   fs
      .readFileSync(path.resolve(import.meta.dir, "..", file), "utf8")
      // A checkout on Windows may have other line ends.
      .replaceAll("\r\n", "\n");

function functionIn(file: string, name: string): string {
   const text = textOf(file);
   const from = text.indexOf(`function ${name}(`);
   if (from < 0) throw new Error(`${file} has no function ${name}`);
   return text.slice(from, text.indexOf("\n}\n", from));
}

// A version's file keeps its verdicts, and a load trusts those of the same LIVE_CHECK.
// Malloy itself is in the file's key. An extract's texts are in its verdict's id.
it("keeps LIVE_CHECK with the code that decides a verdict: raise it if one can change, then state the new hash", () => {
   const sources = [
      ...DECIDES.map(textOf),
      ...Object.entries(REWRITES).flatMap(([file, names]) =>
         names.map((name) => functionIn(file, name)),
      ),
   ];
   expect({ LIVE_CHECK, decides: sha256Hex(sources.join("\n")) }).toEqual({
      LIVE_CHECK: 1,
      decides:
         "7aa4bc5c0255c97bfcd2e1faa7156189f5cf95b707f94b1172ed45d6e64ce161",
   });
});
