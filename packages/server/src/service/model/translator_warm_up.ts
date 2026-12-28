// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ModelDef } from "@malloydata/malloy";
import { logger } from "../../logger";
import { compileFacts } from "./compile_facts";
import { makeHydrationRuntime } from "./model_runtime";

/** One made-up table with a number and a text. No database has it. */
const MODEL = {
   name: "",
   exports: ["t"],
   contents: {
      t: {
         type: "table",
         name: "t",
         tablePath: "t",
         connection: "duckdb",
         dialect: "duckdb",
         fields: [
            { type: "number", numberType: "integer", name: "a" },
            { type: "string", name: "b" },
         ],
      },
   },
   queryList: [],
   dependencies: {},
   sourceRegistry: {},
   references: undefined,
   modelID: "warm-up",
   modelAnnotations: {},
   annotations: {},
   givens: {},
} as unknown as ModelDef;

const QUERY =
   "run: t -> { group_by: b; aggregate: n is count(), s is a.sum(); where: b = 'x' }";

/**
 * Translates one tiny query, so that the first query of the process does not wait
 * for Malloy's grammar to load. A parse alone is not enough. It reads no file and
 * no database, and a failure is logged only.
 */
export async function warmUpTranslator(model = MODEL): Promise<void> {
   try {
      // It names no folder and no connection, for the query needs neither.
      const runtime = makeHydrationRuntime("", new Map());
      await compileFacts(
         runtime._loadModelFromModelDef(model).loadQuery(QUERY),
      );
   } catch (error) {
      logger.warn("Could not warm up the translation of queries", { error });
   }
}
