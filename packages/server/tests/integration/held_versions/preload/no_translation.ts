// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Preloaded into a server and its load workers: Malloy's translator throws for every
 * text but a caller's query and what {@link OWN} names. `<TRANSLATION_DIR>/asked` has the callers' queries, one in
 * JSON on each line, and each text that was refused is added to `refused` beside it.
 */

import { MalloyTranslator } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { isMainThread } from "worker_threads";

const DIR = process.env.TRANSLATION_DIR!;

/**
 * What Publisher translates for itself and may, by the function that does. A name added
 * here is a cost at each start, or while serving.
 */
const OWN = {
   /**
    * Before the server is ready: one made-up query, and the texts of notebooks and
    * reports, which are parsed and not compiled.
    */
   atStart: ["warmUpTranslator", "declaredReportPaths"],
   /**
    * Queries over a saved model, never a model's file: whether a row-level gate's
    * condition compiles, whether a notebook's cell may run, and the values of an
    * indexed field.
    */
   overSavedModels: [
      "liftGateCondition",
      "malloynbRunStages",
      "queryDistinctValues",
   ],
   /**
    * The text of a linear report, parsed and not compiled, when its model is made from
    * what is saved. `GET …/entities` reads the model of each file with a join, to find
    * the sources that its joins point at and the caller may not see.
    */
   withAReport: ["attachServedNotebookCells"],
};
/** The end of the URL that a report's text is parsed as, and nothing is compiled as. */
const REPORT_TEXT = "/publisher-notebook-reader/notebook.malloy";

interface Translator {
   sourceURL: string;
   finalAnswer?: unknown;
   importZone: { getEntry(url: string): unknown };
   translate(extending?: unknown): unknown;
}

const asked = (): Set<string> =>
   new Set(
      fs
         .readFileSync(path.join(DIR, "asked"), "utf8")
         .split("\n")
         .filter(Boolean)
         .map((line) => JSON.parse(line) as string),
   );

function textOf(translator: Translator): string {
   const entry = translator.importZone.getEntry(translator.sourceURL) as
      | { value?: { text?: string } }
      | undefined;
   return (entry?.value?.text ?? "").trim();
}

const translator = MalloyTranslator.prototype as unknown as Translator;
const { translate } = translator;
Error.stackTraceLimit = 100;
translator.translate = function (extending) {
   if (this.finalAnswer) return translate.call(this, extending);
   const text = textOf(this);
   const stack = new Error().stack ?? "";
   const isBy = (name: string) => stack.includes(`${name} (`);
   const isQuery = extending !== undefined;
   const isAllowed =
      OWN.atStart.some(isBy) ||
      (!isQuery &&
         this.sourceURL.endsWith(REPORT_TEXT) &&
         OWN.withAReport.some(isBy)) ||
      (isQuery && (asked().has(text) || OWN.overSavedModels.some(isBy)));
   if (!isAllowed) {
      const frames = stack
         .split("\n")
         .filter((line) => line.includes("packages/server/src"))
         .slice(0, 4)
         .map((line) => line.trim().replace(/^at (async )?|\(.*\/|\)$/g, ""));
      fs.appendFileSync(
         path.join(DIR, "refused"),
         `${JSON.stringify({
            by: [isMainThread ? "main thread" : "worker", ...frames].join(", "),
            text: text.slice(0, 120),
         })}\n`,
      );
      throw new Error("The translator was called for no caller's query.");
   }
   return translate.call(this, extending);
};

if (isMainThread) {
   const { startWorkersFrom } = await import("./in_workers");
   startWorkersFrom(new URL("./no_translation_worker.ts", import.meta.url));
}
