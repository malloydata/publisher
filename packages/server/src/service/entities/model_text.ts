// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy text a compiled source or field was declared with, read from the
 * file its location names.
 */

import type {
   Explore as MalloyExplore,
   Field as MalloyField,
} from "@malloydata/malloy";
import fs from "fs";
import { AsyncLocalStorage } from "node:async_hooks";
import { fileURLToPath, pathToFileURL } from "url";
import { logger } from "../../logger";
import { readPackageURLSync } from "../../utils";
import { diskFile } from "../core/compile_root";
import { textAt } from "../core/text_span";
import { lexAll, statementStarts, type Token } from "../core/malloy_lexer_core";

const modelTexts = new AsyncLocalStorage<{
   texts: Map<string, string>;
   code: Map<string, ModelCode | undefined>;
   /** The package root a file not in `texts` must lie inside to be read. */
   packageRoot?: string;
}>();

/** A model file's text, its statement tokens and which of them start a statement. */
export interface ModelCode {
   text: string;
   tokens: Token[];
   /** Indexes in `tokens` of each statement's keyword. */
   statementKeywords: ReadonlySet<number>;
}

/**
 * Runs `fn` with each model file read at most once. `texts` (by
 * absolute path) are the texts the models compiled from, so a field's code is
 * sliced from the revision its range describes; any other file is read from
 * disk once. The cache is scoped to one run, so concurrent loads never share it.
 */
export function withModelTextCache<T>(
   fn: () => T,
   texts: ReadonlyMap<string, string> = new Map(),
   packageRoot?: string,
): T {
   return modelTexts.run(
      { texts: new Map(texts), code: new Map(), packageRoot },
      fn,
   );
}

function readModelText(filePath: string): string {
   const store = modelTexts.getStore();
   const cached = store?.texts.get(filePath);
   if (cached !== undefined) return cached;
   // Inside the package only, when the run names it.
   const text =
      store?.packageRoot !== undefined
         ? readPackageURLSync(store.packageRoot, pathToFileURL(filePath))
         : fs.readFileSync(filePath, "utf8");
   store?.texts.set(filePath, text);
   return text;
}

/** `filePath` in the folder of the package the run names, for a log. */
function onDisk(filePath: string): string {
   const root = modelTexts.getStore()?.packageRoot;
   return root === undefined ? filePath : diskFile(root, filePath);
}

/**
 * The model file at `url` as the run compiled it, lexed once per run;
 * undefined when that file cannot be read or lexed.
 */
export function modelCode(url: string): ModelCode | undefined {
   let filePath: string;
   let text: string;
   try {
      filePath = fileURLToPath(url);
      text = readModelText(filePath);
   } catch {
      return undefined;
   }
   const store = modelTexts.getStore();
   if (store?.code.has(filePath)) return store.code.get(filePath);
   const model = modelCodeOf(text);
   if (!model) {
      logger.warn("Model file does not lex; reading its notes by line", {
         filePath: onDisk(filePath),
      });
   }
   store?.code.set(filePath, model);
   return model;
}

/** `text` lexed as a model file; undefined when it does not lex. */
function modelCodeOf(text: string): ModelCode | undefined {
   const tokens = lexAll(text);
   if (!tokens) return undefined;
   return {
      text,
      tokens,
      statementKeywords: new Set(statementStarts(tokens)),
   };
}

/**
 * Extracts the Malloy code from an entity based on location.
 */
export function extractCodeFromEntity(
   entity: MalloyExplore | MalloyField,
   docString: string,
): string {
   const codeRange = entity.location?.range;
   if (!codeRange) {
      return "";
   }
   // If the code comes from another file, we need to load that file
   let text = docString;
   const locationUrl = entity.location?.url;
   if (locationUrl && !locationUrl.endsWith("internal.malloy")) {
      const filePath = fileURLToPath(locationUrl);
      try {
         text = readModelText(filePath);
      } catch (error) {
         logger.warn(
            `Failed to read file for entity ${entity.name}: ${onDisk(filePath)}`,
            error,
         );
         return "";
      }
   }
   const code = textAt(text, codeRange);
   if (code === undefined) {
      logger.debug("An entity's location does not fit its file", {
         entity: entity.name,
      });
   }
   return code ?? "";
}
