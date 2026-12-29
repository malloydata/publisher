// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version reads, as one of its compiled model files tells it: what the
 * capture and the listing need of the model. It follows from the model alone, so
 * the load worker that has the model works it out, and answers it with the
 * file's save.
 */

import type { ModelDef, SQLSourceDef } from "@malloydata/malloy";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../core/event_loop_yield";
import { readKey } from "../model/ir/column_reads";
import type { TextReader } from "./capture";
import { relationsReached } from "./refusal";
import { namesWithRules } from "./version_permits";
import { columnsOfModel, type ModelColumns } from "./watched_columns";

/** Plain data: it crosses from the worker as it is. */
export interface ModelReads {
   /** Of each of its models: a notebook has one for each cell too. */
   columns: ModelColumns[];
   /** Of each SQL text that it reads, by {@link readKey}, the nearest definition. */
   texts: [key: string, reader: TextReader][];
   /** The sources that read an author's `virtual()`, which names no table. */
   virtual: string[];
   /** Of each source and query, the keys of the inputs it reads. */
   reaches: Record<string, string[]>;
   /** The sources and queries that have an access rule in reach. */
   ruled: string[];
}

/** `models`: that of the file at `path` first, then those of a notebook's cells. */
export async function modelReadsOf(
   path: string,
   models: readonly [ModelDef, ...ModelDef[]],
): Promise<ModelReads> {
   const turns = createEventLoopYielder();
   const [model] = models;
   const columns: ModelColumns[] = [];
   const readers = new Map<string, TextReader>();
   const virtual = new Set<string>();
   for (const each of models) {
      columns.push(await columnsOfModel(each, turns));
      await noteTexts(path, each, readers, virtual, turns);
   }
   return {
      columns,
      texts: [...readers],
      virtual: [...virtual],
      reaches: await reachesOf(model, turns),
      ruled: await namesWithRules(model, turns),
   };
}

/** Of each source and query of a model, the keys of the inputs it reads. */
async function reachesOf(
   { contents }: ModelDef,
   turns: EventLoopYielder,
): Promise<Record<string, string[]>> {
   const reaches: [string, string[]][] = [];
   for (const [name, entry] of Object.entries(contents)) {
      // Neither serves a query.
      if (["function", "given"].includes(entry.type)) continue;
      await turns.maybeYield();
      reaches.push([name, [...relationsReached(entry, contents)]]);
   }
   return Object.fromEntries(reaches);
}

/**
 * Adds to `virtual` the sources of `model`, of the file `path`, that read an
 * author's `virtual()`. For each SQL text that the model reads, `readers` gets
 * the definition that is nearest to it, by {@link readKey}: one of this file
 * before an imported one, and one over the text itself before one that joins it
 * or is built on another.
 */
async function noteTexts(
   path: string,
   model: ModelDef,
   readers: Map<string, TextReader>,
   virtual: Set<string>,
   turns: EventLoopYielder,
): Promise<void> {
   for (const [name, def] of Object.entries(model.contents)) {
      const { location, ...of } = def as {
         location?: { url: string };
         extends?: unknown;
         referenceID?: unknown;
      };
      const url = location?.url;
      const isDerived = (of.extends ?? of.referenceID) !== undefined;
      const isImported =
         url === undefined || !decodeURIComponent(url).endsWith(`/${path}`);
      const seen = new Set<unknown>();
      const visit = (value: unknown, isNested: boolean): void => {
         if (typeof value !== "object" || value === null || seen.has(value)) {
            return;
         }
         seen.add(value);
         const { type, connection, selectStr } = value as Partial<SQLSourceDef>;
         if ((type as string) === "virtual") virtual.add(name);
         if (type === "sql_select" && connection && selectStr) {
            const key = readKey(connection, "sql", selectStr);
            const distance =
               (isImported ? 2 : 0) + (isNested || isDerived ? 1 : 0);
            if (distance < (readers.get(key)?.distance ?? Infinity)) {
               const kind = def.type === "query" ? "query" : "source";
               readers.set(key, { path, kind, name, distance });
            }
         }
         for (const child of Object.values(value)) visit(child, true);
      };
      visit(def, false);
      await turns.maybeYield();
   }
}
