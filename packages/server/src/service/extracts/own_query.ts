// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's own query, apart from the package that declares it: as plain data,
 * which crosses to the load worker, and compiled. The binder compiles it to write the
 * texts of the files that read an extract, and the job that makes a version's saves
 * to know the columns of an extract's target.
 */

import {
   Runtime,
   type Connection,
   type FieldDef,
   type LookupConnection,
   type ModelDef,
   type ModelMaterializer,
   PersistSource,
   type URLReader,
} from "@malloydata/malloy";
import "../core/annotations/tag_copies";
import "../core/native_type_names";
import { redactSecrets } from "../../redaction";
import { identifier } from "../core/malloy_text";
import {
   buildPrepared,
   buildSQL,
   declaredBuild,
} from "../governance/build_statement";
import { modelDefOfModel } from "../model/ir/compiled_model";
import { readPreparedQuery, viewRunTarget } from "../model/ir/prepared_query";
import type { CompiledExtractQuery, PredictedFrom } from "./extract_columns";
import {
   type ComparedExtract,
   type LiveSides,
   perCallerRead,
} from "./extract_live_check";
import { sqlAsWritten } from "./extract_scan";

/** An extract's query with all that it is compiled from, but for the schemas. */
export interface ExtractOwnQuery {
   /** The managed connection it extracts into, and its target there, in lower case. */
   connection: string;
   target: string;
   /** Defines the query as `name`. It compiles on its own, or after what it `follows`. */
   text: string;
   name: string;
   /** Which of the `definitions`. Extracts over one source follow the same ones. */
   follows?: number;
   /** Absent: the job does not compare it. */
   compared?: ComparedQuery;
}

/** What the comparison with a live query needs of an extract, beside its own query. */
export interface ComparedQuery {
   /** Of the extract, by its place and every text it reads. */
   id: string;
   /** The file that declares it: the live query is compiled in it, as it is written. */
   modelPath: string;
   /** The author's query, without its name. */
   expression: string;
   /** The text that its build wraps, and which of the `definitions` it follows. */
   text: string;
   follows?: number;
   /** What a refusal names. */
   declared: ComparedExtract;
}

/** A package's extracts' queries, with each text that several may follow held once. */
export interface ExtractOwnQueries {
   definitions: readonly string[];
   queries: readonly ExtractOwnQuery[];
}

/** What the columns of a target are worked out from. */
export type OwnQueryCompiled =
   | PredictedFrom
   /** `isUnread`: it is not the text's fault, for what it reads could not be read. */
   | { error: string; isUnread?: true };

/** Why `declared`, an extract's target, has no columns where its query needs them first. */
export const readsOwnTarget = (declared: string) =>
   `${declared}: its extract query reads its own target, directly or through another extract; an extract reads its origin`;

/** A runtime for an extract's own text, which imports nothing. */
export function ownTextRuntime(
   connections: LookupConnection<Connection>,
): Runtime {
   return new Runtime({
      urlReader: {
         readURL: async () => {
            throw new Error("an extract query compiles from its own text");
         },
      },
      connections,
   });
}

/** A model that is compiled, for a query over it. */
export const compiledModel = (
   connections: LookupConnection<Connection>,
   model: ModelDef,
): ModelMaterializer =>
   ownTextRuntime(connections)._loadModelFromModelDef(model);

/** The model of `text` after `definitions`, a model that is compiled. Without, of `text` alone. */
export function ownTextModel(
   connections: LookupConnection<Connection>,
   text: string,
   definitions?: ModelDef,
): ModelMaterializer {
   return definitions
      ? compiledModel(connections, definitions).extendModel(text)
      : ownTextRuntime(connections).loadModel(text);
}

/** The file at `url` as its author wrote it, for {@link compileSides}. */
export async function writtenFile(
   connections: LookupConnection<Connection>,
   urlReader: URLReader,
   url: URL,
): Promise<ModelDef> {
   return modelDefOfModel(
      await new Runtime({ urlReader, connections }).loadModel(url).getModel(),
   );
}

/** The source an extract's build SQL is compiled from, over its query. */
const EXTRACT_BUILD_SOURCE = "__publisher_extract_build";

/** The source that the build of the extract query `name` of `own` runs: the query, wrapped. */
export async function buildSourceOver(
   own: ModelMaterializer,
   name: string,
): Promise<PersistSource> {
   // Only the added statement is compiled, against the translation that every other
   // compile of the text shares.
   const model = await own
      .extendModel(`source: ${EXTRACT_BUILD_SOURCE} is ${identifier(name)}\n`)
      .getModel();
   return new PersistSource(
      model.getExploreByName(EXTRACT_BUILD_SOURCE),
      model,
   );
}

/**
 * Both sides of the comparison. `own`: the model of {@link ComparedQuery.text}, whose
 * query is `name`. `written`: the {@link writtenFile} that declares it. Throws what a
 * compile throws.
 */
export async function compileSides(
   own: ModelMaterializer,
   name: string,
   written: ModelMaterializer,
   expression: string,
): Promise<LiveSides> {
   const source = await buildSourceOver(own, name);
   const stored = {
      sql: await buildSQL(declaredBuild(source)),
      connection: source.connectionName,
   };
   // malloy-text: the author's own query expression, re-emitted token for token
   const query = written.loadQuery(sqlAsWritten(`run: ${expression}`));
   const view = await readPreparedQuery(query);
   const taken = await query.getPreparedQuery();
   const perCaller = perCallerRead(view, taken.givens.keys());
   const asks = await buildPrepared(declaredBuild(query));
   return {
      stored,
      live: { sql: asks.sql, connection: asks.connectionName },
      perCaller,
   };
}

/** The extract query `name` of `model`. Throws what its compile throws. */
export async function compileOwnQuery(
   model: ModelMaterializer,
   name: string,
): Promise<CompiledExtractQuery> {
   const query = model.loadQueryByName(name);
   // The extract's build query: an author declaration, no caller.
   const prepared = await buildPrepared(declaredBuild(query));
   const view = await readPreparedQuery(query);
   const runTargetSource = viewRunTarget(view);
   const structDef = prepared.resultExplore.structDef as {
      fields: readonly FieldDef[];
      queryTimezone?: string;
      resultMetadata?: {
         orderBy?: { field: string | number; dir?: "asc" | "desc" }[];
      };
   };
   return {
      sql: prepared.sql,
      connectionName: prepared.connectionName,
      fields: structDef.fields,
      ...(structDef.resultMetadata?.orderBy
         ? { orderBy: structDef.resultMetadata.orderBy }
         : {}),
      ...(structDef.queryTimezone !== undefined
         ? { queryTimezone: structDef.queryTimezone }
         : {}),
      ...(runTargetSource ? { runTargetSource } : {}),
      view,
   };
}

/**
 * Everything `error` says, on one line: each compile problem's message, or
 * its message's lines, less a compile error's own headings and the source
 * lines it echoes. Never cut short: a warehouse's error is often the second
 * line of its message ("SQL compilation error:" first).
 */
export function failureTextOf(error: unknown): string {
   return redactSecrets(unredactedFailureText(error));
}

/** {@link failureTextOf} before its redaction. */
function unredactedFailureText(error: unknown): string {
   const problems = (error as { problems?: unknown })?.problems;
   if (Array.isArray(problems) && problems.length > 0) {
      const messages = problems
         .map((p) => (p as { message?: unknown })?.message)
         .filter((m): m is string => typeof m === "string" && m.trim() !== "")
         .map((m) => m.replace(/\s+/g, " ").trim());
      if (messages.length > 0) return [...new Set(messages)].join("; ");
   }
   const text = error instanceof Error ? error.message : String(error);
   const lines = text
      .split("\n")
      .map((l) => l.trim())
      .filter(
         (l) =>
            l !== "" &&
            !/^(Error\(s\) compiling|FILE:)/.test(l) &&
            !/^\|/.test(l) &&
            !/^line \d+:$/.test(l),
      );
   return lines.join(" ") || text;
}
