// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a {@link Package} reads of a version whose models are not all in memory: its
 * listing, and its models only while something uses them. `service/compile/saves/`
 * gives it (`version_to_serve.ts` there).
 */

import type { KeptVerdicts } from "../extracts/extract_live_check";
import type { ModelMaterializer } from "@malloydata/malloy";
import type {
   AskedStrings,
   BoundVersion,
   CopyReport,
   StoredTables,
   WrittenSaves,
} from "../materialization";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import type { SurfaceFile } from "../model/published_surface";
import type { ModelFacts } from "../model/version_facts";
import type { LoadPackageOutcome } from "./load/package_load_pool";
import type { VersionListing } from "./version_listing";

export type CompiledFile = LoadPackageOutcome["models"][number];

/** A model of the version while something uses it. Nobody may write to it. */
export interface ModelInUse {
   compiled: CompiledFile;
   /** What this version has worked out about it. It stays when the model leaves memory. */
   facts: ModelFacts;
   /** Only `false` says that a query needs no model of a file that this one imports. */
   needsImports?: boolean;
   /** Has queries on `materializer`, which is of this model, use the one query model of it. */
   shareQueryModel(materializer: ModelMaterializer): Promise<void>;
}

/** The version with what is bound to it: another object after each bind. */
export interface BindingToServe {
   readonly servedRevision: string;
   /** Absent before the first bind. */
   readonly bound?: BoundVersion;
   /** The saved models that answer from the bound tables. */
   readonly written: WrittenSaves;
   /** Each file that reads a bound table. No report: its model over them is not made. */
   readonly copies: readonly { modelPath: string; report?: CopyReport }[];
   /** How its sources compare strings. */
   readonly strings?: AskedStrings;
   /**
    * What `run` answers over the models at `paths`, each of which can be read. They are
    * in memory until it settles, and it hands none out.
    */
   use<R>(
      paths: readonly string[],
      run: (models: readonly ModelInUse[]) => R | Promise<R>,
   ): Promise<R>;
}

export interface VersionToServe {
   readonly listing: VersionListing;
   /** Every model file, in the order of their paths. */
   readonly paths: readonly string[];
   surfaceFiles(): SurfaceFile[];
   /** Why there is no model of the file at `path`; undefined when it can be read. */
   errorOf(path: string): Error | undefined;
   /** The SQL that the file at `path` is written with; of every file with no path. */
   authorSql(path?: string): readonly AuthorSqlFact[];
   /** Absent: it stores nothing. `failed`: that could not be planned. */
   readonly stored?: StoredTables | { failed: string };
   /** Which of its extracts match their live queries. Absent: a load compares them. */
   readonly liveCheck?: KeptVerdicts;
   /** What is bound now. */
   readonly binding: BindingToServe;
   /** The tables at `addresses` are about to be written: see `VersionRecord`. */
   forgetPassedKeys(addresses: ReadonlySet<string>): void;
   isCompiledOnKeysOf(addresses: ReadonlySet<string>): boolean;
}
