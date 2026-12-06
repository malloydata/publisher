// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract variant's own shapes (extract_conformance.component.spec.ts):
 * what only an extract has, each on the origins it names. A shape writes its
 * extract package and the live package its answers are compared with
 * directly, per origin, since an extract's declaration (`compare=`, a
 * watermark, a chain) has no marker form.
 */

import type { GivenValue } from "@malloydata/malloy";
import type { Materialization } from "../../../../src/storage/DatabaseInterface";

export type ExtractOrigin = "duckdb" | "postgres";

export interface ExtractQuery {
   name: string;
   /** Default the extract package's first model file. */
   model?: string;
   malloy: string;
   givens?: Record<string, GivenValue>;
   /** Default `extract`: answered by the extract, equal to live. */
   expect?: "extract" | "refused";
   /** With `refused`: text the refusal's message holds. */
   refusal?: string;
}

export interface ExtractShape {
   name: string;
   about: string;
   origins: ExtractOrigin[];
   /** The two packages, by file: the extract's, and its live origin's. */
   packages(origin: ExtractOrigin): {
      extract: Record<string, string>;
      live: Record<string, string>;
   };
   /** Statements run on the Postgres origin before the packages load. */
   seed?: Partial<Record<ExtractOrigin, string[]>>;
   queries: ExtractQuery[];
   /** The extract package must fail to load, its error holding this text. */
   loadRefusal?: string;
   /**
    * Rounds after the first build: an origin change (Postgres statements, or
    * files rewritten in both packages), then a run, then every query again.
    */
   rounds?: {
      postgres?: string[];
      files?: (origin: ExtractOrigin) => Record<string, string>;
   }[];
   /** A problem with a settled run's record, checked after every build. */
   check?: (run: Materialization) => string | undefined;
}

export const EXTRACT_SHAPES: ExtractShape[] = [];
