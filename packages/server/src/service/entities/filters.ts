// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Explore as MalloyExplore } from "@malloydata/malloy";
import {
   type FilterNoteSource,
   type InvalidFilterNote,
   parseFilterNotes,
   sourceFilterNotes,
} from "../governance/filter";
import type { Filter } from "./internal_types";

/**
 * A source's `#(filter)` notes as the query path reads them: its block notes
 * across the `extend` chain, an extending source's filter overriding its base's
 * by name. A malformed note is dropped alone and listed in `invalid`; the
 * query path applies the well-formed ones, and refuses the source's queries
 * when a malformed note is `required`.
 */
export function sourceFilterParse(explore: MalloyExplore): {
   filters: Filter[];
   invalid: InvalidFilterNote[];
} {
   const annotations = (
      explore.structDef as { annotations?: FilterNoteSource } | undefined
   )?.annotations;
   return parseFilterNotes(sourceFilterNotes(annotations));
}

/** The well-formed `#(filter)`s of a source (see {@link sourceFilterParse}). */
export function sourceFilters(explore: MalloyExplore): Filter[] {
   return sourceFilterParse(explore).filters;
}
