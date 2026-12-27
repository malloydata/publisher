// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a bind's entries come from, in the one form every bind applies: the
 * database entries the models compile and bind over, and the entries in a
 * storage destination (an extract's generations). Each source reads its own
 * way (the store, a run's manifest, a host's manifest, the copy a reload
 * replaces, a simulated build); what it hands the coordinator is the same.
 */
import type { BindableCopy, BindEntries } from "./bindable";
import type { BindingSourceKind } from "./bind_policy";

/** A bind's entries, by tier. An absent tier is not applied. */
export interface SourcedEntries {
   readonly database?: BindEntries;
   readonly extracts?: BindEntries;
}

/** A source's entries, with the kind its site's policy row names. */
export interface BindingSource {
   readonly kind: BindingSourceKind;
   readonly entries: SourcedEntries;
}

export const BindingSources = {
   /** Entries split by tier (`splitManifestEntries`), as a store or manifest read gives them. */
   split(
      kind: BindingSourceKind,
      split: {
         tableNameManifest: BindEntries;
         extractEntries: BindEntries;
      },
   ): BindingSource {
      return {
         kind,
         entries: {
            database: split.tableNameManifest,
            extracts: split.extractEntries,
         },
      };
   },

   /** One run's own manifest: its database entries and its full entries. */
   run(database: BindEntries, extracts?: BindEntries): BindingSource {
      return {
         kind: "run",
         entries:
            extracts === undefined ? { database } : { database, extracts },
      };
   },

   /** What this server's store holds: its database entries, and its extract entries when the read gives them. */
   store(database: BindEntries, extracts?: BindEntries): BindingSource {
      return {
         kind: "run_store",
         entries:
            extracts === undefined ? { database } : { database, extracts },
      };
   },

   /** What `replaces`, the copy a reload replaces, binds now: its stored tables and its extracts' generations. */
   replaced(replaces: BindableCopy): BindingSource {
      const bound = replaces.materialization().boundTables();
      const extracts = bound.boundExtractEntries();
      return {
         kind: "replaced",
         entries: {
            database: bound.boundDatabaseEntries() ?? {},
            extracts: Object.fromEntries(
               extracts.map((e) => [
                  e.sourceEntityId ?? e.physicalTableName,
                  e,
               ]),
            ),
         },
      };
   },
};
