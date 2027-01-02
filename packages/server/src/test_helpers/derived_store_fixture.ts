// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a spec needs of the derived store (storage/derived_store.ts). */

import type { CatalogDatabase } from "../service/server_root/environment_ports";
import {
   type DerivedKind,
   type DerivedOwner,
   DerivedStore,
   type DerivedRow,
} from "../storage/derived_store";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";

export const DERIVED_KINDS: readonly DerivedKind[] = [
   "vector",
   "value_vector",
   "value_read",
   "summary",
];

/** An empty store in memory. */
export function memoryDerivedStore(): Promise<DerivedStore> {
   return DerivedStore.open(new DuckDBConnection(":memory:"));
}

/** Both databases a RetrievalService is built with. */
export function catalogOf(
   db: DuckDBConnection,
   derived: DerivedStore,
): CatalogDatabase {
   return { getDuckDbConnection: () => db, getDerivedStore: () => derived };
}

/** Delete the stored rows of one kind that `gone` picks. */
export async function deleteDerivedRows(
   derived: DerivedStore,
   owner: DerivedOwner,
   kind: DerivedKind,
   gone: (row: DerivedRow) => boolean = () => true,
): Promise<number> {
   const rows = await derived.rows(owner, kind);
   return derived.deleteUnwanted(
      owner,
      kind,
      rows.filter((r) => !gone(r)).map((r) => r.key),
   );
}

/** Write one kind's rows again as if `ms` ago. */
export async function ageDerivedRows(
   derived: DerivedStore,
   owner: DerivedOwner,
   kind: DerivedKind,
   ms: number,
): Promise<void> {
   await derived.save(
      owner,
      kind,
      await derived.rows(owner, kind),
      Date.now() - ms,
   );
}
