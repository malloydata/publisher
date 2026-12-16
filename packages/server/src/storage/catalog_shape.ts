// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver } from "./catalog_driver";
import {
   readShape,
   shapeOfFreshStore,
   type StoreShape,
} from "./duckdb/schema_shape";
import type { PostgresCatalogDriver } from "./postgres/PostgresCatalogDriver";

/**
 * The shape check reads a store's tables, columns and constraints, and builds
 * the declared shape in an empty scratch store of the same kind, since each
 * database spells types and defaults its own way. Every other read and write
 * of the catalog is the same SQL on both.
 */
export function readCatalogShape(db: CatalogDriver): Promise<StoreShape> {
   return db.dialect === "postgres"
      ? (db as PostgresCatalogDriver).readShape()
      : readShape(db);
}

/** The shape `create` gives an empty store of `db`'s kind. */
export function freshCatalogShape(
   db: CatalogDriver,
   create: (scratch: CatalogDriver) => Promise<void>,
): Promise<StoreShape> {
   return db.dialect === "postgres"
      ? (db as PostgresCatalogDriver).shapeOfFreshStore(create)
      : shapeOfFreshStore(create);
}
